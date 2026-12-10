// Copyright 2026 The HuaTuo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dynolog_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ccfos/huatuo/internal/dynolog"
)

const (
	versionRequest = `{"fn":"getVersion"}`
	statusRequest  = `{"fn":"getStatus"}`
	traceRequest   = `{"fn":"setKinetOnDemandRequest","config":"ACTIVITIES_LOG_FILE=/tmp/trace.json\nPROFILE_START_TIME=0\nACTIVITIES_DURATION_MSECS=500","job_id":0,"pids":[12345],"process_limit":1}`
)

func TestRPCVersion(t *testing.T) {
	response := frame(`{"version":"0.5.0"}`)
	client := serveResponse(t, versionRequest, response)
	version, err := client.Version(t.Context())
	require.NoError(t, err)
	require.Equal(t, "0.5.0", version)
}

func TestRPCStatus(t *testing.T) {
	client := serveResponse(t, statusRequest, frame(`{"status":0}`))
	status, err := client.Status(t.Context())
	require.NoError(t, err)
	require.Zero(t, status)
}

func TestRPCRejectsInvalidResponses(t *testing.T) {
	tests := []struct {
		name     string
		response []byte
		wantErr  string
	}{
		{name: "short header", response: []byte{1, 0}, wantErr: "read response length"},
		{name: "empty", response: lengthHeader(0), wantErr: "invalid response length 0"},
		{name: "negative length", response: lengthHeader(-1), wantErr: "invalid response length -1"},
		{name: "oversize", response: lengthHeader(1 << 20), wantErr: "invalid response length"},
		{name: "short payload", response: append(lengthHeader(5), '{'), wantErr: "read response payload"},
		{name: "invalid JSON", response: frame(`{"status":`), wantErr: "decode response"},
		{name: "wrong type", response: frame(`{"status":"1"}`), wantErr: "decode response"},
		{name: "missing status", response: frame(`{}`), wantErr: "response missing status"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := serveResponse(t, statusRequest, tc.response)
			_, err := client.Status(t.Context())
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestRPCCanceledWhileWaitingForResponse(t *testing.T) {
	listener := listen(t)
	client := dynolog.NewClient(listener.Addr().String())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := client.Version(ctx)
		result <- err
	}()

	conn, err := listener.Accept()
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, receiveRequest(conn, versionRequest))
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
}

func TestRPCTriggerTrace(t *testing.T) {
	request := dynolog.TraceRequest{PID: 12345, Duration: 500 * time.Millisecond, LogFile: "/tmp/trace.json"}
	tests := []struct {
		name     string
		response string
		want     dynolog.TraceResult
		wantErr  string
	}{
		{
			name:     "queued",
			response: `{"processesMatched":[12345,12346],"activityProfilersTriggered":[12345],"activityProfilersBusy":0}`,
			want:     dynolog.TraceResult{MatchedPIDs: []int32{12345, 12346}, TriggeredPIDs: []int32{12345}},
		},
		{
			name:     "busy",
			response: `{"processesMatched":[12345],"activityProfilersTriggered":[],"activityProfilersBusy":1}`,
			want:     dynolog.TraceResult{MatchedPIDs: []int32{12345}, TriggeredPIDs: []int32{}, BusyProcesses: 1},
		},
		{
			name:     "no match",
			response: `{"processesMatched":[],"activityProfilersTriggered":[],"activityProfilersBusy":0}`,
			want:     dynolog.TraceResult{MatchedPIDs: []int32{}, TriggeredPIDs: []int32{}},
		},
		{name: "daemon rejection", response: `{"status":"failed"}`, wantErr: "daemon rejected request: failed"},
		{name: "incomplete response", response: `{"processesMatched":[]}`, wantErr: "incomplete response from daemon"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := serveResponse(t, traceRequest, frame(tc.response))
			actual, err := client.TriggerTrace(t.Context(), request)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, actual)
		})
	}
}

func TestRPCRejectsInvalidTraceRequests(t *testing.T) {
	client := dynolog.NewClient("invalid address")
	_, err := client.TriggerTrace(t.Context(), dynolog.TraceRequest{
		Duration: time.Second,
		LogFile:  "/tmp/trace.json",
	})
	require.ErrorContains(t, err, "positive PID")
	_, err = client.TriggerTrace(t.Context(), dynolog.TraceRequest{
		PID:      12345,
		Duration: time.Millisecond + 1,
		LogFile:  "/tmp/trace.json",
	})
	require.ErrorContains(t, err, "duration")
	_, err = client.TriggerTrace(t.Context(), dynolog.TraceRequest{
		PID:      12345,
		Duration: time.Second,
		LogFile:  "/tmp/trace\nACTIVITIES_LOG_FILE=/tmp/other.json",
	})
	require.ErrorContains(t, err, "log file")
}

func TestRPCTraceWithPyTorch(t *testing.T) {
	daemonPath := os.Getenv("HUATUO_TEST_DYNOLOG")
	if daemonPath == "" {
		t.Skip("set HUATUO_TEST_DYNOLOG to the Dynolog executable in the PyTorch test environment")
	}
	startProcess(t, exec.CommandContext(t.Context(), daemonPath, "--enable_ipc_monitor"))
	client := dynolog.NewClient("")
	require.Eventually(t, func() bool {
		_, err := client.Version(t.Context())
		return err == nil
	}, 10*time.Second, 100*time.Millisecond, "Dynolog RPC did not become ready")

	workload := exec.CommandContext(t.Context(), "python3", "-u", "-c", `
import time
import torch

torch.set_num_threads(1)
x = torch.ones((32, 32), device="cpu")
while True:
    torch.mm(x, x)
    time.sleep(0.005)
`)
	workload.Env = append(workload.Environ(), "KINETO_USE_DAEMON=1", "SLURM_JOB_ID=")
	startProcess(t, workload)
	pid := int32(workload.Process.Pid)
	outputDir := t.TempDir()
	request := dynolog.TraceRequest{PID: pid, Duration: 500 * time.Millisecond, LogFile: filepath.Join(outputDir, "trace.json")}
	registrationDeadline := time.Now().Add(25 * time.Second)
	for {
		result, err := client.TriggerTrace(t.Context(), request)
		require.NoError(t, err)
		if len(result.MatchedPIDs) > 0 {
			require.Equal(t, []int32{pid}, result.MatchedPIDs)
			require.Equal(t, []int32{pid}, result.TriggeredPIDs)
			require.Zero(t, result.BusyProcesses)
			break
		}
		// An explicit no-match response confirms nothing was queued.
		require.True(t, time.Now().Before(registrationDeadline), "PyTorch PID %d did not register", pid)
		time.Sleep(200 * time.Millisecond)
	}

	tracePath := filepath.Join(outputDir, "trace_"+strconv.Itoa(int(pid))+".json")
	require.Eventually(t, func() bool {
		_, err := os.Stat(tracePath)
		return err == nil
	}, 30*time.Second, 100*time.Millisecond, "Kineto did not write %s", tracePath)
	data, err := os.ReadFile(tracePath)
	require.NoError(t, err)
	var trace struct {
		Events []struct {
			Category string `json:"cat"`
			Name     string `json:"name"`
		} `json:"traceEvents"`
	}
	require.NoError(t, json.Unmarshal(data, &trace))
	for _, event := range trace.Events {
		if event.Category == "cpu_op" && event.Name == "aten::mm" {
			t.Logf("PID %d wrote %d trace events including aten::mm", pid, len(trace.Events))
			return
		}
	}
	t.Fatalf("trace for PID %d has %d events but no aten::mm CPU operator", pid, len(trace.Events))
}

func startProcess(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("%s output:\n%s", filepath.Base(cmd.Path), output.String())
		}
	})
}

func listen(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	require.NoError(t, listener.SetDeadline(time.Now().Add(5*time.Second)))
	return listener
}

func serveResponse(t *testing.T, expectedRequest string, response []byte) *dynolog.Client {
	t.Helper()
	listener := listen(t)
	result := make(chan error, 1)
	go func() {
		result <- exchange(listener, expectedRequest, response)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		require.NoError(t, <-result)
	})
	return dynolog.NewClient(listener.Addr().String())
}

func exchange(listener *net.TCPListener, expectedRequest string, response []byte) error {
	conn, err := listener.Accept()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := receiveRequest(conn, expectedRequest); err != nil {
		return err
	}
	// Split the length prefix and payload across writes.
	for offset := 0; offset < len(response); offset += 2 {
		if _, err := conn.Write(response[offset:min(offset+2, len(response))]); err != nil {
			return err
		}
	}
	return nil
}

func receiveRequest(conn net.Conn, expectedRequest string) error {
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	expectedFrame := frame(expectedRequest)
	actualFrame := make([]byte, len(expectedFrame))
	if _, err := io.ReadFull(conn, actualFrame); err != nil {
		return err
	}
	if !bytes.Equal(actualFrame, expectedFrame) {
		return fmt.Errorf("request frame = %q, want %q", actualFrame, expectedFrame)
	}
	return nil
}

func frame(payload string) []byte {
	return append(lengthHeader(int32(len(payload))), payload...)
}

func lengthHeader(size int32) []byte {
	return binary.NativeEndian.AppendUint32(nil, uint32(size))
}
