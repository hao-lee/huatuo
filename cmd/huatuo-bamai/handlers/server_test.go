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

package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1 "github.com/ccfos/huatuo/apis/v1"
	nodeapi "github.com/ccfos/huatuo/apis/v1/node"
	serverapi "github.com/ccfos/huatuo/apis/v1/server"
	"github.com/ccfos/huatuo/internal/dynolog"
	nodeprofiling "github.com/ccfos/huatuo/internal/nodeagent/profiling"
	"github.com/ccfos/huatuo/internal/pod"
	"github.com/ccfos/huatuo/internal/profiling"
	"github.com/ccfos/huatuo/internal/toolstream"
	"github.com/ccfos/huatuo/pkg/observation"
	profilingdomain "github.com/ccfos/huatuo/pkg/profiling"
	profilingstore "github.com/ccfos/huatuo/pkg/profiling/store"
)

func TestNodeRouterTokenAuthentication(t *testing.T) {
	nodeHandler := newTestNodeAPIHandler(t, time.Second)
	nodeHandler.containerByID = func(string) (*pod.Container, error) { return nil, nil }
	baseURL := startNodeAPIServer(t, nodeHandler)

	tests := []struct {
		name       string
		path       string
		token      string
		wantStatus int
	}{
		{name: "public readiness", path: "/readyz", wantStatus: http.StatusNoContent},
		{
			name:       "public container metadata",
			path:       "/v1/containers/" + testContainerID,
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "missing token",
			path:       "/v1/operations/job-1",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "invalid token",
			path:       "/v1/operations/job-1",
			token:      "other-secret",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "valid token",
			path:       "/v1/operations/job-1",
			token:      "node-secret",
			wantStatus: http.StatusNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status := nodeRequestStatus(t, baseURL+tt.path, tt.token)
			if status != tt.wantStatus {
				t.Fatalf("GET %s status = %d, want %d", tt.path, status, tt.wantStatus)
			}
		})
	}
}

func startPyTorchTestNode(t *testing.T) (string, string, int32) {
	t.Helper()
	daemonPath := os.Getenv("HUATUO_TEST_DYNOLOG")
	if daemonPath == "" || os.Getenv("HUATUO_TEST_ELASTICSEARCH") == "" {
		t.Skip("set HUATUO_TEST_DYNOLOG and HUATUO_TEST_ELASTICSEARCH in the PyTorch test environment")
	}
	daemon := exec.CommandContext(t.Context(), daemonPath, "--enable_ipc_monitor")
	daemonLog := startPyTorchTestProcess(t, daemon)
	dynologClient := dynolog.NewClient("")
	require.Eventually(t, func() bool {
		_, err := dynologClient.Version(t.Context())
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
	if os.Geteuid() == 0 {
		// Exercise the staging directory handoff when the agent and worker have different UIDs.
		workload.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
	}
	startPyTorchTestProcess(t, workload)
	pid := int32(workload.Process.Pid)
	registered := fmt.Sprintf("Registered process (%d, ", pid)
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(daemonLog)
		return err == nil && strings.Contains(string(data), registered)
	}, 25*time.Second, 100*time.Millisecond, "Dynolog did not register worker %d", pid)

	outputDir, err := os.MkdirTemp("", "huatuo-pytorch-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(outputDir) })
	require.NoError(t, os.Chmod(outputDir, 0o711))
	socketPath := filepath.Join(t.TempDir(), "toolstream.sock")
	stream, err := toolstream.NewServer(socketPath)
	require.NoError(t, err)
	cleanup, err := profiling.Register(t.Context(), stream, profilingstore.Config{
		Addresses: []string{os.Getenv("HUATUO_TEST_ELASTICSEARCH")},
		Username:  "elastic",
		Password:  "test-secret",
		Index:     "huatuo_pytorch_test",
	}, &observation.Metadata{Hostname: "127.0.0.1", Region: "test"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup(context.Background()) })
	require.NoError(t, stream.Start())
	t.Cleanup(func() { _ = stream.Close() })
	handler := newTestNodeAPIHandler(t, time.Second)
	handler.profiling, err = nodeprofiling.NewService(handler.operationManager, &nodeprofiling.Config{
		ToolBinDir:              outputDir,
		BPFObjDir:               outputDir,
		ToolstreamSocketPath:    socketPath,
		AggregationInterval:     time.Second,
		CommandOutputLimitBytes: 1024,
		PyTorchTraceOutputDir:   outputDir,
	})
	require.NoError(t, err)
	return startNodeAPIServer(t, handler), outputDir, pid
}

func TestNodePyTorchTrace(t *testing.T) {
	nodeURL, outputDir, pid := startPyTorchTestNode(t)
	client, err := nodeapi.NewClientWithResponses(nodeURL, nodeapi.WithRequestEditorFn(
		func(_ context.Context, request *http.Request) error {
			request.Header.Set("Authorization", "Bearer node-secret")
			return nil
		},
	))
	require.NoError(t, err)
	request := nodeapi.StartOperationJSONRequestBody{
		RequestID:       "pytorch-complete",
		DurationSeconds: 1,
		Kind:            nodeapi.OperationKindProfiling,
		Scope:           apiv1.ObservationScopeHost,
	}
	require.NoError(t, request.Spec.FromProfilingOperationSpec(nodeapi.ProfilingOperationSpec{
		Type: nodeapi.ProfilingTypePyTorch,
		Mode: nodeapi.ProfilingModeTimeline,
		PID:  &pid,
	}))
	created, err := client.StartOperationWithResponse(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, created.StatusCode(), string(created.Body))
	require.Equal(t, nodeapi.OperationStatusPending, created.JSON202.Data.Status)
	duplicate, err := client.StartOperationWithResponse(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, duplicate.StatusCode(), string(duplicate.Body))

	state := waitForPyTorchOperation(t, client, request.RequestID, nodeapi.OperationStatusTerminal)
	require.NotNil(t, state.Terminal)
	require.Equal(t, nodeapi.OperationOutcomeCompleted, state.Terminal.Outcome, state.Terminal)

	request.RequestID = "pytorch-stop"
	created, err = client.StartOperationWithResponse(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, created.StatusCode(), string(created.Body))
	waitForPyTorchOperation(t, client, request.RequestID, nodeapi.OperationStatusRunning)
	stopped, err := client.StopOperationWithResponse(t.Context(), request.RequestID)
	require.NoError(t, err)
	require.Equal(t, http.StatusAccepted, stopped.StatusCode(), string(stopped.Body))
	state = waitForPyTorchOperation(t, client, request.RequestID, nodeapi.OperationStatusTerminal)
	require.NotNil(t, state.Terminal)
	require.Equal(t, nodeapi.OperationOutcomeStopped, state.Terminal.Outcome, state.Terminal)
	entries, err := os.ReadDir(outputDir)
	require.NoError(t, err)
	require.Empty(t, entries, "temporary Kineto files must be removed")
}

func startPyTorchTestProcess(t *testing.T, cmd *exec.Cmd) string {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "process.log")
	output, err := os.Create(logPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = output.Close() })
	cmd.Stdout, cmd.Stderr = output, output
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			t.Logf("%s output:\n%s", filepath.Base(cmd.Path), data)
		}
	})
	return logPath
}

func waitForPyTorchOperation(t *testing.T, client *nodeapi.ClientWithResponses, requestID string, want nodeapi.OperationStatus) nodeapi.Operation {
	t.Helper()
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		response, err := client.GetOperationWithResponse(t.Context(), requestID)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode(), string(response.Body))
		state := response.JSON200.Data
		if state.Status == want {
			return state
		}
		require.NotEqual(t, nodeapi.OperationStatusTerminal, state.Status, state.Terminal)
	}
	t.Fatalf("node operation %s did not reach %s", requestID, want)
	return nodeapi.Operation{}
}

func startNodeAPIServer(t *testing.T, nodeHandler *NodeAPIHandler) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("Close() listener error = %v", err)
	}

	server, err := newHTTPServer(&ServerOptions{BearerToken: "node-secret"}, nodeHandler)
	if err != nil {
		t.Fatalf("newHTTPServer() error = %v", err)
	}
	if err := server.Start(addr); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	})
	return "http://" + addr
}

func nodeRequestStatus(t *testing.T, url, token string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	if err != nil {
		t.Fatalf("NewRequestWithContext() error = %v", err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("GET %s error = %v", url, err)
	}
	defer response.Body.Close()
	return response.StatusCode
}

func checkPyTorchTrace(t *testing.T, profile any, pid int32) {
	t.Helper()
	data, err := json.Marshal(profile)
	require.NoError(t, err)
	var trace struct {
		Events []struct {
			Category string `json:"cat"`
			Name     string `json:"name"`
		} `json:"traceEvents"`
	}
	require.NoError(t, json.Unmarshal(data, &trace))
	foundOperator := false
	for _, event := range trace.Events {
		if event.Category == "cpu_op" && event.Name == "aten::mm" {
			foundOperator = true
			break
		}
	}
	require.True(t, foundOperator, "trace for PID %d has %d events but no aten::mm", pid, len(trace.Events))
	t.Logf("Profiling raw result for PID %d contains %d trace events including aten::mm", pid, len(trace.Events))
}

func TestAPIServerPyTorchTrace(t *testing.T) {
	binary := os.Getenv("HUATUO_TEST_APISERVER")
	if binary == "" {
		t.Skip("set HUATUO_TEST_APISERVER to the huatuo-apiserver executable")
	}
	nodeURL, outputDir, pid := startPyTorchTestNode(t)
	host, port, err := net.SplitHostPort(strings.TrimPrefix(nodeURL, "http://"))
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())
	configDir := t.TempDir()
	config := fmt.Sprintf(`
[APIServer]
ListenAddress = "%s"
[Agent]
HTTPPort = %s
[Agent.Auth]
BearerToken = "node-secret"
[Elasticsearch]
Address = %q
Username = "elastic"
Password = "test-secret"
Index = "huatuo_pytorch_test"
[Jobs.Controller]
StatusPollIntervalSeconds = 1
[[Auth.Users]]
ID = "trace-user"
BearerToken = "user-secret"
Permissions = ["/v1/profiling", "/v1/profiling/**"]
`, addr, port, os.Getenv("HUATUO_TEST_ELASTICSEARCH"))
	require.NoError(t, os.WriteFile(filepath.Join(configDir, "huatuo-apiserver.conf"), []byte(config), 0600))
	startPyTorchTestProcess(t, exec.CommandContext(t.Context(), binary, "--config-dir", configDir))
	client, err := serverapi.NewClientWithResponses("http://"+addr, serverapi.WithRequestEditorFn(func(_ context.Context, r *http.Request) error {
		r.Header.Set("Authorization", "Bearer user-secret")
		return nil
	}))
	require.NoError(t, err)
	ctx := t.Context()
	require.Eventually(t, func() bool {
		response, err := client.GetProfilingCapabilitiesWithResponse(ctx)
		return err == nil && response.StatusCode() == http.StatusOK
	}, 10*time.Second, 100*time.Millisecond)
	capabilities, err := client.GetProfilingCapabilitiesWithResponse(ctx)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, capabilities.StatusCode(), string(capabilities.Body))
	require.Contains(t, capabilities.JSON200.Data.Items, serverapi.ProfilingCapability{
		Type:            serverapi.ProfilingTypePyTorch,
		Modes:           []serverapi.ProfilingMode{serverapi.ProfilingModeTimeline},
		SupportedScopes: []apiv1.ObservationScope{apiv1.ObservationScopeHost},
	})
	request := serverapi.CreateProfilingJobJSONRequestBody{
		Hostname:        host,
		Scope:           apiv1.ObservationScopeHost,
		Type:            serverapi.ProfilingTypePyTorch,
		Mode:            serverapi.ProfilingModeTimeline,
		DurationSeconds: 1,
	}
	invalid, err := client.CreateProfilingJobWithResponse(ctx, request)
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, invalid.StatusCode(), string(invalid.Body))
	request.PID = &pid
	for _, outcome := range []serverapi.JobOutcome{serverapi.JobOutcomeCompleted, serverapi.JobOutcomeStopped} {
		if outcome == serverapi.JobOutcomeStopped {
			request.DurationSeconds = 10
		}
		created, err := client.CreateProfilingJobWithResponse(ctx, request)
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, created.StatusCode(), string(created.Body))
		task := created.JSON201.Data
		require.Equal(t, &pid, task.PID)

		stopSent := false
		for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
			response, err := client.GetProfilingJobWithResponse(ctx, task.RequestID)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode(), string(response.Body))
			task = response.JSON200.Data
			if task.Status == serverapi.JobStatusTerminal {
				break
			}
			if outcome == serverapi.JobOutcomeStopped && task.Status == serverapi.JobStatusRunning && !stopSent {
				stopped, err := client.StopProfilingJobWithResponse(ctx, task.RequestID)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, stopped.StatusCode(), string(stopped.Body))
				stopSent = true
			}
		}
		require.NotNil(t, task.Terminal)
		require.Equal(t, outcome, task.Terminal.Outcome, task.Terminal)
		require.Equal(t, &pid, task.PID)
		entries, err := os.ReadDir(outputDir)
		require.NoError(t, err)
		require.Empty(t, entries)
		raw, err := client.GetRawProfilesWithResponse(ctx, task.RequestID, nil)
		require.NoError(t, err)
		if outcome == serverapi.JobOutcomeStopped {
			require.Equal(t, http.StatusConflict, raw.StatusCode(), string(raw.Body))
			continue
		}
		require.Equal(t, http.StatusOK, raw.StatusCode(), string(raw.Body))
		require.Len(t, raw.JSON200.Data.Items, 1)
		item := raw.JSON200.Data.Items[0]
		require.Equal(t, profilingdomain.ProfileTypePyTorchTimeline, item.ProfileType)
		checkPyTorchTrace(t, item.Profile, pid)
	}
	listed, err := client.ListProfilingJobsWithResponse(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, listed.StatusCode(), string(listed.Body))
	require.Len(t, listed.JSON200.Data.Items, 2)
	for _, task := range listed.JSON200.Data.Items {
		require.Equal(t, &pid, task.PID)
	}
}
