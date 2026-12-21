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

package recording_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	"github.com/ccfos/huatuo/internal/profiling/perfetto/oncpu"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/internal/toolstream"
	"github.com/ccfos/huatuo/pkg/profiling"
	"github.com/ccfos/huatuo/pkg/profiling/store"
	"github.com/ccfos/huatuo/pkg/types"
)

// Run explicitly in an isolated VM with a disposable Elasticsearch node.
// The test starts the actual Agent, which owns the system Toolstream socket.
func TestAgentRecording(t *testing.T) {
	agent := os.Getenv("HUATUO_TEST_AGENT")
	address := os.Getenv("HUATUO_TEST_ES")
	if agent == "" || address == "" {
		t.Fatal("set HUATUO_TEST_AGENT and HUATUO_TEST_ES")
	}
	if _, err := os.Lstat(toolstream.DefaultSockPath); !os.IsNotExist(err) {
		t.Fatal("expected an unused Toolstream socket")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	taskID := uuid.NewString()
	cfg := store.Config{Addresses: []string{address}, Username: "integration", Password: "integration",
		Index: "events-" + taskID, FineGrainedRecordingIndex: "recordings-" + taskID}
	base := address + "/" + cfg.FineGrainedRecordingIndex
	es(t, http.MethodPut, base, `{"settings":{"number_of_shards":3,"number_of_replicas":0,"refresh_interval":"-1"},"mappings":{"properties":{"payload":{"type":"binary"}}}}`)
	defer es(t, http.MethodDelete, base, "")
	es(t, http.MethodPut, address+"/"+cfg.Index, `{"settings":{"number_of_replicas":0}}`)
	defer es(t, http.MethodDelete, address+"/"+cfg.Index, "")

	short := encode(t, taskID, 4)
	largeTask := uuid.NewString()
	large := encode(t, largeTask, 65536)
	if len(large) <= 1<<20 {
		t.Fatalf("need a multi-block input, got %d bytes", len(large))
	}
	t.Run("send", func(t *testing.T) {
		startAgent(t, agent, &cfg)
		for _, test := range []struct {
			task string
			data []byte
		}{{taskID, short}, {largeTask, large}} {
			if err := sendRecording(ctx, test.task, test.data); err != nil {
				t.Fatal(err)
			}
			t.Logf("published task=%s bytes=%d", test.task, len(test.data))
		}
		// A completed send can lose its ACK. Replaying identical bytes must
		// preserve the first publication, but a changed block must fail.
		if err := sendRecording(ctx, taskID, short); err != nil {
			t.Fatal(err)
		}
		changed := bytes.Clone(short)
		changed[0] ^= 1
		if err := sendRecording(ctx, taskID, changed); err == nil || !strings.Contains(err.Error(), "different content") {
			t.Fatalf("expected conflict: %v", err)
		}
	})
	if t.Failed() {
		return
	}
	// Neither the sender nor Agent is needed after publication. The recording
	// index has not been refreshed, and there is no summary for either task.
	var count struct {
		Count int `json:"count"`
	}
	es(t, http.MethodPost, address+"/"+cfg.Index+"/_refresh", "")
	if err := json.Unmarshal(es(t, http.MethodGet, address+"/"+cfg.Index+"/_count", ""), &count); err != nil || count.Count != 0 {
		t.Fatalf("unexpected summary documents: %d, err=%v", count.Count, err)
	}
	reader, err := store.NewRecordingStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close(ctx)
	verifyRecording(t, reader, taskID, short, 4)
	verifyRecording(t, reader, largeTask, large, 65536)
}

func es(t *testing.T, method, url, body string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 15 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode/100 != 2 {
		t.Fatalf("%s %s: %s: %s (%v)", method, url, res.Status, data, err)
	}
	return data
}

func startAgent(t *testing.T, agent string, cfg *store.Config) {
	t.Helper()
	dir := t.TempDir()
	conf := fmt.Sprintf(`EnabledModules = ["tracing_status"]
[HTTPServer]
ListenAddress = "127.0.0.1:0"
[HTTPServer.Auth]
BearerToken = "integration-test"
[Storage.LocalFile]
Path = ""
[Storage.Elasticsearch]
Address = %q
Username = %q
Password = %q
Index = %q
FineGrainedRecordingIndex = %q
`, cfg.Addresses[0], cfg.Username, cfg.Password, cfg.Index, cfg.FineGrainedRecordingIndex)
	if err := os.WriteFile(filepath.Join(dir, "huatuo-bamai.conf"), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(agent, "--config-dir", dir, "--region", "test", "--disable-kubelet")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Error(err)
			return
		}
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Agent exit: %v", err)
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("Agent did not shut down")
		}
	})
	deadline := time.After(30 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("Agent exited during startup: %v", err)
		case <-deadline:
			t.Fatal("Agent did not start")
		case <-time.After(100 * time.Millisecond):
			if _, err := os.Stat(toolstream.DefaultSockPath); err == nil {
				return
			}
		}
	}
}

func encode(t *testing.T, taskID string, count int) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := oncpu.NewEncoder(&buf, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; {
		batch := pipeline.OnCPUBatch{FrequencyHz: 100}
		for range min(count-i, 128) {
			hit := pipeline.OnCPUHit{
				KernelObservedNS: uint64(120+10*i) * 1_000_000, Count: 1,
				PID: 10, TID: 11, Comm: "worker", UserFrames: []types.ProfileFrame{{Name: "work"}},
			}
			if i == 1 {
				hit.KernelFrames = []types.ProfileFrame{{Name: "apic_timer_interrupt"}}
			}
			batch.Hits = append(batch.Hits, hit)
			i++
		}
		if err := enc.WriteBatch(&batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Finish(&perfetto.Metadata{TaskID: taskID, HostID: "node", BootID: "boot", StartNS: 0, EndNS: uint64(120+10*count) * 1_000_000}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sendRecording(ctx context.Context, taskID string, data []byte) error {
	client, err := toolstream.NewClient(&toolstream.ClientOptions{
		SockPath: toolstream.DefaultSockPath, ServiceName: profiling.RecordingServiceName, ToolName: "profiler", TaskID: taskID, Version: profiling.RecordingServiceVersion,
	})
	if err != nil {
		return err
	}
	defer client.Close()
	commit := profiling.RecordingCommit{TotalBytes: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	for len(data) > 0 {
		n := min(len(data), 50000)
		if err := client.SendBytes(ctx, data[:n], toolstream.SendOptions{}); err != nil {
			return err
		}
		data = data[n:]
	}
	return client.Send(ctx, commit, toolstream.SendOptions{End: true, Commit: true})
}

func verifyRecording(t *testing.T, s *store.RecordingStore, taskID string, want []byte, count int) {
	t.Helper()
	got, err := s.ReadOnCPU(t.Context(), taskID)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read %d bytes, expected %d: %v", len(got), len(want), err)
	}
	r, err := perfetto.DecodeOnCPU(got)
	if err != nil {
		t.Fatal(err)
	}
	if r.TaskID != taskID || len(r.Hits) != count {
		t.Fatalf("task %q with %d hits", r.TaskID, len(r.Hits))
	}
	var total int64
	var hits, irqs [2]int
	for i := range r.Hits {
		h := &r.Hits[i]
		total += h.WeightNS
		ms := h.KernelObservedNS / 1_000_000
		if ms >= 120 && ms < 160 {
			window := (ms - 120) / 20
			hits[window]++
			if len(h.KernelFrames) > 0 && h.KernelFrames[0].Name == "apic_timer_interrupt" {
				irqs[window]++
			}
		}
	}
	t.Logf("verified bytes=%d hits=%d weight_ns=%d selection=%v interrupts=%v", len(got), count, total, hits, irqs)
	if total != int64(count)*10_000_000 || hits != [2]int{2, 2} || irqs != [2]int{1, 0} {
		t.Fatal("wrong full or selected profile")
	}
}
