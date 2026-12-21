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
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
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
	"github.com/ccfos/huatuo/internal/storage/driver"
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
	cfg := store.Config{
		Addresses: []string{address}, Username: "integration", Password: "integration",
		Index: "events-" + taskID,
	}
	recordingIndex := "recordings-" + taskID
	base := address + "/" + recordingIndex
	mapping, err := os.ReadFile("docs/configuration/fine-grained-recordings.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(mapping, &schema); err != nil {
		t.Fatal(err)
	}
	schema["settings"] = map[string]any{"number_of_shards": 3, "number_of_replicas": 0, "refresh_interval": "-1"}
	body, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	es(t, http.MethodPut, base, string(body))
	defer es(t, http.MethodDelete, base, "")
	es(t, http.MethodPut, address+"/"+cfg.Index, `{"settings":{"number_of_replicas":0}}`)
	defer es(t, http.MethodDelete, address+"/"+cfg.Index, "")

	short := encode(t, taskID, 4)
	largeTask := uuid.NewString()
	large := encode(t, largeTask, 65536)
	if len(large) <= 1<<20 {
		t.Fatalf("need a multi-block input, got %d bytes", len(large))
	}
	lossTask := uuid.NewString()
	loss := encode(t, lossTask, 0)
	reader, err := store.NewRecordingStore(ctx, cfg, recordingIndex)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close(ctx)

	t.Run("send", func(t *testing.T) {
		// Observe real ES writes so both disconnects happen at known points.
		target, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(target)
		firstBlock := make(chan struct{})
		interrupted, interrupt := context.WithCancel(ctx)
		defer interrupt()
		disconnected := make(chan struct{})
		proxy.ModifyResponse = func(res *http.Response) error {
			if res.StatusCode == http.StatusCreated {
				switch filepath.Base(res.Request.URL.Path) {
				case largeTask + ":native.oncpu:1:block:0":
					close(firstBlock)
				case taskID + ":native.oncpu:1:published":
					// Cancel the sender while the Agent is still waiting for ES.
					interrupt()
					<-disconnected
				}
			}
			return nil
		}
		server := httptest.NewServer(proxy)
		t.Cleanup(server.Close)
		agentCfg := cfg
		agentCfg.Addresses = []string{server.URL}
		startAgent(t, agent, &agentCfg, recordingIndex)
		if err := sendRecording(ctx, largeTask, large[:1<<20+1], false); err != nil {
			t.Fatal(err)
		}
		select {
		case <-firstBlock:
		case <-time.After(10 * time.Second):
			t.Fatal("missing first block")
		}
		if data, err := reader.ReadOnCPU(ctx, largeTask); data != nil || !errors.Is(err, driver.ErrNotFound) {
			t.Fatalf("unpublished block was readable: %v", err)
		}
		t.Log("disconnect before commit left a block without a readable recording")

		err = sendRecording(interrupted, taskID, short, true)
		close(disconnected)
		if !errors.Is(err, toolstream.ErrOutputCanceled) || !strings.Contains(err.Error(), "outcome unconfirmed") {
			t.Fatalf("commit interruption: %v", err)
		}
		verifyRecording(t, reader, taskID, short, 4)
		t.Log("disconnect after ES publication left the sender unconfirmed and the recording readable")

		for _, test := range []struct {
			task string
			data []byte
		}{{largeTask, large}, {taskID, short}, {lossTask, loss}} {
			if err := sendRecording(ctx, test.task, test.data, true); err != nil {
				t.Fatal(err)
			}
			t.Logf("published task=%s bytes=%d", test.task, len(test.data))
		}
		changed := bytes.Clone(short)
		changed[0] ^= 1
		if err := sendRecording(ctx, taskID, changed, true); err == nil || !strings.Contains(err.Error(), "different content") {
			t.Fatalf("expected conflict: %v", err)
		}
	})
	if t.Failed() {
		return
	}
	// Neither the sender nor Agent is needed after publication. The recording
	// index has not been refreshed, and there is no summary for any task.
	var count struct {
		Count int `json:"count"`
	}
	es(t, http.MethodPost, address+"/"+cfg.Index+"/_refresh", "")
	if err := json.Unmarshal(es(t, http.MethodGet, address+"/"+cfg.Index+"/_count", ""), &count); err != nil || count.Count != 0 {
		t.Fatalf("unexpected summary documents: %d, err=%v", count.Count, err)
	}
	verifyRecording(t, reader, taskID, short, 4)
	verifyRecording(t, reader, largeTask, large, 65536)
	verifyRecording(t, reader, lossTask, loss, 0)

	checkIndependentResults(t, agent, cfg, recordingIndex, reader)
	t.Run("published-results", func(t *testing.T) {
		checkPublishedResults(t, agent, &cfg, recordingIndex, reader)
	})
	if profiler := os.Getenv("HUATUO_TEST_PROFILER"); profiler != "" {
		checkLiveProfiler(t, profiler, agent, cfg, recordingIndex, reader)
	}
}

func sendSummaryWindow(t *testing.T, ctx context.Context, id string) *toolstream.Client {
	t.Helper()
	client, err := toolstream.NewClient(&toolstream.ClientOptions{
		SockPath: toolstream.DefaultSockPath, ServiceName: profiling.StoreServiceName,
		ToolName: "profiler", TaskID: id, Version: "3",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	window := types.AggregationWindow{
		ProfileType: profiling.ProfileTypeCpuSample,
		Aggregated: types.AggregatedProfile{
			TimeNanos: time.Now().UnixNano(),
			Frames:    []types.ProfileFrame{{Name: "work"}},
			Stacks:    [][]uint32{{0}},
			Samples:   []types.AggregatedSample{{UserStack: 1, Value: 40000000}},
		},
	}
	if err := client.Send(ctx, &window, toolstream.SendOptions{}); err != nil {
		t.Fatal(err)
	}
	return client
}

// Open both connections for the same UUID and check both commit responses
// against the publications in ES. Block writes to only one index at a time.
func checkIndependentResults(t *testing.T, agent string, cfg store.Config, recordingIndex string, reader *store.RecordingStore) {
	ctx := t.Context()
	summaries, err := store.NewFromConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer summaries.Close(ctx)
	for _, test := range []struct{ name, index, blocked, recordingError string }{
		{"both", recordingIndex, "", ""},
		{"summary-blocked", recordingIndex, cfg.Index, ""},
		{"recording-blocked", recordingIndex, recordingIndex, "403"},
		{"disabled", "", "", "no handler registered"},
		{"same-index", cfg.Index, "", "no handler registered"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.blocked != "" {
				settings := cfg.Addresses[0] + "/" + test.blocked + "/_settings"
				es(t, http.MethodPut, settings, `{"index.blocks.write":true}`)
				defer es(t, http.MethodPut, settings, `{"index.blocks.write":false}`)
			}
			startAgent(t, agent, &cfg, test.index)
			id := uuid.NewString()
			client := sendSummaryWindow(t, ctx, id)
			data := encode(t, id, 4)
			recordingErr := sendRecording(ctx, id, data, true)
			summaryErr := client.Send(ctx, nil, toolstream.SendOptions{End: true, Commit: true})
			wantSummary := test.blocked != cfg.Index
			if (summaryErr == nil) != wantSummary || (summaryErr != nil && !strings.Contains(summaryErr.Error(), "403")) {
				t.Fatalf("summary commit: %v", summaryErr)
			}
			if ok, err := summaries.IsCommitted(ctx, id); err != nil || ok != wantSummary {
				t.Fatalf("summary published=%v, want %v: %v", ok, wantSummary, err)
			}
			if test.recordingError == "" {
				if recordingErr != nil {
					t.Fatal(recordingErr)
				}
				verifyRecording(t, reader, id, data, 4)
				return
			}
			if recordingErr == nil || !strings.Contains(recordingErr.Error(), test.recordingError) {
				t.Fatalf("expected recording failure %q, got %v", test.recordingError, recordingErr)
			}
			if got, err := reader.ReadOnCPU(ctx, id); got != nil || !errors.Is(err, driver.ErrNotFound) {
				t.Fatalf("unexpected recording: %v", err)
			}
		})
	}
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

func startAgent(t *testing.T, agent string, cfg *store.Config, recordingIndex string) {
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
`, cfg.Addresses[0], cfg.Username, cfg.Password, cfg.Index, recordingIndex)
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
			state := cmd.ProcessState
			usage := state.SysUsage().(*syscall.Rusage)
			t.Logf("Agent process cpu=%s maxrss_kib=%d", state.UserTime()+state.SystemTime(), usage.Maxrss)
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

func encode(t *testing.T, taskID string, count int, clocks ...perfetto.ClockSnapshot) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := oncpu.NewEncoder(&buf, 100)
	if err != nil {
		t.Fatal(err)
	}
	if count == 0 {
		if err := enc.WriteBatch(&pipeline.OnCPUBatch{DroppedSamples: map[string]uint64{types.DropReasonCollection: 7}}); err != nil {
			t.Fatal(err)
		}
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
	if err := enc.Finish(&perfetto.Metadata{
		TaskID: taskID, HostID: "node", BootID: "boot",
		EndNS: uint64(120+10*count) * 1_000_000, Clocks: clocks,
	}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sendRecording(ctx context.Context, taskID string, data []byte, publish bool) error {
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
	if !publish {
		return nil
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
	if count == 0 {
		if r.DroppedSamples != 7 {
			t.Fatalf("expected 7 dropped samples, got %d", r.DroppedSamples)
		}
		t.Logf("verified bytes=%d hits=0 dropped=%d", len(got), r.DroppedSamples)
		return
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

// Exercise the installed binaries together. No synthetic batches or
// precomputed summary are supplied to either connection.
func checkLiveProfiler(t *testing.T, profiler, agent string, cfg store.Config, recordingIndex string, reader *store.RecordingStore) {
	summaries, err := store.NewFromConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer summaries.Close(t.Context())
	for _, tc := range []struct {
		name, blocked string
		dual          bool
		wantExit      int
	}{
		{"summary-only", "", false, 0},
		{"dual", "", true, 0},
		{"no-summary", cfg.Index, true, 1},
		{"no-recording", recordingIndex, true, 1},
	} {
		t.Run("live-"+tc.name, func(t *testing.T) {
			if tc.blocked != "" {
				settings := cfg.Addresses[0] + "/" + tc.blocked + "/_settings"
				es(t, http.MethodPut, settings, `{"index.blocks.write":true}`)
				defer es(t, http.MethodPut, settings, `{"index.blocks.write":false}`)
			}
			startAgent(t, agent, &cfg, recordingIndex)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			load := exec.CommandContext(ctx, "yes")
			devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer devNull.Close()
			load.Stdout = devNull
			if err := load.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = load.Process.Kill()
				_ = load.Wait()
			}()
			taskID := uuid.NewString()
			args := []string{
				"--type", "cpu", "--language", "c", "--cpu-mode", "oncpu",
				"--duration", "2", "--aggr-interval", "1", "--freq", "99", "--verbose",
				"--output-format", "remote-store", "--output-path", toolstream.DefaultSockPath, "--task-id", taskID,
			}
			if tc.dual {
				args = append(args, "--with-recording")
			}
			cmd := exec.CommandContext(ctx, profiler, args...)
			start := time.Now()
			logs, err := cmd.CombinedOutput()
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != tc.wantExit {
				t.Fatalf("profiler exit=%v, want %d: %s", err, tc.wantExit, logs)
			}
			state := cmd.ProcessState
			usage := state.SysUsage().(*syscall.Rusage)
			t.Logf("live profiler exit=%d elapsed=%s cpu=%s maxrss_kib=%d\n%s", state.ExitCode(), time.Since(start),
				state.UserTime()+state.SystemTime(), usage.Maxrss, logs)

			if tc.wantExit != 0 {
				wantStatus := "summary confirmed, recording failed"
				if tc.blocked == cfg.Index {
					wantStatus = "summary failed, recording confirmed"
				}
				if !bytes.Contains(logs, []byte(wantStatus)) {
					t.Fatalf("expected %q in diagnostics", wantStatus)
				}
			}
			wantSummary := tc.blocked != cfg.Index
			if ok, err := summaries.IsCommitted(ctx, taskID); err != nil || ok != wantSummary {
				t.Fatalf("summary published=%v want=%v: %v", ok, wantSummary, err)
			}
			var summary map[string]int64
			var lost uint64
			if wantSummary {
				es(t, http.MethodPost, cfg.Addresses[0]+"/"+cfg.Index+"/_refresh", "")
				docs, err := summaries.ListByTracerID(ctx, taskID, 100, 0)
				if err != nil || len(docs) == 0 {
					t.Fatalf("read %d windows: %v", len(docs), err)
				}
				summary, lost = summaryWeights(t, docs)
			}
			data, err := reader.ReadOnCPU(ctx, taskID)
			if !tc.dual || tc.blocked == recordingIndex {
				if data != nil || !errors.Is(err, driver.ErrNotFound) {
					t.Fatalf("unexpected recording: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			r, err := perfetto.DecodeOnCPU(data)
			if err != nil {
				t.Fatal(err)
			}
			verifyLiveRecording(t, taskID, r, len(data))
			if wantSummary && (r.DroppedSamples != lost || !maps.Equal(summary, recordingWeights(r))) {
				t.Fatalf("stack/label weights or losses differ across %d windows' groups and %d hits", len(summary), len(r.Hits))
			}
		})
	}
}

func verifyLiveRecording(t *testing.T, taskID string, r *perfetto.Recording, size int) {
	t.Helper()
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		t.Fatal(err)
	}
	if r.TaskID != taskID || r.HostID != host || r.BootID != strings.TrimSpace(string(boot)) ||
		r.FrequencyHz != 99 || len(r.Hits) == 0 || len(r.Clocks) < 3 || r.Clocks[0].MonotonicNS != r.StartNS ||
		r.Clocks[len(r.Clocks)-1].MonotonicNS != r.EndNS {
		t.Fatalf("invalid capture: %+v, %d Hz, %d hits", r.Metadata, r.FrequencyHz, len(r.Hits))
	}
	mid := r.StartNS + (r.EndNS-r.StartNS)/2
	var halves [2]int
	for i := range r.Hits {
		h := &r.Hits[i]
		if h.KernelObservedNS < r.StartNS || h.KernelObservedNS >= r.EndNS || h.Count != 1 || h.WeightNS != 1_000_000_000/99 {
			t.Fatalf("invalid live hit: %+v", h)
		}
		if h.KernelObservedNS < mid {
			halves[0]++
		} else {
			halves[1]++
		}
	}
	if halves[0] == 0 || halves[1] == 0 {
		t.Fatalf("empty live selection: %v", halves)
	}
	t.Logf("live recording bytes=%d hits=%d halves=%v dropped=%d clocks=%d", size, len(r.Hits), halves, r.DroppedSamples, len(r.Clocks))
}

// Compare across window boundaries. The pprof representation orders frames
// leaf first and appends _[k] to kernel symbols.
func recordingWeights(r *perfetto.Recording) map[string]int64 {
	weights := make(map[string]int64)
	for i := range r.Hits {
		h := &r.Hits[i]
		var key strings.Builder
		fmt.Fprintf(&key, "%d/%d/%q", h.PID, h.CPU, h.Comm)
		for j := len(h.KernelFrames) - 1; j >= 0; j-- {
			f := h.KernelFrames[j]
			fmt.Fprintf(&key, "/%q/%q/%d", f.Name+"_[k]", f.File, f.Line)
		}
		for j := len(h.UserFrames) - 1; j >= 0; j-- {
			f := h.UserFrames[j]
			fmt.Fprintf(&key, "/%q/%q/%d", f.Name, f.File, f.Line)
		}
		weights[key.String()] += h.WeightNS
	}
	return weights
}

func summaryWeights(t *testing.T, docs []*store.Document) (map[string]int64, uint64) {
	t.Helper()
	weights := make(map[string]int64)
	var lost uint64
	var total int64
	for _, doc := range docs {
		if m := doc.ProfileData.Metrics; m != nil {
			lost += m.DroppedSamples[types.DropReasonCollection]
		}
		p := doc.ProfileData.Profile
		for _, sample := range p.Sample {
			labels := make(map[string]string)
			for _, label := range sample.Label {
				labels[p.StringTable[label.Key]] = p.StringTable[label.Str]
			}
			var key strings.Builder
			fmt.Fprintf(&key, "%s/%s/%q", labels[types.ProfileLabelPID], labels[types.ProfileLabelCPU], labels[types.ProfileLabelComm])
			for _, id := range sample.LocationId {
				line := p.Location[id-1].Line[0]
				f := p.Function[line.FunctionId-1]
				fmt.Fprintf(&key, "/%q/%q/%d", p.StringTable[f.Name], p.StringTable[f.Filename], line.Line)
			}
			weights[key.String()] += sample.Value[0]
			total += sample.Value[0]
		}
	}
	if total <= 0 {
		t.Fatal("empty live summary")
	}
	t.Logf("live summary windows=%d groups=%d weight_ns=%d dropped=%d", len(docs), len(weights), total, lost)
	return weights, lost
}

// TestResourceCapture compares alternating modes under a fixed CPU load. It
// records both process lifetimes, including startup and final publication.
func TestResourceCapture(t *testing.T) {
	work := os.Getenv("RESOURCE_WORK")
	if work == "" {
		t.Skip("requires isolated CI VM")
	}
	ctx := t.Context()
	address := os.Getenv("HUATUO_TEST_ES")
	cfg := store.Config{Addresses: []string{address}, Username: "integration", Password: "integration", Index: os.Getenv("RESOURCE_MAIN")}
	idx := os.Getenv("RESOURCE_RECORDINGS")
	recordings, err := store.NewRecordingStore(ctx, cfg, idx)
	if err != nil {
		t.Fatal(err)
	}
	defer recordings.Close(ctx)
	summaries, err := store.NewFromConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer summaries.Close(ctx)
	target, err := url.Parse(address)
	if err != nil {
		t.Fatal(err)
	}
	load := exec.CommandContext(ctx, "yes")
	if err := load.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = load.Process.Kill(); _ = load.Wait() }()
	for n, mode := range []string{"summary", "dual", "dual", "summary", "dual", "summary", "summary", "dual", "lag0", "lag200", "lag200", "lag0"} {
		t.Run(fmt.Sprintf("%02d-%s", n, mode), func(t *testing.T) {
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.ModifyResponse = func(res *http.Response) error {
				if res.StatusCode == http.StatusCreated && strings.HasPrefix(res.Request.URL.Path, "/"+idx+"/") {
					if mode == "lag200" {
						time.Sleep(200 * time.Millisecond)
					}
					fmt.Printf("REC_WRITE %d %s\n", n, filepath.Base(res.Request.URL.Path))
				}
				return nil
			}
			agentCfg := cfg
			if strings.HasPrefix(mode, "lag") {
				srv := httptest.NewServer(proxy)
				t.Cleanup(srv.Close)
				agentCfg.Addresses = []string{srv.URL}
			}
			startAgent(t, os.Getenv("HUATUO_TEST_AGENT"), &agentCfg, idx)
			id := uuid.NewString()
			args := []string{"--type", "cpu", "--language", "c", "--cpu-mode", "oncpu", "--duration", "5", "--aggr-interval", "1", "--freq", "99", "--output-format", "remote-store", "--output-path", toolstream.DefaultSockPath, "--task-id", id}
			if mode != "summary" {
				args = append(args, "--with-recording")
			}
			taskCtx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			defer cancel()
			cmd := exec.CommandContext(taskCtx, os.Getenv("HUATUO_TEST_PROFILER"), args...)
			start := time.Now()
			out, err := cmd.CombinedOutput()
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("profiler: %v: %s", err, out)
			}
			if ok, err := summaries.IsCommitted(taskCtx, id); err != nil || !ok {
				t.Fatalf("summary %v %v", ok, err)
			}
			es(t, http.MethodPost, address+"/"+cfg.Index+"/_refresh", "")
			docs, err := summaries.ListByTracerID(taskCtx, id, 100, 0)
			if err != nil || len(docs) == 0 {
				t.Fatalf("windows %d: %v", len(docs), err)
			}
			summary, dropped := summaryWeights(t, docs)
			var weight int64
			for _, v := range summary {
				weight += v
			}
			raw, err := recordings.ReadOnCPU(taskCtx, id)
			if mode == "summary" {
				if raw != nil || !errors.Is(err, driver.ErrNotFound) {
					t.Fatalf("unexpected recording %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				rec, err := perfetto.DecodeOnCPU(raw)
				if err != nil {
					t.Fatal(err)
				}
				verifyLiveRecording(t, id, rec, len(raw))
				if rec.DroppedSamples != dropped || !maps.Equal(summary, recordingWeights(rec)) {
					t.Fatal("weight mismatch")
				}
			}
			st := cmd.ProcessState
			fmt.Printf("CAPTURE %d %s %d %d %d %d %d %d\n", n, mode, elapsed.Microseconds(), (st.UserTime() + st.SystemTime()).Microseconds(), st.SysUsage().(*syscall.Rusage).Maxrss, len(raw), weight/(1_000_000_000/99), dropped)
		})
	}
}
