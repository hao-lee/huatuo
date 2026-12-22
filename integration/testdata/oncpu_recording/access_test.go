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
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	querierv1 "github.com/grafana/pyroscope/api/gen/proto/go/querier/v1"
	"google.golang.org/protobuf/proto"

	apiv1 "github.com/ccfos/huatuo/apis/v1"
	nodeapi "github.com/ccfos/huatuo/apis/v1/node"
	serverapi "github.com/ccfos/huatuo/apis/v1/server"
	"github.com/ccfos/huatuo/client"
	"github.com/ccfos/huatuo/cmd/huatuo-apiserver/handlers"
	"github.com/ccfos/huatuo/internal/httpserver"
	"github.com/ccfos/huatuo/internal/job"
	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	"github.com/ccfos/huatuo/internal/profiling/perfetto/oncpu"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/internal/toolstream"
	"github.com/ccfos/huatuo/pkg/observation"
	"github.com/ccfos/huatuo/pkg/profiling"
	"github.com/ccfos/huatuo/pkg/profiling/store"
	"github.com/ccfos/huatuo/pkg/types"
)

// Control only the Job lifecycle. A separate real Agent receives both streams.
type resultNode struct{}

func (n resultNode) StartOperation(ctx context.Context, host string, req *nodeapi.StartOperationRequest) (*nodeapi.Operation, error) {
	return n.GetOperation(ctx, host, req.RequestID)
}

func (resultNode) GetOperation(_ context.Context, host, id string) (*nodeapi.Operation, error) {
	op := &nodeapi.Operation{RequestID: id, Status: nodeapi.OperationStatusTerminal}
	switch host {
	case "running":
		op.Status = nodeapi.OperationStatusRunning
	case "failed":
		reason := string(nodeapi.ErrorCodeExecutionFailed)
		op.Terminal = &nodeapi.OperationTerminal{Outcome: nodeapi.OperationOutcomeFailed, Reason: &reason}
	case "unknown":
		return nil, &client.NodeError{StatusCode: http.StatusNotFound, Code: nodeapi.ErrorCodeOperationNotFound}
	default:
		op.Terminal = &nodeapi.OperationTerminal{Outcome: nodeapi.OperationOutcomeCompleted}
	}
	return op, nil
}

func (resultNode) StopOperation(_ context.Context, _, id string) (*nodeapi.Operation, error) {
	return &nodeapi.Operation{RequestID: id, Status: nodeapi.OperationStatusTerminal, Terminal: &nodeapi.OperationTerminal{Outcome: nodeapi.OperationOutcomeStopped}}, nil
}

func waitForJob(t *testing.T, jobs *job.Manager, id string, status job.Status, outcome job.Outcome) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		j, err := jobs.Get(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if j.Status == status {
			if status == job.StatusTerminal && (j.Terminal == nil || j.Terminal.Outcome != outcome) {
				t.Fatalf("terminal result %+v, want %s", j.Terminal, outcome)
			}
			return
		}
	}
	t.Fatalf("Job %s did not reach %s", id, status)
}

func startResultAPI(t *testing.T, jobs *job.Manager, summaries *store.Store, recordings *store.RecordingStore) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	read := []string{"GET /v1/profiling/**"}
	server, err := handlers.Start(&handlers.ServerOptions{
		Addr: addr, JobManager: jobs, ProfileStorage: summaries, RecordingStorage: recordings,
		AuthUsers: []httpserver.UserConfig{
			{ID: "owner", BearerToken: "owner", Permissions: read},
			{ID: "other", BearerToken: "other", Permissions: read},
			{ID: "admin", BearerToken: "admin", IsAdmin: true},
			{ID: "restricted", BearerToken: "restricted", Permissions: []string{"GET /v1/profiling/*/raw"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := server.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return "http://" + addr + "/v1/profiling/"
}

func checkPublishedResults(t *testing.T, agent string, cfg *store.Config, index string, recordings *store.RecordingStore) {
	ctx := t.Context()
	dsn := filepath.Join(t.TempDir(), "jobs.db")
	policy := job.Policy{MaxJobsPerHost: 10, MaxTotalJobs: 10}
	jobs, err := job.NewManager(ctx, resultNode{}, &job.ManagerConfig{
		StoreDSN: dsn, ProfilingPolicy: policy, TracingPolicy: policy,
		StatusPollInterval: 20 * time.Millisecond, PendingTimeout: time.Minute,
		CompletionGracePeriod: time.Minute, NodeUnavailableGracePeriod: time.Second, JobRetentionPeriod: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := jobs.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	summaries, err := store.NewFromConfig(ctx, *cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := summaries.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	base := startResultAPI(t, jobs, summaries, recordings)
	create := func(host string, dual bool) string {
		t.Helper()
		j, err := jobs.Create(ctx, &job.CreateRequest{
			UserID: "owner", Hostname: host, Duration: time.Minute, Scope: observation.ScopeTypeHost,
			Spec: job.Spec{Profiling: &profiling.Spec{
				Type: profiling.TypeCPU, Language: profiling.LanguageC,
				Mode: profiling.ModeOnCPU, WithRecording: dual,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return j.ID
	}
	const (
		summary   = "/results/summary"
		recording = "/results/recording"
		flame     = recording + "/flamegraph?"
		elapsed   = flame + "time_basis=elapsed_ns"
		first     = elapsed + "&start=120000000&end=140000000"
		second    = elapsed + "&start=140000000&end=160000000"
		wall      = flame + "time_basis=unix_ms&start=1735732800119&end=1735732800139"
	)
	get := func(t *testing.T, user, id, path string, status int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+id+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		if user != "" {
			req.Header.Set("Authorization", "Bearer "+user)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status {
			t.Fatalf("%s GET %s: got %d, want %d: %.256s", user, path, resp.StatusCode, status, body)
		}
		if path == recording && status == http.StatusOK {
			if resp.Header.Get("Content-Type") != "application/octet-stream" || resp.ContentLength != int64(len(body)) {
				t.Fatalf("recording headers: %v", resp.Header)
			}
		} else if strings.HasPrefix(path, flame) && status == http.StatusOK {
			if resp.Header.Get("Content-Type") != "application/proto" {
				t.Fatalf("flame graph headers: %v", resp.Header)
			}
		} else if !json.Valid(body) {
			t.Fatalf("%s: expected JSON, got %.256s", path, body)
		}
		return body
	}

	both := create("running", true)
	waitForJob(t, jobs, both, job.StatusRunning, "")
	for _, path := range []string{summary, recording, first} {
		get(t, "owner", both, path, http.StatusConflict)
	}
	onlyRecording := create("failed", true)
	onlySummary := create("unknown", true)
	legacy := create("legacy", false)
	wrongTask := create("completed", true)
	invalid := create("completed", true)
	const epoch = 1_735_732_800_000_000_000
	data := encode(t, both, 4,
		perfetto.ClockSnapshot{MonotonicNS: 0, RealtimeBeforeNS: epoch - 5, RealtimeAfterNS: epoch + 5},
		perfetto.ClockSnapshot{MonotonicNS: 160_000_000, RealtimeBeforeNS: epoch + 159_999_995, RealtimeAfterNS: epoch + 160_000_005},
	)
	t.Run("publish", func(t *testing.T) {
		startAgent(t, agent, cfg, index)
		for _, id := range []string{both, onlySummary, legacy} {
			sender := sendSummaryWindow(t, ctx, id)
			if err := sender.Send(ctx, nil, toolstream.SendOptions{End: true, Commit: true}); err != nil {
				t.Fatal(err)
			}
		}
		for id, body := range map[string][]byte{
			both: data, onlyRecording: encode(t, onlyRecording, 4),
			wrongTask: data, invalid: []byte("invalid trace"),
		} {
			if err := sendRecording(ctx, id, body, true); err != nil {
				t.Fatal(err)
			}
		}
	})
	if t.Failed() {
		return
	}
	// Agent has exited. The active Job and stopped Job see the same publications.
	for _, path := range []string{summary, recording, first} {
		get(t, "", both, path, http.StatusUnauthorized)
		get(t, "other", both, path, http.StatusForbidden)
		get(t, "restricted", "missing-job", path, http.StatusForbidden)
		get(t, "admin", both, path, http.StatusOK)
		get(t, "owner", both, path, http.StatusOK)
	}
	get(t, "owner", both, "/raw", http.StatusConflict)
	if _, err := jobs.Stop(ctx, both); err != nil {
		t.Fatal(err)
	}
	waitForJob(t, jobs, both, job.StatusTerminal, job.OutcomeStopped)
	get(t, "owner", both, "/raw", http.StatusConflict)
	if !bytes.Equal(get(t, "owner", both, recording, http.StatusOK), data) {
		t.Fatal("changed recording")
	}
	var page serverapi.RawProfilePageResponse
	if err := json.Unmarshal(get(t, "owner", both, summary+"?limit=1", http.StatusOK), &page); err != nil || len(page.Data.Items) != 1 || page.Data.Limit != 1 || page.Data.HasMore {
		t.Fatalf("summary page: %+v, %v", page.Data, err)
	}
	get(t, "owner", both, summary+"?limit=101", http.StatusBadRequest)
	waitForJob(t, jobs, onlyRecording, job.StatusTerminal, job.OutcomeFailed)
	waitForJob(t, jobs, onlySummary, job.StatusTerminal, job.OutcomeUnknown)
	waitForJob(t, jobs, legacy, job.StatusTerminal, job.OutcomeCompleted)
	get(t, "owner", onlyRecording, recording, http.StatusOK)
	get(t, "owner", onlyRecording, summary, http.StatusNotFound)
	if !bytes.Equal(get(t, "owner", onlySummary, summary, http.StatusOK), get(t, "owner", onlySummary, "/raw", http.StatusOK)) {
		t.Fatal("summary differs from the existing raw page")
	}
	get(t, "owner", onlySummary, recording, http.StatusNotFound)
	// The only interrupt occurs at 130 ms. Both adjacent ranges weigh 20 ms.
	for _, id := range []string{both, onlyRecording} {
		checkSelection(t, get(t, "owner", id, first, http.StatusOK), 20_000_000, true)
		checkSelection(t, get(t, "owner", id, second, http.StatusOK), 20_000_000, false)
	}
	checkSelection(t, get(t, "owner", both, wall, http.StatusOK), 20_000_000, true)
	checkSelection(t, get(t, "owner", both, elapsed+"&start=130000000&end=130000001", http.StatusOK), 10_000_000, true)
	checkSelection(t, get(t, "owner", both, elapsed+"&start=131000000&end=132000000", http.StatusOK), 0, false)
	checkSelectionError(t, get(t, "owner", both, elapsed+"&start=161000000&end=162000000", http.StatusBadRequest), serverapi.ErrorCodeSelectionOutsideRecording)
	checkSelectionError(t, get(t, "owner", onlyRecording, wall, http.StatusConflict), serverapi.ErrorCodeRecordingClockUncertain)
	uncertain := flame + "time_basis=unix_ms&start=1735732800120&end=1735732800140"
	checkSelectionError(t, get(t, "owner", both, uncertain, http.StatusConflict), serverapi.ErrorCodeRecordingClockUncertain)
	get(t, "owner", both, elapsed+"&start=15&end=15", http.StatusBadRequest)
	get(t, "owner", both, flame+"start=1&end=2", http.StatusBadRequest)
	get(t, "owner", onlySummary, first, http.StatusNotFound)
	get(t, "owner", legacy, first, http.StatusNotFound)
	get(t, "owner", wrongTask, first, http.StatusServiceUnavailable)
	get(t, "owner", legacy, "/raw", http.StatusOK)
	get(t, "owner", legacy, summary, http.StatusNotFound)
	get(t, "owner", legacy, recording, http.StatusNotFound)
	get(t, "owner", wrongTask, recording, http.StatusServiceUnavailable)
	get(t, "owner", invalid, recording, http.StatusServiceUnavailable)
	// An oversized publication must be rejected before fetching its blocks.
	es(t, http.MethodPost, cfg.Addresses[0]+"/"+index+"/_update/"+invalid+":native.oncpu:1:published",
		`{"doc":{"total_bytes":67108865,"block_count":65}}`)
	get(t, "owner", invalid, recording, http.StatusRequestEntityTooLarge)
	for _, tc := range []struct{ blocked, available, unavailable string }{
		{cfg.Index, recording, summary}, {index, summary, recording},
	} {
		t.Run("deny-"+tc.blocked, func(t *testing.T) {
			settings := cfg.Addresses[0] + "/" + tc.blocked + "/_settings"
			es(t, http.MethodPut, settings, `{"index.blocks.read":true}`)
			defer es(t, http.MethodPut, settings, `{"index.blocks.read":false}`)
			get(t, "owner", both, tc.available, http.StatusOK)
			get(t, "owner", both, tc.unavailable, http.StatusServiceUnavailable)
			if tc.blocked == cfg.Index {
				checkSelection(t, get(t, "owner", both, first, http.StatusOK), 20_000_000, true)
			} else {
				get(t, "owner", both, first, http.StatusServiceUnavailable)
			}
		})
	}
	es(t, http.MethodDelete, cfg.Addresses[0]+"/"+index+"/_doc/"+both+":native.oncpu:1:block:0", "")
	get(t, "owner", both, recording, http.StatusServiceUnavailable)
	get(t, "owner", both, first, http.StatusServiceUnavailable)
	get(t, "owner", both, summary, http.StatusOK)
	// Simulate retention removing the Job while ES still holds its recording.
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "DELETE FROM jobs WHERE id = ?", onlyRecording); err != nil {
		t.Fatal(err)
	}
	get(t, "admin", onlyRecording, recording, http.StatusNotFound)
	get(t, "admin", onlyRecording, first, http.StatusNotFound)
}

func checkSelection(t *testing.T, body []byte, weight int64, interrupt bool) {
	t.Helper()
	var result querierv1.SelectMergeStacktracesResponse
	if err := proto.Unmarshal(body, &result); err != nil {
		t.Fatal(err)
	}
	graph := result.Flamegraph
	if graph == nil || graph.Total != weight || slices.Contains(graph.Names, "apic_timer_interrupt_[k]") != interrupt {
		t.Fatalf("expected total %d, interrupt %t, got %v", weight, interrupt, graph)
	}
	if weight != 0 && (!slices.Contains(graph.Names, "[comm=worker,pid=10]") || !slices.Contains(graph.Names, "work")) {
		t.Fatalf("missing group or user frame: %v", graph)
	}
	t.Logf("selected weight_ns=%d interrupt=%t", graph.Total, interrupt)
}

func checkSelectionError(t *testing.T, body []byte, want apiv1.ErrorCode) {
	t.Helper()
	var result apiv1.ErrorResponse
	if err := json.Unmarshal(body, &result); err != nil || result.Error.Code != want {
		t.Fatalf("expected %s, got %s (%v)", want, body, err)
	}
}

// TestResourceFixtures seeds the private database before the API server starts.
// Only the Job lifecycle is simulated. The actual Agent publishes every trace.
func TestResourceFixtures(t *testing.T) {
	dsn := os.Getenv("RESOURCE_WORK")
	if dsn == "" {
		t.Skip("requires isolated CI VM")
	}
	ctx := t.Context()
	policy := job.Policy{MaxJobsPerHost: 10, MaxTotalJobs: 10}
	jobs, err := job.NewManager(ctx, resultNode{}, &job.ManagerConfig{
		StoreDSN: filepath.Join(dsn, "jobs.db"), ProfilingPolicy: policy, TracingPolicy: policy,
		StatusPollInterval: 20 * time.Millisecond, PendingTimeout: time.Minute, CompletionGracePeriod: time.Minute,
		NodeUnavailableGracePeriod: time.Second, JobRetentionPeriod: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := jobs.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	const start = uint64(1_000_000_000)
	const wall = uint64(1_735_732_800_000_000_000)
	const duration = uint64(10 * time.Second)
	for _, c := range []struct {
		name         string
		cpus, stacks int
	}{
		{"small", 1, 1}, {"simple", 64, 1}, {"medium0", 64, 128}, {"medium1", 64, 128},
		{"medium2", 64, 128}, {"medium3", 64, 128}, {"large", 256, 128}, {"large2", 256, 128},
	} {
		task, err := jobs.Create(ctx, &job.CreateRequest{
			UserID: "owner", Hostname: "synthetic", Duration: 10 * time.Second, Scope: observation.ScopeTypeHost,
			Spec: job.Spec{Profiling: &profiling.Spec{Type: profiling.TypeCPU, Language: profiling.LanguageC,
				Mode: profiling.ModeOnCPU, WithRecording: true}},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitForJob(t, jobs, task.ID, job.StatusTerminal, job.OutcomeCompleted)
		var buf bytes.Buffer
		enc, err := oncpu.NewEncoder(&buf, 100)
		if err != nil {
			t.Fatal(err)
		}
		paths := make([][]types.ProfileFrame, c.stacks)
		for i := range paths {
			for j := range 8 {
				paths[i] = append(paths[i], types.ProfileFrame{Name: fmt.Sprintf("worker_%d_%03d", j, i>>(7-j))})
			}
		}
		for i := 0; i < c.cpus*1000; {
			b := pipeline.OnCPUBatch{FrequencyHz: 100}
			for range min(256, c.cpus*1000-i) {
				tick, cpu := i/c.cpus, i%c.cpus
				b.Hits = append(b.Hits, pipeline.OnCPUHit{KernelObservedNS: start + uint64(5+tick*10)*1_000_000,
					Count: 1, CPU: uint32(cpu), PID: 10, TID: uint32(100 + cpu), Comm: "worker",
					UserFrames: paths[(tick+cpu)%c.stacks]})
				i++
			}
			if err := enc.WriteBatch(&b); err != nil {
				t.Fatal(err)
			}
		}
		if err := enc.Finish(&perfetto.Metadata{TaskID: task.ID, HostID: "host", BootID: "boot", StartNS: start, EndNS: start + duration,
			Clocks: []perfetto.ClockSnapshot{
				{MonotonicNS: start, RealtimeBeforeNS: wall, RealtimeAfterNS: wall},
				{MonotonicNS: start + duration, RealtimeBeforeNS: wall + duration, RealtimeAfterNS: wall + duration},
			}}); err != nil {
			t.Fatal(err)
		}
		if err := sendRecording(ctx, task.ID, buf.Bytes(), true); err != nil {
			t.Fatal(err)
		}
		fmt.Printf("FIXTURE %s %s %d %d %d\n", c.name, task.ID, c.cpus, c.stacks, buf.Len())
	}
}
