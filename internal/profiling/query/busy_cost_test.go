package query

import (
	"encoding/json"
	"github.com/ccfos/huatuo/pkg/profiling"
	"github.com/ccfos/huatuo/pkg/profiling/store"
	querierv1 "github.com/grafana/pyroscope/api/gen/proto/go/querier/v1"
	typesv1 "github.com/grafana/pyroscope/api/gen/proto/go/types/v1"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"
)

func TestBusyCPUCost(t *testing.T) {
	var q struct {
		Index, Task, Mode, PID, Path string
		Start, End                   int64
	}
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	check(json.Unmarshal([]byte(os.Getenv("PROBE")), &q))
	ctx := t.Context()
	db, e := store.NewFromConfig(ctx, &store.Config{Addresses: []string{"http://127.0.0.1:19200"}, Username: "integration", Password: "integration", Index: q.Index})
	check(e)
	defer db.Close(ctx)
	if q.Mode == "save" {
		f, e := os.Open(q.Path)
		check(e)
		defer f.Close()
		d := json.NewDecoder(f)
		for d.More() {
			var doc store.Document
			check(d.Decode(&doc))
			check(db.SaveSync(ctx, &doc))
		}
		check(db.Commit(ctx, q.Task))
		return
	}
	svc, e := NewProfileQueryService(db)
	check(e)
	sel := `scope="host",task_id="` + q.Task + `"`
	if q.PID != "" {
		sel += `,pid="` + q.PID + `"`
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	var total int64
	if q.Mode == "labels" {
		resp, err := svc.LabelValues(ctx, &typesv1.LabelValuesRequest{Name: "cpu", Matchers: []string{`{__profile_type__="` + profiling.ProfileTypeCpuSample + `",` + sel + `}`}, Start: q.Start, End: q.End})
		e = err
		if e == nil {
			total = int64(len(resp.Names))
		}
	} else {
		resp, err := svc.SelectMergeStacktraces(ctx, &querierv1.SelectMergeStacktracesRequest{ProfileTypeID: profiling.ProfileTypeCpuSample, LabelSelector: "{" + sel + "}", Start: q.Start, End: q.End})
		e = err
		if e == nil {
			total = resp.GetFlamegraph().GetTotal()
		}
	}
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	var r syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &r))
	msg := ""
	if e != nil {
		msg = e.Error()
	}
	b, e := json.Marshal(map[string]any{"total": total, "error": msg, "ms": elapsed.Milliseconds(), "alloc_MiB": (after.TotalAlloc - before.TotalAlloc) >> 20, "rss_MiB": r.Maxrss >> 10})
	check(e)
	check(os.WriteFile(q.Path, b, 0600))
}
