package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ccfos/huatuo/internal/profiling/aggregation"
	"github.com/ccfos/huatuo/internal/profiling/window"
	"github.com/ccfos/huatuo/internal/timeutil"
	"github.com/ccfos/huatuo/internal/toolstream"
	"github.com/ccfos/huatuo/pkg/observation"
	"github.com/ccfos/huatuo/pkg/profiling"
	"github.com/ccfos/huatuo/pkg/profiling/store"
	"github.com/ccfos/huatuo/pkg/types"
	"github.com/google/uuid"
	querierv1 "github.com/grafana/pyroscope/api/gen/proto/go/querier/v1"
)

func TestLabelCost(t *testing.T) {
	name := os.Getenv("CASE")
	var cpus, paths, depth, secs, tag int
	if _, err := fmt.Sscanf(name, "%d-%d-%d-%d-%d", &cpus, &paths, &depth, &secs, &tag); err != nil {
		t.Fatal(err)
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	const address = "http://127.0.0.1:19200"
	const epoch = int64(1735732800000)
	const weight = int64(1000000000 / 99)
	id := uuid.NewString()
	index := "cost-" + id
	late := os.Getenv("LATE") == "yes"
	t.Log("COST start", name, os.Getenv("MAPPING"), late)
	es := func(method, path, body string) []byte {
		req, err := http.NewRequestWithContext(ctx, method, address+path, bytes.NewBufferString(body))
		check(err)
		req.Header.Set("Content-Type", "application/json")
		r, err := http.DefaultClient.Do(req)
		check(err)
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		check(err)
		if r.StatusCode >= 300 {
			t.Fatalf("ES %d %.500s", r.StatusCode, b)
		}
		return b
	}
	schema := `{"settings":{"number_of_shards":1,"number_of_replicas":0,"refresh_interval":"250ms"}}`
	if os.Getenv("MAPPING") == "opaque" {
		schema = `{"settings":{"number_of_shards":1,"number_of_replicas":0,"refresh_interval":"250ms"},"mappings":{"properties":{"profile_data":{"properties":{"profile":{"type":"object","enabled":false}}}}}}`
	}
	es("PUT", "/"+index, schema)
	db, e := store.NewFromConfig(ctx, store.Config{Addresses: []string{address}, Username: "integration", Password: "integration", Index: index})
	check(e)
	defer db.Close(ctx)
	stacks := make([][]types.ProfileFrame, paths)
	for p := range stacks {
		for j := 0; j < depth; j++ {
			k := 0
			if j >= depth/2 {
				k = p
			}
			stacks[p] = append(stacks[p], types.ProfileFrame{Name: fmt.Sprintf("compute_path_%03d_frame_%02d", k, j)})
		}
	}
	rss := func() int64 { var r syscall.Rusage; check(syscall.Getrusage(syscall.RUSAGE_SELF, &r)); return r.Maxrss }
	sock := "/tmp/" + id + ".sock"
	srv, e := toolstream.NewServer(sock)
	check(e)
	var mu sync.Mutex
	var wire, peak, docBytes, groups int
	var writeUS, decodeUS int64
	toolstream.Register(srv, profiling.StoreServiceName, func(ctx context.Context, r *toolstream.Request[json.RawMessage]) error {
		mu.Lock()
		defer mu.Unlock()
		if r.PriorErr != nil {
			return r.PriorErr
		}
		if r.Err != nil {
			return r.Err
		}
		if r.Data != nil {
			start := time.Now()
			var w types.AggregationWindow
			wire += len(*r.Data)
			peak = max(peak, len(*r.Data))
			dec := json.NewDecoder(bytes.NewReader(*r.Data))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&w); err != nil {
				return err
			}
			if err := window.Validate(&w); err != nil {
				return err
			}
			p, err := window.BuildProfile(ctx, &w)
			if err != nil {
				return err
			}
			decodeUS += time.Since(start).Microseconds()
			groups += len(p.Sample)
			doc := &store.Document{Document: types.Document{Metadata: observation.Metadata{Region: "test", Hostname: "worker"}, TracerName: "profiler", TracerID: id, TracerRunType: types.TracerRunTypeProfiling, StartedTimestamp: &timeutil.Timestamp{Time: time.Unix(0, p.TimeNanos)}}, ProfileData: &store.ProfileData{ProfileType: profiling.ProfileTypeCpuSample, Profile: p, Metrics: &store.Metrics{}}}
			data := doc.ProfileData
			for _, sample := range p.Sample {
				for _, label := range sample.Label {
					if p.StringTable[label.Key] == "__ts_ms" {
						if data.FirstMS == 0 || label.Num < data.FirstMS {
							data.FirstMS = label.Num
						}
						data.LastMS = max(data.LastMS, label.Num)
					}
				}
			}
			b, err := json.Marshal(doc)
			if err != nil {
				return err
			}
			docBytes += len(b)
			t.Logf("PREWRITE %s wire=%d doc=%d", name, len(*r.Data), len(b))
			start = time.Now()
			if err = db.SaveSync(ctx, doc); err != nil {
				t.Logf("save error %.400s", err.Error())
				return err
			}
			writeUS += time.Since(start).Microseconds()
		}
		if r.End && r.Commit {
			return db.Commit(ctx, id)
		}
		return nil
	})
	check(srv.Start())
	defer srv.Close()
	c, e := toolstream.NewClient(&toolstream.ClientOptions{SockPath: sock, ServiceName: profiling.StoreServiceName, ToolName: "profiler", TaskID: id, Version: "3", SendTimeout: 30 * time.Second})
	check(e)
	defer c.Close()
	var aggUS, alloc int64
	aggregate := func(i int) types.AggregationWindow {
		start := time.Now()
		a := aggregation.New()
		for j := i * 99 * secs; j < (i+1)*99*secs; j++ {

			for cpu := 0; cpu < cpus; cpu++ {
				hit := j
				if late && cpu == 0 && (j == 494 || j == 495) {
					hit = 989 - j
				}
				ms := epoch + int64(2*hit+1)*1000/198
				labels := []types.ProfileLabel{types.ProfileStringLabel(types.ProfileLabelComm, "worker"), types.ProfileCPULabel(uint32(cpu)), types.ProfilePIDLabel(100)}
				if tag == 1 {
					labels = append(labels, types.ProfileLabel{Name: "__ts_ms", Kind: types.ProfileLabelNumber, NumberValue: ms})
				}
				labels, err := types.NormalizeLabels(labels)
				if err != nil {
					t.Fatal(err)
				}
				if err = a.Add(&aggregation.Sample{UserFrames: stacks[(cpu+hit)%paths], Value: weight, Labels: labels}); err != nil {
					t.Fatal(err)
				}
			}
		}
		out := a.Drain()
		out.TimeNanos = epoch*1e6 + int64(i*secs)*1e9
		out.DurationNanos = int64(secs) * 1e9
		aggUS += time.Since(start).Microseconds()
		return types.AggregationWindow{ProfileType: profiling.ProfileTypeCpuSample, Aggregated: out}
	}
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	before := m.TotalAlloc
	for i := 0; i < 10/secs; i++ {
		_ = aggregate(i)
	}
	runtime.ReadMemStats(&m)
	alloc = int64(m.TotalAlloc - before)
	t.Logf("COST agg %s us=%d alloc=%d rss_kib=%d", name, aggUS, alloc, rss())
	runtime.GC()
	for i := 0; i < 10/secs; i++ {
		w := aggregate(i)
		check(c.Send(ctx, &w, toolstream.SendOptions{}))
	}
	check(c.Send(ctx, nil, toolstream.SendOptions{End: true, Commit: true}))
	mu.Lock()
	t.Logf("COST delivered %s groups=%d wire=%d peak=%d json=%d decode_us=%d save_us=%d rss_kib=%d", name, groups, wire, peak, docBytes, decodeUS, writeUS, rss())
	mu.Unlock()
	wantGroups := cpus * min(paths, 99*secs) * (10 / secs)
	if tag == 1 {
		wantGroups = 990 * cpus
	}
	if groups != wantGroups {
		t.Fatal(groups, wantGroups)
	}
	ok, e := db.IsCommitted(ctx, id)
	check(e)
	if !ok {
		t.Fatal("unpublished")
	}
	es("POST", "/"+index+"/_refresh", "")
	es("POST", "/"+index+"/_flush?force=true", "")
	es("POST", "/"+index+"/_forcemerge?max_num_segments=1&flush=true", "")
	es("POST", "/"+index+"/_refresh", "")
	var rows []map[string]string
	check(json.Unmarshal(es("GET", "/_cat/segments/"+index+"?format=json&bytes=b&h=size,docs.count", ""), &rows))
	t.Logf("COST segments %s %v", name, rows)
	if len(rows) != 1 || rows[0]["docs.count"] != fmt.Sprint(1+10/secs) {
		t.Fatal(rows)
	}
	svc, e := NewProfileQueryService(db)
	check(e)
	svc.measureTagged = tag == 1
	for _, bounds := range [][2]int64{{5000, 5040}, {5006, 5046}, {4980, 5020}, {5000, 5005}, {10000, 10040}, {0, 10000}} {
		from, to := epoch+bounds[0], epoch+bounds[1]
		type key struct {
			cpu int
			ms  int64
		}
		expected := map[key]bool{}
		for j := 0; j < 990; j++ {
			ns := int64(2*j+1) * 1e9 / 198
			if ns >= bounds[0]*1e6 && ns < bounds[1]*1e6 {
				for cpu := 0; cpu < cpus; cpu++ {
					expected[key{cpu, epoch + ns/1e6}] = true
				}
			}
		}
		for _, pre := range []bool{false, true} {
			svc.prefilter = pre
			rounds := 1
			if pre || bounds[0] == 5000 && bounds[1] == 5040 {
				rounds = 4
			}
			var times, calc []int64
			for i := 0; i < rounds; i++ {
				seen := map[key]bool{}
				svc.checkSample = nil
				if i == 0 {
					svc.checkSample = func(cpu string, ms int64) {
						n, err := strconv.Atoi(cpu)
						check(err)
						k := key{n, ms}
						if !expected[k] || seen[k] {
							t.Fatalf("unexpected or duplicate %v", k)
						}
						seen[k] = true
					}
				}
				svc.cpuTime, svc.docsRead = 0, 0
				start := time.Now()
				g, err := svc.SelectMergeStacktraces(ctx, &querierv1.SelectMergeStacktracesRequest{ProfileTypeID: profiling.ProfileTypeCpuSample, LabelSelector: fmt.Sprintf(`{scope="host",id="%s"}`, id), Start: from, End: to})
				check(err)
				elapsed := time.Since(start).Microseconds()
				if g.Flamegraph.Total != int64(len(expected))*weight || i == 0 && len(seen) != len(expected) {
					t.Fatal(bounds, pre, len(seen), len(expected), g.Flamegraph.Total)
				}
				docs := 10
				if pre {
					docs = 0
					for w := int64(0); w < 10; w++ {
						first, last := 1000*w+5, 1000*w+994
						if late && w == 4 {
							last = 5005
						}
						if late && w == 5 {
							first = 4994
						}
						if first < bounds[1] && last >= bounds[0] {
							docs++
						}
					}
				}
				if svc.docsRead != docs {
					t.Fatal(bounds, pre, svc.docsRead, docs)
				}
				if i > 0 || rounds == 1 {
					times = append(times, elapsed)
					calc = append(calc, svc.cpuTime.Microseconds())
				}
			}
			slices.Sort(times)
			slices.Sort(calc)
			t.Logf("COST query %s range=%v pre=%t docs=%d hits=%d n=%d us=%d filter_merge_us=%d rss_kib=%d", name, bounds, pre, svc.docsRead, len(expected), len(times), times[len(times)/2], calc[len(calc)/2], rss())
		}
	}
	_, err := svc.SelectMergeStacktraces(ctx, &querierv1.SelectMergeStacktracesRequest{ProfileTypeID: profiling.ProfileTypeCpuSample, LabelSelector: fmt.Sprintf(`{scope="host",id="%s"}`, uuid.NewString()), Start: epoch, End: epoch + 40})
	if !errors.Is(err, ErrProfilesAbsent) {
		t.Fatalf("unknown task returned %v", err)
	}
}
