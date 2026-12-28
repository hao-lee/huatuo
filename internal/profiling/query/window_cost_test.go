package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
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

func TestWindowCost(t *testing.T) {
	name := os.Getenv("CASE")
	const cpus, paths, depth = 256, 128, 32
	once := strings.HasSuffix(name, "-once")
	width, err := strconv.Atoi(strings.TrimSuffix(name, "-once"))
	if err != nil || width <= 0 {
		t.Fatal(name)
	}
	count := 10000 / width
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
	t.Log("COST start", name)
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
	var written int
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
			b, err := json.Marshal(doc)
			if err != nil {
				return err
			}
			docBytes += len(b)

			start = time.Now()
			if once {
				err = db.SaveForExperiment(ctx, doc)
			} else {
				err = db.SaveSync(ctx, doc)
			}
			if err != nil {
				t.Logf("save error %.400s", err.Error())
				return err
			}
			writeUS += time.Since(start).Microseconds()
			written++
			if written%100 == 0 {
				t.Logf("progress windows=%d write_us=%d", written, writeUS)
			}
		}
		if r.End && r.Commit {
			if once {
				req, err := http.NewRequestWithContext(ctx, "POST", address+"/"+index+"/_refresh", nil)
				if err != nil {
					return err
				}
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return err
				}
				defer resp.Body.Close()
				if resp.StatusCode != 200 {
					return fmt.Errorf("refresh %d", resp.StatusCode)
				}
			}
			return db.Commit(ctx, id)
		}
		return nil
	})
	check(srv.Start())
	defer srv.Close()
	c, e := toolstream.NewClient(&toolstream.ClientOptions{SockPath: sock, ServiceName: profiling.StoreServiceName, ToolName: "profiler", TaskID: id, Version: "3", SendTimeout: 30 * time.Second})
	check(e)
	defer c.Close()
	// Different CPU phases ensure nonempty buckets, including the 10ms grid.
	type hit struct{ cpu, j int }
	bins := make([][]hit, count)
	for j := 0; j < 990; j++ {
		for cpu := 0; cpu < cpus; cpu++ {
			ns := (int64(j)*cpus + int64(cpu)) * 1000000000 / (99 * cpus)
			k := int(ns/1000000) / width
			bins[k] = append(bins[k], hit{cpu, j})
		}
	}
	var aggUS, alloc int64
	aggregate := func(i int) types.AggregationWindow {
		start := time.Now()
		a := aggregation.New()
		for _, h := range bins[i] {
			cpu, j := h.cpu, h.j
			labels := []types.ProfileLabel{types.ProfileStringLabel(types.ProfileLabelComm, "worker"), types.ProfileCPULabel(uint32(cpu)), types.ProfilePIDLabel(100)}
			labels, err := types.NormalizeLabels(labels)
			if err != nil {
				t.Fatal(err)
			}
			if err = a.Add(&aggregation.Sample{UserFrames: stacks[(cpu+j)%paths], Value: weight, Labels: labels}); err != nil {
				t.Fatal(err)
			}
		}
		out := a.Drain()
		out.TimeNanos = epoch*1e6 + int64(i*width)*1e6
		out.DurationNanos = int64(width) * 1e6
		aggUS += time.Since(start).Microseconds()
		return types.AggregationWindow{ProfileType: profiling.ProfileTypeCpuSample, Aggregated: out}
	}
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	before := m.TotalAlloc
	for i := 0; i < count; i++ {
		_ = aggregate(i)
	}
	runtime.ReadMemStats(&m)
	alloc = int64(m.TotalAlloc - before)
	t.Logf("COST agg %s us=%d alloc=%d rss_kib=%d", name, aggUS, alloc, rss())
	runtime.GC()
	startSend := time.Now()
	for i := 0; i < count; i++ {
		w := aggregate(i)
		check(c.Send(ctx, &w, toolstream.SendOptions{}))
	}
	check(c.Send(ctx, nil, toolstream.SendOptions{End: true, Commit: true}))
	t.Logf("COST elapsed %s us=%d", name, time.Since(startSend).Microseconds())
	mu.Lock()
	t.Logf("COST delivered %s groups=%d wire=%d peak=%d json=%d decode_us=%d save_us=%d rss_kib=%d", name, groups, wire, peak, docBytes, decodeUS, writeUS, rss())
	mu.Unlock()
	wantGroups := 990 * cpus
	if written != count {
		t.Fatal(written, count)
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
	var total struct{ Count int }
	check(json.Unmarshal(es("GET", "/"+index+"/_count", ""), &total))
	if total.Count != 1+count {
		t.Fatal("searchable documents", total.Count, count+1)
	}
	var rows []map[string]string
	for attempt := 0; attempt < 30; attempt++ {
		es("POST", "/"+index+"/_refresh", "")
		check(json.Unmarshal(es("GET", "/_cat/segments/"+index+"?format=json&bytes=b&h=size,docs.count,searchable,committed", ""), &rows))
		if len(rows) == 1 && rows[0]["docs.count"] == fmt.Sprint(count+1) {
			break
		}
		time.Sleep(time.Second)
	}
	t.Logf("COST segments %s %v", name, rows)
	if len(rows) != 1 || rows[0]["docs.count"] != fmt.Sprint(1+count) {
		t.Errorf("unexpected segments %v", rows)
	}
	svc, e := NewProfileQueryService(db)
	check(e)
	// Request all intersecting windows, without pretending clipped edges are exact.
	for _, q := range [][2]int{{5000, 5040}, {5005, 5045}, {4980, 5020}, {5000, 6000}} {
		lo, hi := q[0]/width*width, (q[1]+width-1)/width*width
		from, to := epoch+int64(lo), epoch+int64(hi)
		// Independent rational time check, including path identity of each CPU.
		type key struct {
			ms, cpu int
			leaf    string
		}
		expected := map[key]int{}
		exact := 0
		for cpu := 0; cpu < cpus; cpu++ {
			for j := 0; j < 990; j++ {
				ms := ((j*cpus + cpu) * 1000) / (cpus * 99)
				if q[0] <= ms && ms < q[1] {
					exact++
				}
				if lo <= ms && ms < hi {
					expected[key{ms / width * width, cpu, stacks[(cpu+j)%paths][depth-1].Name}]++
				}
			}
		}
		want := len(expected)
		docs := 0
		f := &store.Filter{Limit: count + 1, ID: id, ProfileType: profiling.ProfileTypeCpuSample, Window: &observation.TimeRange{Start: time.UnixMilli(from), End: time.UnixMilli(to)}}
		check(db.Search(ctx, f, func(batch []*store.Document) error {
			for _, d := range batch {
				docs++
				p := d.ProfileData.Profile
				for _, s := range p.Sample {
					cpu := -1
					for _, l := range s.Label {
						if p.StringTable[l.Key] == "cpu" {
							cpu, _ = strconv.Atoi(p.StringTable[l.Str])
						}
					}
					loc := p.Location[s.LocationId[0]-1]
					leaf := p.StringTable[p.Function[loc.Line[0].FunctionId-1].Name]
					k := key{int(p.TimeNanos/1e6 - epoch), cpu, leaf}
					if expected[k] != 1 || s.Value[0] != weight {
						return fmt.Errorf("unexpected sample %v", k)
					}
					delete(expected, k)
				}
			}
			return nil
		}))
		if len(expected) != 0 || docs != (hi-lo)/width {
			t.Fatal(len(expected), docs)
		}
		var times []int64
		for i := 0; i < 6; i++ {
			start := time.Now()
			g, err := svc.SelectMergeStacktraces(ctx, &querierv1.SelectMergeStacktracesRequest{ProfileTypeID: profiling.ProfileTypeCpuSample, LabelSelector: fmt.Sprintf(`{scope="host",id="%s"}`, id), Start: from, End: to})
			check(err)
			elapsed := time.Since(start).Microseconds()
			if g.Flamegraph.Total != int64(want)*weight {
				t.Fatal(q, g.Flamegraph.Total, want)
			}
			if i > 0 {
				times = append(times, elapsed)
			}
		}
		slices.Sort(times)
		t.Logf("COST query %s request=%v effective=[%d %d] docs=%d exact=%d hits=%d us=%d", name, q, lo, hi, docs, exact, want, times[2])
	}
}
