package recording_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/ccfos/huatuo/internal/profiling/aggregation"
	"github.com/ccfos/huatuo/internal/profiling/oncpu"
	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	"github.com/ccfos/huatuo/internal/profiling/query"
	"github.com/ccfos/huatuo/internal/profiling/window"
	"github.com/ccfos/huatuo/internal/timeutil"
	"github.com/ccfos/huatuo/pkg/observation"
	"github.com/ccfos/huatuo/pkg/profiling"
	"github.com/ccfos/huatuo/pkg/profiling/store"
	"github.com/ccfos/huatuo/pkg/types"
	"github.com/google/uuid"
	querierv1 "github.com/grafana/pyroscope/api/gen/proto/go/querier/v1"
)

func TestPairedOnCPU(t *testing.T) {
	for _, c := range []struct{ cpus, paths, depth int }{{4, 1, 8}, {64, 1, 8}, {64, 128, 8}, {64, 128, 32}, {256, 128, 32}} {
		t.Run(fmt.Sprintf("c%d-p%d-d%d", c.cpus, c.paths, c.depth), func(t *testing.T) {
			ctx := t.Context()
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			const address = "http://127.0.0.1:19200"
			const epoch = 1735732800000
			const weight = 1000000000 / 99
			maxNodes := int64(5000)
			id := uuid.NewString()
			cfg := store.Config{Addresses: []string{address}, Username: "integration", Password: "integration", Index: "paired-" + id}
			node := observation.Metadata{Region: "test", Hostname: "worker"}
			metadata := oncpu.Metadata{TaskID: id, HostID: "worker", BootID: "boot", EndNS: 10e9}
			for i := uint64(0); i <= 10; i++ {
				ns := i * 1e9
				metadata.Clocks = append(metadata.Clocks, oncpu.ClockSnapshot{MonotonicNS: ns, RealtimeBeforeNS: epoch*1e6 + ns, RealtimeAfterNS: epoch*1e6 + ns})
			}
			paths := make([][]types.ProfileFrame, c.paths)
			for p := range paths {
				for f := 0; f < c.depth; f++ {
					k := 0
					if f >= c.depth/2 {
						k = p
					}
					paths[p] = append(paths[p], types.ProfileFrame{Name: fmt.Sprintf("compute_path_%03d_frame_%02d", k, f)})
				}
			}
			var hits []oncpu.Hit
			var buf bytes.Buffer
			enc, err := perfetto.NewOnCPUEncoder(&buf, 99)
			check(err)
			for tick := 0; tick < 100; tick++ {
				first := len(hits)
				for cpu := 0; cpu < c.cpus; cpu++ {
					for j := (tick*99 + 5) / 10; j < ((tick+1)*99+5)/10; j++ {
						hits = append(hits, oncpu.Hit{KernelObservedNS: uint64(2*j+1) * 1000000000 / 198, CPU: uint32(cpu), PID: 100, TID: uint32(101 + cpu), Comm: "worker", Count: 1, UserFrames: paths[(cpu+j)%c.paths]})
					}
				}
				for batch := range slices.Chunk(hits[first:], 256) {
					check(enc.WriteBatch(batch, 0))
				}
			}
			check(enc.Finish(&metadata))
			if len(hits) != 990*c.cpus {
				t.Fatal(len(hits))
			}
			t.Logf("PAIR input hits=%d trace_bytes=%d", len(hits), buf.Len())
			create := func(index string, rec bool) {
				schema := map[string]any{}
				if rec {
					m, e := os.ReadFile("docs/configuration/fine-grained-recordings.json")
					check(e)
					check(json.Unmarshal(m, &schema))
				}
				schema["settings"] = map[string]any{"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "250ms"}
				body, e := json.Marshal(schema)
				check(e)
				es(t, "PUT", address+"/"+index, string(body))
			}
			measure := func(index, mode string, docs int) {
				base := address + "/" + index
				es(t, "POST", base+"/_refresh", "")
				es(t, "POST", base+"/_flush?force=true", "")
				var count struct{ Count int }
				check(json.Unmarshal(es(t, "GET", base+"/_count", ""), &count))
				if count.Count != docs {
					t.Fatalf("docs %d want %d", count.Count, docs)
				}
				size := func() int64 {
					var data struct {
						All struct {
							Primaries struct {
								Store struct {
									Bytes int64 `json:"size_in_bytes"`
								} `json:"store"`
							} `json:"primaries"`
						} `json:"_all"`
					}
					check(json.Unmarshal(es(t, "GET", base+"/_stats/store", ""), &data))
					return data.All.Primaries.Store.Bytes
				}
				before := size()
				es(t, "POST", base+"/_forcemerge?max_num_segments=1&flush=true", "")
				time.Sleep(1500 * time.Millisecond)
				var segments struct {
					All struct {
						Primaries struct {
							Segments struct{ Count int } `json:"segments"`
						} `json:"primaries"`
					} `json:"_all"`
				}
				check(json.Unmarshal(es(t, "GET", base+"/_stats/segments", ""), &segments))
				var rows []map[string]any
				check(json.Unmarshal(es(t, "GET", address+"/_cat/segments/"+index+"?format=json&bytes=b", ""), &rows))
				t.Logf("PAIR storage mode=%s docs=%d before=%d merged=%d segments=%d rows=%v", mode, docs, before, size(), segments.All.Primaries.Segments.Count, rows)
			}
			for _, seconds := range []int{10, 1} {
				cfg.Index = fmt.Sprintf("summary-%d-%s", seconds, id)
				create(cfg.Index, false)
				db, e := store.NewFromConfig(ctx, cfg)
				check(e)
				var total, aggUS, pprofUS int64
				n := c.cpus * 99 * seconds
				for i := 0; i < 10/seconds; i++ {
					chunk := hits[i*n : (i+1)*n]
					start := time.Now()
					agg := aggregation.New()
					for j := range chunk {
						if err := chunk[j].AddTo(agg, weight); err != nil {
							t.Fatal(err)
						}
					}
					a := agg.Drain()
					a.TimeNanos = epoch*1e6 + int64(i*seconds)*1e9
					a.DurationNanos = int64(seconds) * 1e9
					aggUS += time.Since(start).Microseconds()
					start = time.Now()
					p, e := window.BuildProfile(ctx, profiling.ProfileTypeCpuSample, &a)
					check(e)
					pprofUS += time.Since(start).Microseconds()
					for _, sample := range p.Sample {
						total += sample.Value[0]
					}
					doc := &store.Document{Document: types.Document{Metadata: node, TracerName: "profiler", TracerID: id, TracerRunType: types.TracerRunTypeProfiling, StartedTimestamp: &timeutil.Timestamp{Time: time.Unix(0, a.TimeNanos)}}, ProfileData: &store.ProfileData{ProfileType: profiling.ProfileTypeCpuSample, Profile: p, Metrics: &store.Metrics{}}}
					check(db.SaveSync(ctx, doc))
				}
				check(db.Commit(ctx, id))
				ok, e := db.IsCommitted(ctx, id)
				check(e)
				if !ok || total != int64(len(hits))*weight {
					t.Fatal(total, ok)
				}
				t.Logf("PAIR summary seconds=%d agg_us=%d pprof_us=%d weight=%d", seconds, aggUS, pprofUS, total)
				measure(cfg.Index, fmt.Sprintf("summary%d", seconds), 10/seconds+1)
				svc, e := query.NewProfileQueryService(db)
				check(e)
				for _, filter := range []string{"", `,cpu="1"`} {
					want := total
					if filter != "" {
						want /= int64(c.cpus)
					}
					var elapsed []int64
					for i := 0; i < 6; i++ {
						start := time.Now()
						graph, err := svc.SelectMergeStacktraces(ctx, &querierv1.SelectMergeStacktracesRequest{
							MaxNodes: &maxNodes, ProfileTypeID: profiling.ProfileTypeCpuSample, LabelSelector: fmt.Sprintf(`{scope="host",id="%s"%s}`, id, filter), Start: start.Add(-time.Hour).UnixMilli(), End: start.Add(time.Hour).UnixMilli(),
						})
						check(err)
						if graph.Flamegraph.Total != want {
							t.Fatalf("summary readback %q got %d want %d", filter, graph.Flamegraph.Total, want)
						}
						if i > 0 {
							elapsed = append(elapsed, time.Since(start).Microseconds())
						}
					}
					slices.Sort(elapsed)
					t.Logf("PAIR summary_read seconds=%d filtered=%t read_graph_us=%d", seconds, filter != "", elapsed[2])
				}
				check(db.Close(ctx))
			}
			index := "recording-" + id
			create(index, true)
			recDB, e := store.NewRecordingStore(ctx, cfg, index)
			check(e)
			writer, e := recDB.NewOnCPUWriter(id, &node)
			check(e)
			for chunk := range slices.Chunk(buf.Bytes(), 65536) {
				check(writer.Append(ctx, chunk))
			}
			check(writer.Commit(ctx, profiling.RecordingCommit{TotalBytes: int64(buf.Len()), SHA256: fmt.Sprintf("%x", sha256.Sum256(buf.Bytes())), TimeRange: &profiling.RecordingTimeRange{StartUnixNS: epoch * 1e6, EndUnixNS: epoch*1e6 + 10e9}}))
			measure(index, "recording", 1+(buf.Len()+1048575)/1048576)
			start := time.Now()
			data, e := recDB.ReadOnCPU(ctx, id, profiling.MaxRecordingBytes)
			check(e)
			read := time.Since(start)
			if !bytes.Equal(buf.Bytes(), data) {
				t.Fatal("recording differs")
			}
			start = time.Now()
			rec, e := perfetto.DecodeOnCPU(ctx, data, profiling.MaxRecordingHits)
			check(e)
			t.Logf("PAIR load read_us=%d decode_us=%d", read.Microseconds(), time.Since(start).Microseconds())
			defer recDB.Close(ctx)
			for _, q := range []struct {
				mode          string
				offset, width int64
				labels        map[string]string
			}{{"full", 0, 10000, nil}, {"comm", 0, 10000, map[string]string{"comm": "worker"}}, {"cpu", 0, 10000, map[string]string{"cpu": "1"}}, {"short", 5000, 20, nil}, {"shortCPU", 5000, 20, map[string]string{"cpu": "1"}}} {
				sel := query.OnCPUSelection{TimeBasis: "unix_ms", Start: epoch + q.offset, End: epoch + q.offset + q.width, Labels: q.labels, MaxNodes: maxNodes}
				var want int64
				for _, h := range hits {
					ms := int64(h.KernelObservedNS / 1e6)
					if ms >= q.offset && ms < q.offset+q.width && (q.labels["cpu"] == "" || h.CPU == 1) {
						want += weight
					}
				}
				var series, graphs []int64
				for i := 0; i < 6; i++ {
					start = time.Now()
					points, e := query.SelectOnCPUSeries(ctx, rec, sel, 0.01)
					check(e)
					a := time.Since(start).Microseconds()
					start = time.Now()
					g, e := query.SelectOnCPU(ctx, rec, sel)
					check(e)
					b := time.Since(start).Microseconds()
					var got int64
					for _, s := range points.Series {
						for _, p := range s.Points {
							got += int64(p.Value)
						}
					}
					if got != want || g.Flamegraph.Total != want || want == 0 {
						t.Fatal(q.mode, got, g.Flamegraph.Total, want)
					}
					if i > 0 {
						series = append(series, a)
						graphs = append(graphs, b)
					}
				}
				slices.Sort(series)
				slices.Sort(graphs)
				t.Logf("PAIR query mode=%s hits=%d trend_us=%d graph_us=%d", q.mode, want/weight, series[2], graphs[2])
				if q.mode == "full" || q.mode == "cpu" || q.mode == "short" {
					var elapsed []int64
					for i := 0; i < 6; i++ {
						begin := time.Now()
						payload, err := recDB.ReadOnCPU(ctx, id, profiling.MaxRecordingBytes)
						check(err)
						decoded, err := perfetto.DecodeOnCPU(ctx, payload, profiling.MaxRecordingHits)
						check(err)
						graph, err := query.SelectOnCPU(ctx, decoded, sel)
						check(err)
						if graph.Flamegraph.Total != want {
							t.Fatal(q.mode)
						}
						if i > 0 {
							elapsed = append(elapsed, time.Since(begin).Microseconds())
						}
					}
					slices.Sort(elapsed)
					t.Logf("PAIR recording_read mode=%s read_graph_us=%d", q.mode, elapsed[2])
				}
			}
		})
	}
}
