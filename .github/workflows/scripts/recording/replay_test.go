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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	"github.com/ccfos/huatuo/internal/profiling/perfetto/oncpu"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/pkg/profiling/store"
	"github.com/ccfos/huatuo/pkg/types"
	"github.com/google/uuid"
)

// Replay the same sanitized capture as the codec job in 44651310.
func phases(t *testing.T, id string) []byte {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	var fixture struct {
		Hits []struct {
			NS    uint64
			CPU   uint32
			Stack int
		}
		Stacks [][]int
		Frames []struct {
			Kind int
			Name string
		}
	}
	var hits []pipeline.OnCPUHit
	raw, err := os.ReadFile(".github/workflows/scripts/recording/phases.json")
	check(err)
	check(json.Unmarshal(raw, &fixture))
	for _, h := range fixture.Hits {
		hit := pipeline.OnCPUHit{KernelObservedNS: h.NS, CPU: h.CPU, PID: 42, TID: 43, Comm: "worker", Count: 1}
		for _, id := range fixture.Stacks[h.Stack-1] {
			frame := fixture.Frames[id-1]
			f := types.ProfileFrame{Name: frame.Name}
			if frame.Kind == 1 {
				hit.UserFrames = append(hit.UserFrames, f)
			} else {
				hit.KernelFrames = append(hit.KernelFrames, f)
			}
		}
		hits = append(hits, hit)
	}
	var out bytes.Buffer
	e, err := oncpu.NewEncoder(&out, 99)
	check(err)
	for i := 0; i < len(hits); i += 64 {
		check(e.WriteBatch(&pipeline.OnCPUBatch{FrequencyHz: 99, Hits: hits[i:min(i+64, len(hits))]}))
	}
	check(e.WriteBatch(&pipeline.OnCPUBatch{DroppedSamples: map[string]uint64{types.DropReasonCollection: 7}}))
	m := perfetto.Metadata{TaskID: id, HostID: "host", BootID: "boot", StartNS: 900_000_000, EndNS: 5_900_000_000}
	for t := m.StartNS; t <= m.EndNS; t += 1_000_000_000 {
		wall := uint64(1_735_732_800_000_000_000) + t
		m.Clocks = append(m.Clocks, perfetto.ClockSnapshot{MonotonicNS: t, RealtimeBeforeNS: wall - 100, RealtimeAfterNS: wall + 100})
	}
	check(e.Finish(&m))
	return out.Bytes()
}
func TestPhasesReplay(t *testing.T) {
	ctx := t.Context()
	agent, address := os.Getenv("HUATUO_TEST_AGENT"), os.Getenv("HUATUO_TEST_ES")
	if original := phases(t, "ci"); fmt.Sprintf("%x", sha256.Sum256(original)) != "0872f3c6b49944eb39d106db8df03a46434eed5cce79e6772a03f5da3e288670" {
		t.Fatal("codec fixture mismatch")
	}
	id := uuid.NewString()
	data := phases(t, id)
	cfg := store.Config{Addresses: []string{address}, Username: "integration", Password: "integration", Index: "events-" + id}
	index := "recordings-" + id
	schema, err := os.ReadFile("docs/configuration/fine-grained-recordings.json")
	if err != nil {
		t.Fatal(err)
	}
	es(t, http.MethodPut, address+"/"+index, string(schema))
	defer es(t, http.MethodDelete, address+"/"+index, "")
	es(t, http.MethodPut, address+"/"+index+"/_settings", `{"index.refresh_interval":"-1"}`)
	if !t.Run("publish", func(t *testing.T) {
		startAgent(t, agent, &cfg, index)
		if err := sendRecording(ctx, id, data, true); err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}
	reader, err := store.NewRecordingStore(ctx, cfg, index)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close(ctx)
	result, err := reader.ReadOnCPU(ctx, id)
	if err != nil || !bytes.Equal(result, data) {
		t.Fatalf("phases bytes: %v", err)
	}
	r, err := perfetto.DecodeOnCPU(result)
	if err != nil {
		t.Fatal(err)
	}
	if r.TaskID != id || r.DroppedSamples != 7 || len(r.Clocks) != 6 || len(r.Hits) != 207 {
		t.Fatal("phases metadata")
	}
	t.Logf("replay phases archive SHA-256 matched, UUID bytes=%d, lost=%d, clocks=%d", len(result), r.DroppedSamples, len(r.Clocks))
	for _, s := range [][4]uint64{{0, 2100, 207, 1}, {120, 140, 2, 1}, {140, 160, 2, 0}, {131, 132, 1, 1}, {132, 133, 0, 0}} {
		var n, irq uint64
		var weight int64
		for i := range r.Hits {
			h := &r.Hits[i]
			rel := h.KernelObservedNS - 1_000_000_000
			if rel >= s[0]*1e6 && rel < s[1]*1e6 {
				n++
				weight += h.WeightNS
				for _, frame := range h.KernelFrames {
					if strings.HasPrefix(frame.Name, "asm_sysvec_apic_timer_interrupt/") {
						if rel != 131322776 || h.CPU != 2 {
							t.Fatal("wrong IRQ attribution")
						}
						irq++
					}
				}
			}
		}
		t.Logf("replay phases [%d,%d) ms hits=%d weight_ns=%d irq=%d", s[0], s[1], n, weight, irq)
		if n != s[2] || irq != s[3] || weight != int64(s[2])*10101010 {
			t.Fatal("selection mismatch")
		}
	}
}
