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

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	"github.com/ccfos/huatuo/internal/profiling/perfetto/oncpu"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/pkg/types"
	"os"
	"slices"
	"strings"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	for _, name := range []string{"phases", "syscalls", "missing"} {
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
		if name == "missing" {
			hits = []pipeline.OnCPUHit{{KernelObservedNS: 1_000_000_000, CPU: 0, PID: 42, TID: 43, Comm: "worker", Count: 1}}
		} else {
			raw, err := os.ReadFile(name + ".json")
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
		}
		var out bytes.Buffer
		e, err := oncpu.NewEncoder(&out, 99)
		check(err)
		for i := 0; i < len(hits); i += 64 {
			check(e.WriteBatch(&pipeline.OnCPUBatch{FrequencyHz: 99, Hits: hits[i:min(i+64, len(hits))]}))
		}
		check(e.WriteBatch(&pipeline.OnCPUBatch{DroppedSamples: map[string]uint64{types.DropReasonCollection: 7}}))
		m := perfetto.Metadata{TaskID: "ci", HostID: "host", BootID: "boot", StartNS: 900_000_000, EndNS: 5_900_000_000}
		for t := m.StartNS; t <= m.EndNS; t += 1_000_000_000 {
			wall := uint64(1_735_732_800_000_000_000) + t
			m.Clocks = append(m.Clocks, perfetto.ClockSnapshot{MonotonicNS: t, RealtimeBeforeNS: wall - 100, RealtimeAfterNS: wall + 100})
		}
		check(e.Finish(&m))
		check(os.WriteFile(name+".pftrace", out.Bytes(), 0600))
		r, err := perfetto.DecodeOnCPU(out.Bytes())
		check(err)
		if r.DroppedSamples != 7 || len(r.Hits) != len(hits) || !slices.Equal(r.Clocks, m.Clocks) {
			panic("metadata")
		}
		for i, w := range hits {
			h := r.Hits[i]
			if w.KernelObservedNS != h.KernelObservedNS || w.CPU != h.CPU || w.TID != h.TID || w.PID != h.PID || w.Comm != h.Comm || h.WeightNS != 10101010 || h.Count != 1 || !slices.Equal(w.UserFrames, h.UserFrames) || !slices.Equal(w.KernelFrames, h.KernelFrames) {
				panic(i)
			}
		}
		if name == "phases" {
			for _, s := range [][4]uint64{{0, 2100, 207, 1}, {120, 140, 2, 1}, {140, 160, 2, 0}, {131, 132, 1, 1}, {132, 133, 0, 0}} {
				var n, irq uint64
				for _, h := range r.Hits {
					t := h.KernelObservedNS - 1_000_000_000
					if t >= s[0]*1e6 && t < s[1]*1e6 {
						n++
						for _, f := range h.KernelFrames {
							if strings.HasPrefix(f.Name, "asm_sysvec_apic_timer_interrupt/") {
								irq++
							}
						}
					}
				}
				fmt.Printf("[%d,%d) ms %d hits, %d interrupt\n", s[0], s[1], n, irq)
				if n != s[2] || irq != s[3] {
					panic("attribution")
				}
			}
		}
		fmt.Println(name, len(r.Hits), out.Len(), "bytes")
	}
}
