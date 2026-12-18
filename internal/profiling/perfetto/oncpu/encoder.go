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

// Package oncpu adapts native profiling batches to Perfetto packets.
package oncpu

import (
	"fmt"
	"io"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	pb "github.com/ccfos/huatuo/internal/profiling/perfetto/internal/tracepb"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/internal/profiling/window"
	"github.com/ccfos/huatuo/pkg/types"
)

// Encoder writes one capture. It never owns the destination or the input batches.
// After an error the producer must discard the partial stream.
type Encoder struct {
	dst             io.Writer
	frequencyHz     int
	hits, dropped   uint64
	firstNS, lastNS uint64
	buf             []byte
	err             error
}

func NewEncoder(dst io.Writer, frequencyHz int) (*Encoder, error) {
	if dst == nil || frequencyHz <= 0 || frequencyHz > int(time.Second) {
		return nil, fmt.Errorf("OnCPU encoder requires a writer and a sampling frequency in [1, 1000000000] Hz")
	}
	return &Encoder{dst: dst, frequencyHz: frequencyHz, firstNS: math.MaxUint64}, nil
}

func (e *Encoder) WriteBatch(batch *pipeline.OnCPUBatch) error {
	if e.err != nil {
		return e.err
	}
	e.err = e.writeBatch(batch)
	return e.err
}

func (e *Encoder) writeBatch(batch *pipeline.OnCPUBatch) error {
	if batch == nil || len(batch.Hits) > pipeline.MaxBatchSamples {
		return fmt.Errorf("missing or oversized OnCPU batch")
	}
	for reason, n := range batch.DroppedSamples {
		if reason != types.DropReasonCollection || n > math.MaxUint64-e.dropped {
			return fmt.Errorf("invalid OnCPU loss report %q: %d", reason, n)
		}
		e.dropped += n
	}
	if len(batch.Hits) == 0 {
		return nil
	}
	if batch.FrequencyHz != e.frequencyHz {
		return fmt.Errorf("OnCPU frequency changed from %d to %d Hz", e.frequencyHz, batch.FrequencyHz)
	}

	// Reset Perfetto incremental state at the batch boundary. IDs and buffers
	// cannot accumulate across a long capture or refer to a released batch.
	d := dictionary{
		frames: make(map[frameKey]uint64), stacks: make(map[string]uint64),
		threads: make(map[threadID]uint64), cpus: make(map[uint32]uint64),
	}
	// Trace is a repeated packet field. Reuse the same message for every
	// hit, accumulating its wire bytes while the batch dictionary grows.
	p := &pb.TracePacket{TrustedPacketSequenceId: 1, SequenceFlags: pb.NeedsState, TimestampClockId: pb.TraceFile}
	trace := &pb.Trace{Packet: []*pb.TracePacket{p}}
	sample := &pb.StackSample{FollowerWeights: make([]uint64, 1)}
	payload := &pb.TracePacket_StackSample{StackSample: sample}
	marshal := proto.MarshalOptions{}
	// Most packets carry only a timestamp, three IDs and two weights.
	e.buf = slices.Grow(e.buf[:0], len(batch.Hits)*32)
	names := make(map[threadID]string)
	period := int64(time.Second) / int64(e.frequencyHz)
	for i := range batch.Hits {
		h := &batch.Hits[i]
		if len(h.UserFrames) > pipeline.MaxSampleFrames || len(h.KernelFrames) > pipeline.MaxSampleFrames {
			return fmt.Errorf("OnCPU stack at hit %d exceeds %d frames", i, pipeline.MaxSampleFrames)
		}
		if h.Count <= 0 || h.PID > math.MaxInt32 || h.TID > math.MaxInt32 || !utf8.ValidString(h.Comm) {
			return fmt.Errorf("invalid OnCPU identity, name or count at hit %d", i)
		}
		weight, err := window.ScaleValue(h.Count, period)
		if err != nil {
			return fmt.Errorf("scale OnCPU hit %d: %w", i, err)
		}
		stack, err := d.stack(h)
		if err != nil {
			return fmt.Errorf("encode OnCPU hit %d: %w", i, err)
		}
		p.Timestamp = &h.KernelObservedNS
		task := threadID{h.PID, h.TID}
		if name, known := names[task]; !known || h.Comm != name {
			names[task] = h.Comm
			p.Data = &pb.TracePacket_ProcessTree{ProcessTree: &pb.ProcessTree{
				Threads: []*pb.Thread{{Tgid: int32(h.PID), Tid: int32(h.TID), Name: &h.Comm}},
			}}
			e.buf, err = marshal.MarshalAppend(e.buf, trace)
			if err != nil {
				return fmt.Errorf("encode OnCPU thread: %w", err)
			}
		}
		p.Data = payload
		sample.TaskContextIid = d.thread(task)
		sample.ExecutionContextIid = d.cpu(h.CPU)
		sample.CallstackIid = stack
		sample.PrimaryWeight = uint64(weight)
		sample.FollowerWeights[0] = uint64(h.Count)
		e.buf, err = marshal.MarshalAppend(e.buf, trace)
		if err != nil {
			return fmt.Errorf("encode OnCPU hit %d: %w", i, err)
		}
		e.firstNS = min(e.firstNS, h.KernelObservedNS)
		e.lastNS = max(e.lastNS, h.KernelObservedNS)
	}
	e.hits += uint64(len(batch.Hits))
	trace.Packet[0] = &pb.TracePacket{
		TrustedPacketSequenceId: 1, SequenceFlags: pb.ResetState,
		TracePacketDefaults: pb.OnCPUDefaults(), InternedData: &d.data,
	}
	prefix, err := proto.Marshal(trace)
	if err != nil {
		return fmt.Errorf("encode OnCPU dictionary: %w", err)
	}
	if err := e.write(prefix); err != nil {
		return err
	}
	return e.write(e.buf)
}

// Finish writes the actual capture bounds, not the first and last hit times.
func (e *Encoder) Finish(m *perfetto.Metadata) error {
	if e.err != nil {
		return e.err
	}
	e.err = fmt.Errorf("OnCPU encoder already finished")
	if m == nil || (e.hits != 0 && (m.StartNS > e.firstNS || m.EndNS < e.lastNS)) {
		return fmt.Errorf("missing OnCPU metadata or hits outside capture range")
	}
	end, err := m.MarshalFooter(e.frequencyHz, e.hits, e.dropped)
	if err != nil {
		return err
	}
	return e.write(end)
}

func (e *Encoder) write(data []byte) error {
	n, err := e.dst.Write(data)
	if err != nil {
		return fmt.Errorf("write OnCPU trace: %w", err)
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

type (
	threadID struct{ pid, tid uint32 }
	frameKey struct {
		frame types.ProfileFrame
		kind  uint32
	}
)

type dictionary struct {
	data    pb.InternedData
	frames  map[frameKey]uint64
	stacks  map[string]uint64
	threads map[threadID]uint64
	cpus    map[uint32]uint64
	ids     []uint64
	key     []byte
}

func (d *dictionary) thread(t threadID) uint64 {
	if id := d.threads[t]; id != 0 {
		return id
	}
	id := uint64(len(d.threads) + 1)
	d.threads[t] = id
	d.data.StackSampleTaskContexts = append(d.data.StackSampleTaskContexts, &pb.TaskContext{Iid: id, Pid: t.pid, Tid: t.tid})
	return id
}

func (d *dictionary) cpu(cpu uint32) uint64 {
	if id := d.cpus[cpu]; id != 0 {
		return id
	}
	id := uint64(len(d.cpus) + 1)
	d.cpus[cpu] = id
	d.data.StackSampleExecutionContexts = append(d.data.StackSampleExecutionContexts, &pb.ExecutionContext{Iid: id, Cpu: &cpu})
	return id
}

func (d *dictionary) stack(h *pipeline.OnCPUHit) (uint64, error) {
	d.ids = d.ids[:0]
	d.key = d.key[:0]
	for part, frames := range [2][]types.ProfileFrame{h.UserFrames, h.KernelFrames} {
		kind := uint32(pb.NativeFrame)
		if part == 1 {
			kind = pb.KernelFrame
		}
		for i := range frames {
			key := frameKey{frame: frames[i], kind: kind}
			id := d.frames[key]
			if id == 0 {
				f := &key.frame
				if f.Line < 0 || f.Line > math.MaxUint32 {
					return 0, fmt.Errorf("frame line %d is outside Perfetto range", f.Line)
				}
				id = uint64(len(d.data.Frames) + 1)
				d.frames[key] = id
				d.data.FunctionNames = append(d.data.FunctionNames, &pb.InternedString{Iid: id, Str: []byte(f.Name)})
				frame := &pb.Frame{Iid: id, FunctionNameId: id, Kind: key.kind, LineNumber: uint32(f.Line)}
				if f.File != "" {
					frame.SourcePathIid = uint64(len(d.data.SourcePaths) + 1)
					d.data.SourcePaths = append(d.data.SourcePaths, &pb.InternedString{Iid: frame.SourcePathIid, Str: []byte(f.File)})
				}
				d.data.Frames = append(d.data.Frames, frame)
			}
			d.ids = append(d.ids, id)
			d.key = protowire.AppendVarint(d.key, id)
		}
	}
	if id := d.stacks[string(d.key)]; id != 0 {
		return id, nil
	}
	if len(d.ids) == 0 {
		id := uint64(len(d.data.Frames) + 1)
		d.data.FunctionNames = append(d.data.FunctionNames, &pb.InternedString{Iid: id, Str: []byte(pb.MissingStack)})
		d.data.Frames = append(d.data.Frames, &pb.Frame{Iid: id, FunctionNameId: id})
		d.ids = append(d.ids, id)
	}
	id := uint64(len(d.stacks) + 1)
	d.stacks[string(d.key)] = id
	d.data.Callstacks = append(d.data.Callstacks, &pb.Callstack{Iid: id, FrameIds: slices.Clone(d.ids)})
	return id, nil
}
