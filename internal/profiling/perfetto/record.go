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

// Package perfetto reads the versioned OnCPU records produced by Huatuo.
// It does not depend on the collection pipeline or implement range queries.
package perfetto

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/ccfos/huatuo/internal/profiling/perfetto/internal/tracepb"
	"github.com/ccfos/huatuo/pkg/types"
)

// MissingStack marks a hit without resolved frames in a rendered profile.
const MissingStack = pb.MissingStack

// ClockSnapshot brackets a monotonic reading with two realtime readings.
// Keep both endpoints even if the wall clock moved backwards.
type ClockSnapshot struct {
	MonotonicNS      uint64
	RealtimeBeforeNS uint64
	RealtimeAfterNS  uint64
}

// Metadata belongs to the capture, including intervals with no hits.
type Metadata struct {
	TaskID  string
	HostID  string
	BootID  string
	StartNS uint64
	EndNS   uint64
	Clocks  []ClockSnapshot
}

type Recording struct {
	Metadata
	FrequencyHz    int
	DroppedSamples uint64
	Hits           []Hit
}

// Frames are shared by hits with the same stack and must not be modified.
type Hit struct {
	KernelObservedNS uint64
	CPU              uint32
	PID              uint32
	TID              uint32
	Comm             string
	UserFrames       []types.ProfileFrame
	KernelFrames     []types.ProfileFrame
	Count            int64
	WeightNS         int64
}

const format = "huatuo.oncpu.v1"

func (m *Metadata) validate() error {
	if m.TaskID == "" || m.HostID == "" || m.BootID == "" {
		return fmt.Errorf("OnCPU recording requires task, host and boot IDs")
	}
	if m.StartNS > m.EndNS || m.EndNS > math.MaxInt64 {
		return fmt.Errorf("invalid OnCPU capture range [%d, %d]", m.StartNS, m.EndNS)
	}
	var previous uint64
	for i, c := range m.Clocks {
		if (i > 0 && c.MonotonicNS <= previous) || c.MonotonicNS > math.MaxInt64 ||
			c.RealtimeBeforeNS > math.MaxInt64 || c.RealtimeAfterNS > math.MaxInt64 {
			return fmt.Errorf("invalid OnCPU clock reading %d", i)
		}
		previous = c.MonotonicNS
	}
	return nil
}

func (c ClockSnapshot) snapshot() *pb.ClockSnapshot {
	// File time is exactly the original BPF monotonic timestamp. The wall
	// clock is auxiliary and must never be needed to order samples.
	s := &pb.ClockSnapshot{
		PrimaryTraceClock: pb.TraceFile,
		Clocks: []*pb.Clock{
			{ClockId: pb.TraceFile, Timestamp: proto.Uint64(c.MonotonicNS)},
			{ClockId: pb.Monotonic, Timestamp: proto.Uint64(c.MonotonicNS)},
		},
	}
	if c.RealtimeAfterNS >= c.RealtimeBeforeNS {
		mid := c.RealtimeBeforeNS + (c.RealtimeAfterNS-c.RealtimeBeforeNS)/2
		s.Clocks = append(s.Clocks, &pb.Clock{ClockId: pb.Realtime, Timestamp: &mid})
	}
	return s
}

// MarshalFooter emits the final trace packets only after all batches, including
// loss-only deliveries. Missing final attributes make a prefix unreadable.
func (m *Metadata) MarshalFooter(frequencyHz int, hits, dropped uint64) ([]byte, error) {
	trace, err := m.footer(frequencyHz, hits, dropped)
	if err != nil {
		return nil, err
	}
	return proto.Marshal(trace)
}

func (m *Metadata) footer(frequencyHz int, hits, dropped uint64) (*pb.Trace, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}
	if frequencyHz <= 0 || frequencyHz > int(time.Second) || hits > math.MaxInt64 {
		return nil, fmt.Errorf("invalid OnCPU frequency %d or hit count %d", frequencyHz, hits)
	}
	attrs := &pb.TraceAttributes{}
	text := func(key, value string) {
		attrs.Attribute = append(attrs.Attribute, &pb.Attribute{Key: "huatuo." + key, StringValue: &value})
	}
	number := func(key string, value uint64) {
		attrs.Attribute = append(attrs.Attribute, &pb.Attribute{Key: "huatuo." + key, LongValue: proto.Int64(int64(value))})
	}
	text("format", format)
	text("task_id", m.TaskID)
	text("host_id", m.HostID)
	text("boot_id", m.BootID)
	text("timestamp_clock", "CLOCK_MONOTONIC")
	number("start_ns", m.StartNS)
	number("end_ns", m.EndNS)
	number("requested_frequency_hz", uint64(frequencyHz))
	number("samples", hits)
	// TraceAttributes only has a signed integer. Preserve the full uint64.
	text("reported_lost_samples", strconv.FormatUint(dropped, 10))
	trace := &pb.Trace{}
	for i, c := range m.Clocks {
		trace.Packet = append(trace.Packet, &pb.TracePacket{Data: &pb.TracePacket_ClockSnapshot{ClockSnapshot: c.snapshot()}})
		prefix := "clock." + strconv.Itoa(i) + "."
		number(prefix+"before_ns", c.RealtimeBeforeNS)
		number(prefix+"after_ns", c.RealtimeAfterNS)
	}
	trace.Packet = append(trace.Packet, &pb.TracePacket{Data: &pb.TracePacket_TraceAttributes{TraceAttributes: attrs}})
	return trace, nil
}

func (r *Recording) readFooter(clocks []*pb.ClockSnapshot, attrs *pb.TraceAttributes) error {
	fields := make(map[string]*pb.Attribute, len(attrs.Attribute))
	for _, a := range attrs.Attribute {
		if fields[a.Key] != nil {
			return fmt.Errorf("duplicate trace attribute %q", a.Key)
		}
		fields[a.Key] = a
	}
	if fields["huatuo.format"].GetStringValue() != format {
		return fmt.Errorf("unsupported Huatuo OnCPU recording")
	}
	r.TaskID = fields["huatuo.task_id"].GetStringValue()
	r.HostID = fields["huatuo.host_id"].GetStringValue()
	r.BootID = fields["huatuo.boot_id"].GetStringValue()
	dropped, err := strconv.ParseUint(fields["huatuo.reported_lost_samples"].GetStringValue(), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid OnCPU loss count: %w", err)
	}
	r.DroppedSamples = dropped
	r.StartNS = uint64(fields["huatuo.start_ns"].GetLongValue())
	r.EndNS = uint64(fields["huatuo.end_ns"].GetLongValue())
	r.FrequencyHz = int(fields["huatuo.requested_frequency_hz"].GetLongValue())
	for i, s := range clocks {
		if len(s.Clocks) < 2 {
			return fmt.Errorf("incomplete clock snapshot %d", i)
		}
		prefix := "huatuo.clock." + strconv.Itoa(i) + "."
		r.Clocks = append(r.Clocks, ClockSnapshot{
			MonotonicNS:      s.Clocks[0].GetTimestamp(),
			RealtimeBeforeNS: uint64(fields[prefix+"before_ns"].GetLongValue()),
			RealtimeAfterNS:  uint64(fields[prefix+"after_ns"].GetLongValue()),
		})
	}
	// The reader only supports this producer's schema. Rebuilding the small
	// footer checks required fields (including explicit zeroes) and clock pairs.
	expected, err := r.footer(r.FrequencyHz, uint64(len(r.Hits)), r.DroppedSamples)
	if err != nil {
		return err
	}
	for i, c := range clocks {
		if !proto.Equal(c, expected.Packet[i].GetClockSnapshot()) {
			return fmt.Errorf("inconsistent clock snapshot %d", i)
		}
	}
	if !proto.Equal(attrs, expected.Packet[len(clocks)].GetTraceAttributes()) {
		return fmt.Errorf("inconsistent OnCPU recording attributes or sample count")
	}
	return nil
}
