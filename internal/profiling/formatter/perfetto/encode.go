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

package perfetto

import (
	"io"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/ccfos/huatuo/internal/profiling/aggregation"
	output "github.com/ccfos/huatuo/internal/profiling/formatter"
)

// The encoder writes the public Perfetto TracePacket, StackSample, and
// InternedData wire fields. A streaming Trace is a repeated TracePacket field.
// https://perfetto.dev/docs/reference/trace-packet-proto
const (
	packetTimestamp     = 8
	packetSequenceID    = 10
	packetInternedData  = 12
	packetSequenceFlags = 13
	packetClockID       = 58
	packetDefaults      = 59
	packetAttributes    = 126
	packetStackSample   = 135

	traceFileClock    = 11
	sequenceID        = 1
	sequenceClear     = 1
	sequenceUsesState = 2

	maxInternedBytes  = 4 << 20
	maxInternedFrames = 8192
	maxInternedStacks = 4096
)

type frameKey struct {
	name   string
	kernel bool
}

type encoder struct {
	frames          map[frameKey]uint64
	stacks          map[string]uint64
	dictionaryBytes int
	interned        []byte
	frameIDs        []byte
	packet          []byte
	trace           []byte
}

func (e *encoder) writeSample(w io.Writer, sample *aggregation.Sample, observation *output.SampleObservation) error {
	if e.frames == nil || len(e.frames) >= maxInternedFrames || len(e.stacks) >= maxInternedStacks || e.dictionaryBytes >= maxInternedBytes {
		if err := e.resetDictionary(w); err != nil {
			return err
		}
	}

	e.interned = e.interned[:0]
	e.frameIDs = e.frameIDs[:0]
	// Both symbolized stack segments are root first, as Perfetto expects.
	for i := range sample.UserFrames {
		e.appendFrame(frameKey{name: sample.UserFrames[i].Name})
	}
	for i := range sample.KernelFrames {
		e.appendFrame(frameKey{name: sample.KernelFrames[i].Name, kernel: true})
	}
	if len(e.frameIDs) == 0 {
		e.appendFrame(frameKey{name: "[unknown]"})
	}
	stackID := e.stacks[string(e.frameIDs)]
	if stackID == 0 {
		stackID = uint64(len(e.stacks)) + 1
		e.stacks[string(e.frameIDs)] = stackID
		e.dictionaryBytes += len(e.frameIDs)
		var stackBuffer [512]byte
		stack := appendUint(stackBuffer[:0], 1, stackID)
		stack = append(stack, e.frameIDs...)
		e.interned = appendMessage(e.interned, 7, stack)
	}

	var taskBuffer, executionBuffer [16]byte
	task := appendUint(taskBuffer[:0], 2, observation.PIDTGID>>32)
	task = appendUint(task, 3, uint64(uint32(observation.PIDTGID)))
	execution := appendUint(executionBuffer[:0], 2, uint64(observation.CPU))
	var sampleBuffer [64]byte
	data := appendMessage(sampleBuffer[:0], 1, task)
	data = appendMessage(data, 3, execution)
	data = appendUint(data, 6, stackID)
	// Weight contributes to the selection's flamegraph; timestamp positions the point.
	data = appendUint(data, 11, uint64(sample.Value))

	// All packets belong to one local capture. Keep the host's monotonic
	// readings on the file clock without inventing a wall-clock correlation.
	e.packet = appendUint(e.packet[:0], packetTimestamp, observation.TimestampNS)
	e.packet = appendUint(e.packet, packetClockID, traceFileClock)
	e.packet = appendUint(e.packet, packetSequenceID, sequenceID)
	e.packet = appendUint(e.packet, packetSequenceFlags, sequenceUsesState)
	if len(e.interned) != 0 {
		e.packet = appendMessage(e.packet, packetInternedData, e.interned)
	}
	e.packet = appendMessage(e.packet, packetStackSample, data)
	return e.writePacket(w)
}

func (e *encoder) resetDictionary(w io.Writer) error {
	if e.frames == nil {
		e.frames = make(map[frameKey]uint64)
		e.stacks = make(map[string]uint64)
	} else {
		clear(e.frames)
		clear(e.stacks)
	}
	e.dictionaryBytes = 0
	// The CPU-profile viewer recognizes nanoseconds as a CPU timebase.
	// Each sample supplies the same estimated CPU weight as windowed on-CPU.
	descriptor := appendString(nil, 2, "Estimated CPU time")
	descriptor = appendUint(descriptor, 3, 1) // UNIT_NANOSECONDS
	descriptor = appendUint(descriptor, 7, 2) // SCOPE_CPU
	defaults := appendString(nil, 1, "huatuo.oncpu")
	defaults = appendMessage(defaults, 2, descriptor)
	e.packet = appendUint(e.packet[:0], packetSequenceID, sequenceID)
	e.packet = appendUint(e.packet, packetSequenceFlags, sequenceClear)
	e.packet = appendMessage(e.packet, packetDefaults, appendMessage(nil, 100, defaults))
	return e.writePacket(w)
}

func (e *encoder) appendFrame(key frameKey) {
	id := e.frames[key]
	if id == 0 {
		id = uint64(len(e.frames)) + 1
		e.frames[key] = id
		e.dictionaryBytes += len(key.name)
		name := key.name
		kind := uint64(1) // KIND_NATIVE
		if key.kernel {
			name += "_[k]"
			kind = 2 // KIND_KERNEL
		}
		var stringBuffer [128]byte
		function := appendUint(stringBuffer[:0], 1, id)
		function = appendString(function, 2, name)
		e.interned = appendMessage(e.interned, 5, function)
		var frameBuffer [24]byte
		frame := appendUint(frameBuffer[:0], 1, id)
		frame = appendUint(frame, 2, id)
		frame = appendUint(frame, 7, kind)
		e.interned = appendMessage(e.interned, 6, frame)
	}
	e.frameIDs = appendUint(e.frameIDs, 2, id)
}

func (e *encoder) writeMetadata(w io.Writer, frequencyHz, samples, dropped uint64) error {
	interval := time.Second / time.Duration(frequencyHz)
	clock := appendString(nil, 1, "huatuo.timestamp_clock")
	clock = appendString(clock, 3, "CLOCK_MONOTONIC")
	attributes := appendMessage(nil, 1, clock)
	intervalLabel := appendString(nil, 1, "huatuo.target_sample_interval")
	intervalLabel = appendString(intervalLabel, 3, interval.String())
	attributes = appendMessage(attributes, 1, intervalLabel)
	for _, item := range [...]struct {
		name  string
		value uint64
	}{
		{"huatuo.requested_frequency_hz", frequencyHz},
		{"huatuo.target_sample_interval_ns", uint64(interval)},
		{"huatuo.samples", samples},
		{"huatuo.reported_lost_samples", dropped},
	} {
		attribute := appendString(nil, 1, item.name)
		attribute = appendUint(attribute, 2, item.value)
		attributes = appendMessage(attributes, 1, attribute)
	}
	e.packet = appendMessage(e.packet[:0], packetAttributes, attributes)
	return e.writePacket(w)
}

func (e *encoder) writePacket(w io.Writer) error {
	e.trace = appendMessage(e.trace[:0], 1, e.packet)
	_, err := w.Write(e.trace)
	return err
}

func appendUint(dst []byte, field protowire.Number, value uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(dst, field, protowire.VarintType), value)
}

func appendMessage(dst []byte, field protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, field, protowire.BytesType), value)
}

func appendString(dst []byte, field protowire.Number, value string) []byte {
	return protowire.AppendString(protowire.AppendTag(dst, field, protowire.BytesType), value)
}
