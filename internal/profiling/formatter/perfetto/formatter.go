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
	"bufio"
	"context"
	"fmt"
	"math"
	"time"

	"github.com/ccfos/huatuo/internal/log"
	"github.com/ccfos/huatuo/internal/profiling/aggregation"
	output "github.com/ccfos/huatuo/internal/profiling/formatter"
	"github.com/ccfos/huatuo/pkg/types"
)

type formatter struct {
	destination *output.LocalDestination
	file        *output.StagedFile
	buffer      *bufio.Writer
	encoder     encoder
	frequencyHz uint64
	samples     uint64
	dropped     uint64
}

var _ output.ObservationFormatter = (*formatter)(nil)

func NewFormatter(cfg output.Config) (output.Formatter, error) {
	if cfg.FrequencyHz < 1 || uint64(cfg.FrequencyHz) > uint64(time.Second) {
		return nil, fmt.Errorf("perfetto: invalid sample frequency %d Hz", cfg.FrequencyHz)
	}
	cfg.Format = output.FormatPerfetto
	destination, err := output.NewLocalDestination(cfg)
	if err != nil {
		return nil, err
	}
	if destination.IsStdout() {
		return nil, fmt.Errorf("perfetto: --output-path must name a file or directory")
	}
	return &formatter{destination: destination, frequencyHz: uint64(cfg.FrequencyHz)}, nil
}

func (*formatter) Name() output.OutputFormat { return output.FormatPerfetto }

func (*formatter) Add(context.Context, *types.AggregationWindow) error {
	return fmt.Errorf("perfetto: expected timestamped samples before aggregation")
}

func (f *formatter) AddObservations(
	ctx context.Context,
	samples []aggregation.Sample,
	observations []output.SampleObservation,
	dropped uint64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(samples) != len(observations) {
		return fmt.Errorf("perfetto: every sample must have an observation")
	}
	if dropped > math.MaxInt64-f.dropped || uint64(len(samples)) > math.MaxInt64-f.samples {
		return fmt.Errorf("perfetto: sample counters overflow int64")
	}
	if len(samples) != 0 {
		if err := f.open(); err != nil {
			return err
		}
	}
	for i := range samples {
		if err := ctx.Err(); err != nil {
			return err
		}
		if observations[i].TimestampNS == 0 || samples[i].Value <= 0 {
			return fmt.Errorf("perfetto: sample %d has invalid time or CPU weight", i)
		}
		if err := f.encoder.writeSample(f.buffer, &samples[i], &observations[i]); err != nil {
			return fmt.Errorf("write Perfetto sample: %w", err)
		}
		f.samples++
	}
	f.dropped += dropped
	return nil
}

func (f *formatter) Complete(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := f.open(); err != nil {
		return err
	}
	if err := f.encoder.writeMetadata(f.buffer, f.frequencyHz, f.samples, f.dropped); err != nil {
		return fmt.Errorf("write Perfetto metadata: %w", err)
	}
	if err := f.buffer.Flush(); err != nil {
		return fmt.Errorf("flush Perfetto output: %w", err)
	}
	path, err := f.file.Commit(ctx)
	if err != nil {
		return err
	}
	if f.dropped != 0 {
		log.WithField("dropped_samples", f.dropped).Warn("profiling samples dropped; trace is incomplete")
	}
	log.WithField("path", path).Info("Perfetto trace written")
	return nil
}

func (f *formatter) open() error {
	if f.file != nil {
		return nil
	}
	file, err := f.destination.StageFile(".pftrace")
	if err != nil {
		return err
	}
	f.file = file
	f.buffer = bufio.NewWriterSize(file, 64<<10)
	return nil
}

func (f *formatter) Close() error {
	if f.file == nil {
		return nil
	}
	return f.file.Close()
}
