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

package query

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/ccfos/huatuo/internal/profiling/aggregation"
	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	"github.com/ccfos/huatuo/internal/profiling/window"
	"github.com/ccfos/huatuo/pkg/profiling"
	"github.com/ccfos/huatuo/pkg/types"

	querierv1 "github.com/grafana/pyroscope/api/gen/proto/go/querier/v1"
	typesv1 "github.com/grafana/pyroscope/api/gen/proto/go/types/v1"
)

var (
	// ErrOutsideRecording distinguishes lack of coverage from an empty selection.
	ErrOutsideRecording = errors.New("selection is outside the recording")
	// ErrClockUncertain means wall time cannot uniquely place the requested hits.
	ErrClockUncertain = errors.New("recording clock is uncertain")
)

// OnCPUSelection is a half-open interval in elapsed nanoseconds or Unix milliseconds.
type OnCPUSelection struct {
	TimeBasis  string
	Start, End int64
	MaxNodes   int64
}

// Validate checks the request before the service fetches any recording blocks.
func (s OnCPUSelection) Validate() error {
	if s.Start < 0 || s.End <= s.Start || s.MaxNodes < 0 {
		return fmt.Errorf("%w: require 0 <= start < end and non-negative max_nodes", ErrInvalidQuery)
	}
	switch s.TimeBasis {
	case "elapsed_ns":
		return nil
	case "unix_ms":
		if s.End > math.MaxInt64/int64(time.Millisecond) {
			return fmt.Errorf("%w: Unix milliseconds exceed nanosecond range", ErrInvalidQuery)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown recording time basis", ErrInvalidQuery)
	}
}

type hitInterval struct {
	start, end   int64
	lower, upper int64
}

func (selection OnCPUSelection) interval(ctx context.Context, recording *perfetto.Recording) (hitInterval, error) {
	if err := ctx.Err(); err != nil {
		return hitInterval{}, err
	}
	if err := selection.Validate(); err != nil {
		return hitInterval{}, err
	}
	if recording == nil {
		return hitInterval{}, fmt.Errorf("%w: recording is required", ErrInvalidQuery)
	}
	start, end := selection.Start, selection.End
	lower := -int64(recording.StartNS)
	upper := lower
	if selection.TimeBasis == "unix_ms" {
		start *= int64(time.Millisecond)
		end *= int64(time.Millisecond)
		var err error
		lower, upper, err = clockOffsetRange(&recording.Metadata)
		if err != nil {
			return hitInterval{}, err
		}
	}

	// Capture end is inclusive. Check both extremes of the possible offset
	// before deciding that even an empty selection has known coverage.
	first, last := int64(recording.StartNS), int64(recording.EndNS)
	if last+upper < start || first+lower >= end {
		return hitInterval{}, ErrOutsideRecording
	}
	if last+lower < start || first+upper >= end {
		return hitInterval{}, ErrClockUncertain
	}

	return hitInterval{start: start, end: end, lower: lower, upper: upper}, nil
}

// Only hits unambiguously inside the half-open selection contribute to either panel.
func (r hitInterval) contains(ts int64) (bool, error) {
	if ts+r.upper < r.start || ts+r.lower >= r.end {
		return false, nil
	}
	if ts+r.lower < r.start || ts+r.upper >= r.end {
		return false, ErrClockUncertain
	}
	return true, nil
}

// SelectOnCPU builds a Pyroscope flame graph from a verified native recording.
// All hit times are relative to the same boot, even across out-of-order batches.
func SelectOnCPU(
	ctx context.Context,
	recording *perfetto.Recording,
	selection OnCPUSelection,
) (*querierv1.SelectMergeStacktracesResponse, error) {
	interval, err := selection.interval(ctx, recording)
	if err != nil {
		return nil, err
	}
	agg := aggregation.New()
	var total int64
	for i := range recording.Hits {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hit := &recording.Hits[i]
		included, err := interval.contains(int64(hit.KernelObservedNS))
		if err != nil {
			return nil, err
		}
		if !included {
			continue
		}

		// Check the whole tree, including sums across distinct stacks. The
		// decoder already checked each positive weight against count and period.
		total, err = window.AddValues(total, hit.WeightNS)
		if err != nil {
			return nil, err
		}
		sample := aggregation.Sample{
			UserFrames: hit.UserFrames, KernelFrames: hit.KernelFrames, Value: hit.WeightNS,
			Labels: []types.ProfileLabel{
				types.ProfileStringLabel(types.ProfileLabelComm, hit.Comm),
				types.ProfileCPULabel(hit.CPU),
				types.ProfilePIDLabel(hit.PID),
			},
		}
		// The pprof renderer skips empty stacks. Preserve their sampled weight
		// using the same explicit placeholder as the Perfetto viewer.
		if len(sample.UserFrames) == 0 && len(sample.KernelFrames) == 0 {
			sample.UserFrames = []types.ProfileFrame{{Name: perfetto.MissingStack}}
		}
		if err := agg.Add(&sample); err != nil {
			return nil, err
		}
	}
	profile, err := window.BuildProfile(ctx, &types.AggregationWindow{
		ProfileType: profiling.ProfileTypeCpuSample, Aggregated: agg.Drain(),
	})
	if err != nil {
		return nil, err
	}
	grouping := flameGraphGroupingForType(profiling.ProfileTypeCpuSample)
	graph, err := buildFlameGraph(ctx, profile, 0, selection.MaxNodes, grouping)
	if err != nil {
		return nil, err
	}
	return &querierv1.SelectMergeStacktracesResponse{Flamegraph: graph}, nil
}

// A stable realtime-minus-monotonic offset must satisfy every bracket.
// Requiring snapshots around the capture avoids extrapolation and keeps
// adding either offset to a validated hit within the signed timestamp range.
func clockOffsetRange(meta *perfetto.Metadata) (int64, int64, error) {
	clocks := meta.Clocks
	if len(clocks) < 2 || clocks[0].MonotonicNS > meta.StartNS || clocks[len(clocks)-1].MonotonicNS < meta.EndNS {
		return 0, 0, ErrClockUncertain
	}
	lower, upper := int64(math.MinInt64), int64(math.MaxInt64)
	for i, c := range clocks {
		if i > 0 && c.RealtimeBeforeNS < clocks[i-1].RealtimeAfterNS {
			return 0, 0, ErrClockUncertain
		}
		lower = max(lower, int64(c.RealtimeBeforeNS)-int64(c.MonotonicNS))
		upper = min(upper, int64(c.RealtimeAfterNS)-int64(c.MonotonicNS))
		if lower > upper {
			return 0, 0, ErrClockUncertain
		}
	}
	return lower, upper, nil
}

// ValidateSeriesStep rejects invalid seconds before reading recording blocks.
func ValidateSeriesStep(stepSeconds float64) error {
	if !(stepSeconds > 0 && stepSeconds <= float64(math.MaxInt64/int64(time.Second))) {
		return fmt.Errorf("%w: invalid series step", ErrInvalidQuery)
	}
	return nil
}

// SelectOnCPUSeries sums sampled CPU nanoseconds in occupied display buckets.
// A drag always selects the underlying hits again, independently of this step.
func SelectOnCPUSeries(
	ctx context.Context,
	recording *perfetto.Recording,
	selection OnCPUSelection,
	stepSeconds float64,
) (*querierv1.SelectSeriesResponse, error) {
	if selection.TimeBasis != "unix_ms" {
		return nil, fmt.Errorf("%w: require Unix milliseconds for series", ErrInvalidQuery)
	}
	if err := ValidateSeriesStep(stepSeconds); err != nil {
		return nil, err
	}
	interval, err := selection.interval(ctx, recording)
	if err != nil {
		return nil, err
	}

	const maxPoints = 10000
	stepMS := max(int64(math.Ceil(stepSeconds*1000)), 1+(selection.End-selection.Start-1)/maxPoints)
	buckets := make(map[int64]int64)
	for i := range recording.Hits {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hit := &recording.Hits[i]
		ts := int64(hit.KernelObservedNS)
		included, err := interval.contains(ts)
		if err != nil {
			return nil, err
		}
		if !included {
			continue
		}
		// The midpoint only positions the point. It never decides membership in the selection.
		elapsedNS := ts + interval.lower - interval.start + (interval.upper-interval.lower)/2
		bucket := selection.Start + elapsedNS/int64(time.Millisecond)/stepMS*stepMS
		buckets[bucket], err = window.AddValues(buckets[bucket], hit.WeightNS)
		if err != nil {
			return nil, err
		}
	}
	series := &typesv1.Series{Labels: []*typesv1.LabelPair{{Name: "id", Value: recording.TaskID}}}
	for timestamp, weight := range buckets {
		series.Points = append(series.Points, &typesv1.Point{Timestamp: timestamp, Value: float64(weight)})
	}
	slices.SortFunc(series.Points, func(a, b *typesv1.Point) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
	return &querierv1.SelectSeriesResponse{Series: []*typesv1.Series{series}}, nil
}
