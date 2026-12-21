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

package profiling

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/ccfos/huatuo/internal/grafana"
	"github.com/ccfos/huatuo/internal/httpserver/auth"
	"github.com/ccfos/huatuo/internal/job"
	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	profilequery "github.com/ccfos/huatuo/internal/profiling/query"
	profilingstore "github.com/ccfos/huatuo/pkg/profiling/store"

	querierv1 "github.com/grafana/pyroscope/api/gen/proto/go/querier/v1"
)

// Bound concurrent reads and decoded hits as well as encoded trace size.
const (
	maxRecordingReads    = 2
	maxRecordingBytes    = 64 << 20
	maxRecordingHits     = 1_000_000
	recordingReadTimeout = 30 * time.Second
)

// ErrRecordingTooLarge indicates that a published recording exceeds the read budget.
var ErrRecordingTooLarge = errors.New("profiling recording exceeds the read limit")

func (s *Service) dualOutputJob(ctx context.Context, principal auth.Principal, requestID string) (*job.Job, error) {
	currentJob, err := s.Get(ctx, principal, requestID)
	if err != nil {
		return nil, err
	}
	// The Job store validates the native OnCPU capability when decoding the spec.
	spec := currentJob.Spec.Profiling
	if spec == nil || !spec.WithRecording {
		return nil, ErrResultNotFound
	}
	return currentJob, nil
}

func missingPublication(currentJob *job.Job) error {
	if currentJob.Status != job.StatusTerminal {
		return ErrResultNotReady
	}
	return fmt.Errorf("%w: profiling result %q has no publication marker", ErrResultNotFound, currentJob.ID)
}

// PublishedRecording verifies a recording without consulting the summary store.
func (s *Service) PublishedRecording(ctx context.Context, principal auth.Principal, requestID string) ([]byte, error) {
	var raw []byte
	err := s.withPublishedRecording(ctx, principal, requestID, func(_ context.Context, data []byte, _ *perfetto.Recording) error {
		raw = data
		return nil
	})
	return raw, err
}

// RecordingFlameGraph selects hits within the same read budget as the trace.
func (s *Service) RecordingFlameGraph(
	ctx context.Context,
	principal auth.Principal,
	requestID string,
	selection profilequery.OnCPUSelection,
) (*querierv1.SelectMergeStacktracesResponse, error) {
	if err := selection.Validate(); err != nil {
		return nil, err
	}
	var result *querierv1.SelectMergeStacktracesResponse
	selectHits := func(readCtx context.Context, _ []byte, recording *perfetto.Recording) error {
		var err error
		result, err = profilequery.SelectOnCPU(readCtx, recording, selection)
		return err
	}
	err := s.withPublishedRecording(ctx, principal, requestID, selectHits)
	return result, err
}

// RecordingSeries selects the same hits as the flame graph for Grafana's time axis.
func (s *Service) RecordingSeries(
	ctx context.Context,
	principal auth.Principal,
	requestID string,
	selection profilequery.OnCPUSelection,
	step float64,
) (*querierv1.SelectSeriesResponse, error) {
	if err := selection.Validate(); err != nil {
		return nil, err
	}
	if err := profilequery.ValidateSeriesStep(step); err != nil {
		return nil, err
	}
	var result *querierv1.SelectSeriesResponse
	selectHits := func(readCtx context.Context, _ []byte, recording *perfetto.Recording) error {
		var err error
		result, err = profilequery.SelectOnCPUSeries(readCtx, recording, selection, step)
		return err
	}
	err := s.withPublishedRecording(ctx, principal, requestID, selectHits)
	return result, err
}

// RecordingURL is a navigation link, independent of publication and summary availability.
func (s *Service) RecordingURL(j *job.Job) *string {
	if j.Spec.Profiling == nil || !j.Spec.Profiling.WithRecording || j.EndedAt.IsZero() {
		return nil
	}
	base, err := grafana.ParseDashboardBaseURL(s.dashboardBaseURL)
	if err != nil || base == nil {
		return nil
	}
	view := grafana.DashboardURL(base, "huatuo-oncpu-recording", url.Values{
		"var-task_id": {j.ID},
		"from":        {strconv.FormatInt(j.CreatedAt.Add(-time.Second).UnixMilli(), 10)},
		"to":          {strconv.FormatInt(j.EndedAt.Add(time.Second).UnixMilli(), 10)},
	})
	return &view
}

// Keep the read slot and timeout until the consumer releases the decoded hits.
func (s *Service) withPublishedRecording(
	ctx context.Context,
	principal auth.Principal,
	requestID string,
	consume func(context.Context, []byte, *perfetto.Recording) error,
) error {
	currentJob, err := s.dualOutputJob(ctx, principal, requestID)
	if err != nil {
		return err
	}
	if s.recordings == nil {
		return ErrResultStoreUnavailable
	}
	// Test-only timing spans stop before protobuf serialization.
	start := time.Now()
	select {
	case s.recordingReads <- struct{}{}:
		defer func() { <-s.recordingReads }()
	default:
		fmt.Fprintln(os.Stderr, "BUSY", requestID)
		return ErrResultStoreUnavailable
	}
	readCtx, cancel := context.WithTimeout(ctx, recordingReadTimeout)
	defer cancel()
	data, err := s.recordings.ReadOnCPULimited(readCtx, currentJob.ID, maxRecordingBytes)
	switch {
	case errors.Is(err, profilingstore.ErrRecordingNotPublished):
		return missingPublication(currentJob)
	case errors.Is(err, profilingstore.ErrRecordingTooLarge):
		return ErrRecordingTooLarge
	case err != nil:
		return normalizeResultStoreError(ctx, currentJob.ID, err)
	}
	read := time.Now()
	recording, err := perfetto.DecodeOnCPULimited(readCtx, data, maxRecordingHits)
	if errors.Is(err, perfetto.ErrTooManyHits) {
		return ErrRecordingTooLarge
	}
	if err != nil {
		return normalizeResultStoreError(ctx, currentJob.ID, err)
	}
	if recording.TaskID != currentJob.ID {
		return normalizeResultStoreError(ctx, currentJob.ID, errors.New("recording task ID mismatch"))
	}
	decoded := time.Now()
	err = consume(readCtx, data, recording)
	fmt.Fprintln(os.Stderr, "STAGES", requestID, len(data), read.Sub(start).Microseconds(), decoded.Sub(read).Microseconds(), time.Since(decoded).Microseconds(), err == nil)
	if err == nil || errors.Is(err, profilequery.ErrOutsideRecording) ||
		errors.Is(err, profilequery.ErrClockUncertain) || errors.Is(err, profilequery.ErrInvalidQuery) {
		return err
	}
	return normalizeResultStoreError(ctx, requestID, err)
}
