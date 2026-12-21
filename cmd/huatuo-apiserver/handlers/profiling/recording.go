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
	"time"

	"github.com/ccfos/huatuo/internal/httpserver/auth"
	"github.com/ccfos/huatuo/internal/job"
	"github.com/ccfos/huatuo/internal/profiling/perfetto"
	profilingstore "github.com/ccfos/huatuo/pkg/profiling/store"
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
	currentJob, err := s.dualOutputJob(ctx, principal, requestID)
	if err != nil {
		return nil, err
	}
	if s.recordings == nil {
		return nil, ErrResultStoreUnavailable
	}
	select {
	case s.recordingReads <- struct{}{}:
		defer func() { <-s.recordingReads }()
	default:
		return nil, ErrResultStoreUnavailable
	}
	readCtx, cancel := context.WithTimeout(ctx, recordingReadTimeout)
	defer cancel()
	data, err := s.recordings.ReadOnCPULimited(readCtx, currentJob.ID, maxRecordingBytes)
	switch {
	case errors.Is(err, profilingstore.ErrRecordingNotPublished):
		return nil, missingPublication(currentJob)
	case errors.Is(err, profilingstore.ErrRecordingTooLarge):
		return nil, ErrRecordingTooLarge
	case err != nil:
		return nil, normalizeResultStoreError(ctx, currentJob.ID, err)
	}
	recording, err := perfetto.DecodeOnCPULimited(readCtx, data, maxRecordingHits)
	if errors.Is(err, perfetto.ErrTooManyHits) {
		return nil, ErrRecordingTooLarge
	}
	if err != nil {
		return nil, normalizeResultStoreError(ctx, currentJob.ID, err)
	}
	if recording.TaskID != currentJob.ID {
		return nil, normalizeResultStoreError(ctx, currentJob.ID, errors.New("recording task ID mismatch"))
	}
	return data, nil
}
