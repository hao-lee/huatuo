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
	"time"

	"github.com/ccfos/huatuo/internal/httpserver/auth"
	"github.com/ccfos/huatuo/internal/job"
	profilequery "github.com/ccfos/huatuo/internal/profiling/query"
	"github.com/ccfos/huatuo/pkg/profiling"
	profilingstore "github.com/ccfos/huatuo/pkg/profiling/store"
)

// DashboardOptions returns distinct values and their captions. Automatic
// summaries may have no Job. Each recording requires a readable Job.
// During a partial outage the caller can still use the healthy source.
func (s *Service) DashboardOptions(ctx context.Context, principal auth.Principal, field string, f *profilingstore.Filter) (map[string]string, error) {
	options := make(map[string]string)
	var summaryErr, recordingErr error
	if f.ProfileType != profilequery.OnCPURecordingView {
		var values []string
		values, summaryErr = s.profileStore.UploadedValues(ctx, f, field)
		for _, v := range values {
			options[v] = v
		}
	}
	if s.recordings != nil && (f.ProfileType == "" || f.ProfileType == profilequery.OnCPURecordingView) {
		recordingErr = s.addRecordingOptions(ctx, principal, field, f, options)
	}
	return options, errors.Join(summaryErr, recordingErr)
}

func (s *Service) addRecordingOptions(
	ctx context.Context, principal auth.Principal, field string, f *profilingstore.Filter, options map[string]string,
) error {
	if principal.ID == "" && !principal.IsAdmin {
		return errors.New("missing recording owner")
	}
	return s.recordings.source.SearchOnCPU(ctx, f, func(batch []profilingstore.RecordingInfo) error {
		ids := make([]string, 0, len(batch))
		publications := make(map[string]*profilingstore.RecordingInfo, len(batch))
		for i := range batch {
			ids = append(ids, batch[i].TaskID)
			publications[batch[i].TaskID] = &batch[i]
		}
		page, err := s.jobs.ListPage(ctx, &job.Query{
			IDs: ids, UserID: principal.ID, IsAdmin: principal.IsAdmin, Kinds: []job.Kind{job.KindProfiling}, ContainerID: f.ContainerID, Limit: len(ids),
		})
		if err != nil {
			return err
		}
		for _, j := range page.Items {
			if j.Spec.Profiling == nil || j.Spec.Profiling.ResultKind != profiling.ResultRecording || (f.Scope != "" && f.Scope != j.Scope) {
				continue
			}
			p := publications[j.ID]
			switch field {
			case "region":
				options[p.Region] = p.Region
			case "hostname":
				options[p.Hostname] = p.Hostname
			case "container_id":
				options[j.ContainerID] = j.ContainerID
			case "profile_type":
				options[profilequery.OnCPURecordingView] = profilequery.OnCPURecordingView
			case "id":
				options[j.ID] = time.Unix(0, p.TimeRange.StartUnixNS).UTC().Format("2006-01-02 15:04:05Z") + " · " + j.ID
			}
		}
		return nil
	})
}
