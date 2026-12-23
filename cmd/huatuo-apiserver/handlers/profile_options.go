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

package handlers

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ccfos/huatuo/internal/httpserver"
	"github.com/ccfos/huatuo/internal/job"
	"github.com/ccfos/huatuo/internal/log"
	profilequery "github.com/ccfos/huatuo/internal/profiling/query"
	"github.com/ccfos/huatuo/pkg/observation"
	"github.com/ccfos/huatuo/pkg/profiling"
	profilingstore "github.com/ccfos/huatuo/pkg/profiling/store"
)

type profileOption struct {
	Text  string `json:"text"`
	Value string `json:"value"`
}

// The Grafana role can list summary metadata, including automatic profiles
// without a Job. Recordings additionally require a matching, readable Job.
type profileOptions struct {
	windows    *profilingstore.Store
	recordings *profilingstore.RecordingStore
	jobs       *job.Manager
}

func (o profileOptions) list(c *httpserver.Context) error {
	q := c.Request().URL.Query()
	from, e1 := strconv.ParseInt(q.Get("from"), 10, 64)
	to, e2 := strconv.ParseInt(q.Get("to"), 10, 64)
	field := q.Get("field")
	scope := observation.Scope(q.Get("scope"))
	if e1 != nil || e2 != nil || from < 0 || from >= to || to > math.MaxInt64/int64(time.Millisecond) ||
		!slices.Contains([]string{"region", "hostname", "container_id", "profile_type", "id"}, field) ||
		(scope != "" && scope != observation.ScopeTypeHost && scope != observation.ScopeTypeContainer) {
		c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid profile field, scope, type or time range"})
		return nil
	}
	f := &profilingstore.Filter{
		StartTime: time.UnixMilli(from), EndTime: time.UnixMilli(to), Region: q.Get("region"), Hostname: q.Get("hostname"),
		Scope: scope, ContainerID: q.Get("container_id"), ProfileType: q.Get("type"), Limit: profilingstore.MaxValuesSize,
	}
	if f.ContainerID == "*" {
		f.ContainerID = ""
	}
	// Grafana refreshes dependent variables even when a parent is empty.
	// Missing matches must not turn into an unfiltered cluster query.
	if (field == "id" && f.ProfileType == "") || (field == "container_id" && scope == observation.ScopeTypeHost) ||
		(q.Has("region") && f.Region == "") || (q.Has("hostname") && f.Hostname == "") {
		c.JSON(http.StatusOK, []profileOption{})
		return nil
	}
	ctx := c.Request().Context()
	options := make(map[string]string)
	var windowErr, recordingErr error
	if f.ProfileType != profilequery.OnCPURecordingView {
		var values []string
		values, windowErr = o.windows.Values(ctx, f, field)
		for _, v := range values {
			text := v
			if field == "profile_type" {
				switch v {
				case profiling.ProfileTypeCpuSample:
					text = "OnCPU · Summary"
				case profiling.ProfileTypeOffCpuSample:
					text = "OffCPU · Summary"
				}
			}
			options[v] = text
		}
	}
	if o.recordings != nil && (f.ProfileType == "" || f.ProfileType == profilequery.OnCPURecordingView) {
		recordingErr = o.addRecordings(ctx, c.UserID, c.IsAdmin, field, f, options)
	}
	// A healthy source remains discoverable during an outage of the other.
	if err := errors.Join(windowErr, recordingErr); err != nil {
		log.WithError(err).Warn("list profiling options")
		if len(options) == 0 {
			c.JSON(http.StatusBadGateway, map[string]string{"message": "cannot list profiling options"})
			return nil
		}
	}
	rows := make([]profileOption, 0, len(options))
	for value, text := range options {
		if value != "" {
			rows = append(rows, profileOption{Text: text, Value: value})
		}
	}
	slices.SortFunc(rows, func(a, b profileOption) int { return strings.Compare(a.Text, b.Text) })
	if field == "id" && f.ProfileType == profilequery.OnCPURecordingView {
		slices.Reverse(rows)
	}
	c.JSON(http.StatusOK, rows)
	return nil
}

func (o profileOptions) addRecordings(ctx context.Context, userID string, admin bool, field string, f *profilingstore.Filter, options map[string]string) error {
	if userID == "" && !admin {
		return errors.New("missing recording owner")
	}
	return o.recordings.SearchOnCPU(ctx, f, func(batch []profilingstore.RecordingInfo) error {
		ids := make([]string, 0, len(batch))
		publications := make(map[string]*profilingstore.RecordingInfo, len(batch))
		for i := range batch {
			ids = append(ids, batch[i].TaskID)
			publications[batch[i].TaskID] = &batch[i]
		}
		page, err := o.jobs.ListPage(ctx, &job.Query{
			IDs: ids, UserID: userID, IsAdmin: admin, Kinds: []job.Kind{job.KindProfiling}, ContainerID: f.ContainerID, Limit: len(ids),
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
				options[profilequery.OnCPURecordingView] = "OnCPU · Recording"
			case "id":
				options[j.ID] = time.Unix(0, p.TimeRange.StartUnixNS).UTC().Format("2006-01-02 15:04:05Z") + " · " + j.ID
			}
		}
		return nil
	})
}
