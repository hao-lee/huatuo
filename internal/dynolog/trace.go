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

package dynolog

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"time"
)

// TraceRequest configures one time-based Kineto trace for an explicit PID.
type TraceRequest struct {
	PID      int32
	Duration time.Duration
	// LogFile is an absolute .json path in the workload's mount namespace.
	// Kineto adds the workload's PID to the filename.
	LogFile string
}

// TraceResult describes process matching and configuration queued by Dynolog.
type TraceResult struct {
	MatchedPIDs   []int32
	TriggeredPIDs []int32
	BusyProcesses int
}

// TriggerTrace queues an activity trace for at most one matching process.
// Kineto polls for the configuration and writes the trace asynchronously.
func (c *Client) TriggerTrace(ctx context.Context, request TraceRequest) (TraceResult, error) {
	if request.PID <= 0 {
		return TraceResult{}, errors.New("dynolog trace: a positive PID is required")
	}
	durationMS := request.Duration.Milliseconds()
	if durationMS <= 0 || durationMS > math.MaxInt32 || request.Duration%time.Millisecond != 0 {
		return TraceResult{}, errors.New("dynolog trace: duration must be a positive int32 number of milliseconds")
	}
	if !filepath.IsAbs(request.LogFile) || filepath.Ext(request.LogFile) != ".json" || strings.ContainsAny(request.LogFile, "\x00\r\n") {
		return TraceResult{}, errors.New("dynolog trace: log file must be an absolute .json path on one line")
	}

	rpc := struct {
		rpcRequest
		Config       string  `json:"config"`
		JobID        int32   `json:"job_id"`
		PIDs         []int32 `json:"pids"`
		ProcessLimit int32   `json:"process_limit"`
	}{
		rpcRequest: rpcRequest{Function: "setKinetOnDemandRequest"},
		Config: fmt.Sprintf("ACTIVITIES_LOG_FILE=%s\nPROFILE_START_TIME=0\nACTIVITIES_DURATION_MSECS=%d",
			request.LogFile, durationMS),
		PIDs:         []int32{request.PID},
		ProcessLimit: 1,
	}
	var response struct {
		Status        string  `json:"status"`
		MatchedPIDs   []int32 `json:"processesMatched"`
		TriggeredPIDs []int32 `json:"activityProfilersTriggered"`
		BusyProcesses *int    `json:"activityProfilersBusy"`
	}
	if err := c.call(ctx, rpc.Function, rpc, &response); err != nil {
		return TraceResult{}, err
	}
	if response.Status != "" {
		return TraceResult{}, fmt.Errorf("dynolog trace: daemon rejected request: %s", response.Status)
	}
	if response.MatchedPIDs == nil || response.TriggeredPIDs == nil || response.BusyProcesses == nil {
		return TraceResult{}, errors.New("dynolog trace: incomplete response from daemon")
	}
	return TraceResult{
		MatchedPIDs:   response.MatchedPIDs,
		TriggeredPIDs: response.TriggeredPIDs,
		BusyProcesses: *response.BusyProcesses,
	}, nil
}
