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

package aggregation

import (
	"github.com/ccfos/huatuo/internal/profiling/oncpu"
	"github.com/ccfos/huatuo/pkg/types"
)

// Sample contains root-to-leaf frames and normalized labels. Value is already
// expressed in the unit selected by the pipeline's fixed ProfileType.
type Sample struct {
	UserFrames   []types.ProfileFrame
	KernelFrames []types.ProfileFrame
	Labels       []types.ProfileLabel
	Value        int64
}

// OnCPUSample preserves the window's label order and frame boundaries.
// Time and TID identify individual hits but do not split a stack.
func OnCPUSample(hit *oncpu.Hit, weightNS int64) Sample {
	return Sample{
		UserFrames:   hit.UserFrames,
		KernelFrames: hit.KernelFrames,
		Value:        weightNS,
		Labels: []types.ProfileLabel{
			types.ProfileStringLabel(types.ProfileLabelComm, hit.Comm),
			types.ProfileCPULabel(hit.CPU),
			types.ProfilePIDLabel(hit.PID),
		},
	}
}
