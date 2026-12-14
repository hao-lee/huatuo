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

package tracing

import "errors"

// Spec contains stable on-demand tracing service parameters.
type Spec struct {
	Type Type  `json:"type"`
	PID  int32 `json:"pid,omitempty"`
}

// Validate checks the tracing type and its worker selection.
func (s Spec) Validate() error {
	if _, err := ParseType(string(s.Type)); err != nil {
		return err
	}
	if s.Type == TypePyTorch {
		if s.PID <= 0 {
			return errors.New("PyTorch tracing requires a positive worker PID")
		}
	} else if s.PID != 0 {
		return errors.New("PID is only supported for PyTorch tracing")
	}
	return nil
}
