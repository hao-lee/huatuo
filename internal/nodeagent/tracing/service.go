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

// Package tracing implements the Node on-demand tracing service boundary.
package tracing

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/ccfos/huatuo/internal/nodeagent/operation"
	"github.com/ccfos/huatuo/pkg/observation"
	tracingdomain "github.com/ccfos/huatuo/pkg/tracing"
)

var (
	// ErrInvalidRequest indicates that tracing parameters are inconsistent.
	ErrInvalidRequest = errors.New("node tracing: invalid request")
	// ErrNotImplemented indicates that the tracing executor is unavailable.
	ErrNotImplemented = errors.New("node tracing: service not implemented")
	// ErrPyTorchNotConfigured indicates PyTorch tracing is disabled on the node.
	ErrPyTorchNotConfigured = errors.New("PyTorch tracing requires Operations.PyTorchTraceOutputDir")
)

// StartRequest contains one on-demand tracing request.
type StartRequest struct {
	RequestID   string
	Duration    time.Duration
	Scope       observation.Scope
	ContainerID string
	Spec        tracingdomain.Spec
	PID         int32
}

// Service validates tracing requests and starts supported Node operations.
type Service struct {
	manager               *operation.Manager
	pytorchTraceOutputDir string
}

// NewService constructs the tracing protocol service.
func NewService(manager *operation.Manager, pytorchTraceOutputDir string) (*Service, error) {
	if manager == nil {
		return nil, errors.New("create node tracing service: operation manager is required")
	}
	return &Service{manager: manager, pytorchTraceOutputDir: pytorchTraceOutputDir}, nil
}

// Start validates the request before registering an available executor.
func (s *Service) Start(
	_ context.Context,
	request *StartRequest,
) (operationSnapshot *operation.Operation, created bool, err error) {
	if err := validateRequest(request); err != nil {
		return nil, false, err
	}
	if existing, err := s.manager.GetByID(request.RequestID); err == nil {
		if existing.Kind == operation.KindTracing {
			return existing, false, nil
		}
		return nil, false, operation.ErrRequestIDConflict
	} else if !errors.Is(err, operation.ErrNotFound) {
		return nil, false, err
	}
	if request.Spec.Type != typePyTorch {
		return nil, false, ErrNotImplemented
	}
	if s.pytorchTraceOutputDir == "" {
		return nil, false, ErrPyTorchNotConfigured
	}
	return s.manager.Start(operation.StartRequest{
		RequestID: request.RequestID,
		Kind:      operation.KindTracing,
		Executor: &pytorchExecutor{
			pid:        request.PID,
			duration:   request.Duration,
			outputPath: filepath.Join(s.pytorchTraceOutputDir, request.RequestID+".json"),
		},
	})
}

func validateRequest(request *StartRequest) error {
	if request == nil {
		return fmt.Errorf("%w: request is required", ErrInvalidRequest)
	}
	if err := observation.ValidateScope(request.Scope, request.ContainerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	if request.Spec.Type == typePyTorch {
		return validatePyTorchRequest(request)
	}
	if request.PID != 0 {
		return fmt.Errorf("%w: PID is only supported for PyTorch tracing", ErrInvalidRequest)
	}
	if err := request.Spec.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	if !tracingdomain.SupportsScope(request.Spec.Type, request.Scope) {
		return fmt.Errorf(
			"%w: scope %q is not supported for type %q",
			ErrInvalidRequest,
			request.Scope,
			request.Spec.Type,
		)
	}
	return nil
}
