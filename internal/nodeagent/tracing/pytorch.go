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

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/prometheus/procfs"
	"golang.org/x/sys/unix"

	"github.com/ccfos/huatuo/internal/dynolog"
	"github.com/ccfos/huatuo/internal/log"
	"github.com/ccfos/huatuo/internal/nodeagent/operation"
	"github.com/ccfos/huatuo/pkg/observation"
	tracingdomain "github.com/ccfos/huatuo/pkg/tracing"
)

const (
	// PyTorch is a Node-only tracing type until Apiserver can target a PID.
	typePyTorch           tracingdomain.Type = "pytorch"
	kinetoExportAllowance                    = 30 * time.Second
	tracePollInterval                        = 100 * time.Millisecond
)

var pytorchRequestID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type pytorchExecutor struct {
	pid        int32
	duration   time.Duration
	outputPath string

	stagingDir string
	traceFile  *os.File
	waitCtx    context.Context
	cancelWait context.CancelFunc
}

func validatePyTorchRequest(request *StartRequest) error {
	switch {
	case request.Scope != observation.ScopeTypeHost:
		return fmt.Errorf("%w: PyTorch tracing requires host scope", ErrInvalidRequest)
	case request.PID <= 0:
		return fmt.Errorf("%w: PyTorch tracing requires a positive worker PID", ErrInvalidRequest)
	case request.Duration < time.Second || request.Duration%time.Second != 0 || request.Duration.Milliseconds() > math.MaxInt32:
		return fmt.Errorf("%w: PyTorch trace duration is outside the supported range", ErrInvalidRequest)
	case !pytorchRequestID.MatchString(request.RequestID):
		return fmt.Errorf("%w: PyTorch request ID must contain 1–128 ASCII letters, digits, hyphens, or underscores", ErrInvalidRequest)
	default:
		return nil
	}
}

func (e *pytorchExecutor) Start(ctx context.Context) (err error) {
	outputDir := filepath.Dir(e.outputPath)
	var outputDirStat unix.Stat_t
	if err := unix.Stat(outputDir, &outputDirStat); err != nil {
		return fmt.Errorf("check PyTorch trace output directory: %w", err)
	}
	if outputDirStat.Mode&unix.S_IFMT != unix.S_IFDIR || outputDirStat.Mode&0o022 != 0 || outputDirStat.Uid != uint32(os.Geteuid()) {
		return errors.New("PyTorch trace output directory must be owned and writable only by the node agent user")
	}
	if _, err := os.Lstat(e.outputPath); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return errors.New("a PyTorch trace already exists for this request ID")
		}
		return fmt.Errorf("check PyTorch trace output path: %w", err)
	}
	uid, err := workerFileUID(e.pid)
	if err != nil {
		return err
	}
	e.stagingDir, err = os.MkdirTemp(outputDir, ".kineto-")
	if err != nil {
		return fmt.Errorf("create PyTorch trace staging directory: %w", err)
	}
	defer func() {
		if err != nil {
			e.removeStagingDir()
		}
	}()
	if uid != os.Geteuid() {
		if err := os.Chown(e.stagingDir, uid, -1); err != nil {
			return fmt.Errorf("give PyTorch worker access to its staging directory: %w", err)
		}
	}
	result, err := dynolog.NewClient("").TriggerTrace(ctx, dynolog.TraceRequest{
		PID:      e.pid,
		Duration: e.duration,
		LogFile:  filepath.Join(e.stagingDir, "trace.json"),
	})
	if err != nil {
		return fmt.Errorf("queue PyTorch trace: %w", err)
	}
	if len(result.TriggeredPIDs) != 1 || result.TriggeredPIDs[0] != e.pid {
		return fmt.Errorf("Dynolog did not queue a trace for worker PID %d (matched %v, queued %v, busy %d)",
			e.pid, result.MatchedPIDs, result.TriggeredPIDs, result.BusyProcesses)
	}
	// The operation manager cancels the launch context after Start returns.
	e.waitCtx, e.cancelWait = context.WithTimeout(context.Background(), e.duration+kinetoExportAllowance)
	return nil
}

func (e *pytorchExecutor) Wait() error {
	// Kineto writes to a temporary file and renames it to this path after export.
	path := filepath.Join(e.stagingDir, fmt.Sprintf("trace_%d.json", e.pid))
	ticker := time.NewTicker(tracePollInterval)
	defer ticker.Stop()
	for {
		// The workload owns the staging directory. Reject symlinks and keep
		// the opened descriptor through publication to avoid path races.
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if err == nil {
			e.traceFile = os.NewFile(uintptr(fd), path)
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("open exported PyTorch trace: %w", err)
		}
		select {
		case <-e.waitCtx.Done():
			return fmt.Errorf("wait for PyTorch trace: %w", e.waitCtx.Err())
		case <-ticker.C:
		}
	}
}

func (e *pytorchExecutor) Stop(context.Context) error {
	// Dynolog has no cancel RPC. Cancel the local wait and discard the export.
	e.cancelWait()
	return nil
}

func (e *pytorchExecutor) Finalize(ctx context.Context, mode operation.FinalizeMode) error {
	defer e.cancelWait()
	defer e.removeStagingDir()
	if e.traceFile != nil {
		defer func() { _ = e.traceFile.Close() }()
	}
	if mode == operation.FinalizeDiscard {
		return nil
	}
	info, err := e.traceFile.Stat()
	if err != nil {
		return fmt.Errorf("inspect exported PyTorch trace: %w", err)
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return errors.New("exported PyTorch trace must be a nonempty regular file")
	}
	staged, err := os.CreateTemp(filepath.Dir(e.outputPath), ".pytorch-")
	if err != nil {
		return fmt.Errorf("create pending PyTorch result: %w", err)
	}
	defer func() { _ = os.Remove(staged.Name()) }()
	_, copyErr := io.CopyN(staged, e.traceFile, info.Size())
	if err := errors.Join(copyErr, staged.Close(), ctx.Err()); err != nil {
		return fmt.Errorf("copy exported PyTorch trace: %w", err)
	}
	// Link publishes a node-owned file atomically and preserves any older result.
	if err := os.Link(staged.Name(), e.outputPath); err != nil {
		return fmt.Errorf("publish PyTorch trace: %w", err)
	}
	return nil
}

func (e *pytorchExecutor) removeStagingDir() {
	if err := os.RemoveAll(e.stagingDir); err != nil {
		log.WithError(err).WithField("directory", e.stagingDir).Warn("remove PyTorch trace staging directory")
	}
}

func workerFileUID(pid int32) (int, error) {
	nodePIDNamespace, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		return 0, fmt.Errorf("read node PID namespace: %w", err)
	}
	workerPIDNamespace, err := os.Readlink(fmt.Sprintf("/proc/%d/ns/pid", pid))
	if err != nil {
		return 0, fmt.Errorf("read PyTorch worker PID namespace: %w", err)
	}
	if workerPIDNamespace != nodePIDNamespace {
		return 0, errors.New("PyTorch worker must share the node PID namespace")
	}
	worker, err := procfs.NewProc(int(pid))
	if err != nil {
		return 0, fmt.Errorf("find PyTorch worker: %w", err)
	}
	status, err := worker.NewStatus()
	if err != nil {
		return 0, fmt.Errorf("read PyTorch worker status: %w", err)
	}
	return int(status.UIDs[3]), nil
}
