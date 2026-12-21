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

package profile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"

	"github.com/ccfos/huatuo/internal/profiling/perfetto/oncpu"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/internal/toolstream"
	"github.com/ccfos/huatuo/pkg/profiling"
)

// recordingWriter coalesces small batches and splits large ones. Frame
// boundaries have no meaning in the trace file. Only the body is hashed.
type recordingWriter struct {
	ctx     context.Context
	client  *toolstream.Client
	pending []byte
	digest  hash.Hash
	total   int64
}

func (w *recordingWriter) Write(data []byte) (int, error) {
	written := 0
	for len(data) > 0 {
		n := min(len(data), cap(w.pending)-len(w.pending))
		w.pending = append(w.pending, data[:n]...)
		written += n
		data = data[n:]
		if len(w.pending) == cap(w.pending) {
			if err := w.flush(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

func (w *recordingWriter) flush() error {
	if len(w.pending) == 0 {
		return nil
	}
	if err := w.client.SendBytes(w.ctx, w.pending, toolstream.SendOptions{}); err != nil {
		return fmt.Errorf("send recording at byte %d: %w", w.total, err)
	}
	_, _ = w.digest.Write(w.pending)
	w.total += int64(len(w.pending))
	w.pending = w.pending[:0]
	return nil
}

func (task *recordingTask) record(ctx context.Context, client *toolstream.Client, taskID string, batches <-chan *pipeline.OnCPUBatch) error {
	meta, err := recordingIdentity(taskID)
	if err != nil {
		return fmt.Errorf("read recording identity: %w", err)
	}
	w := &recordingWriter{
		ctx: ctx, client: client, digest: sha256.New(),
		pending: make([]byte, 0, profiling.MaxRecordingFrameBytes),
	}
	encoder, err := oncpu.NewEncoder(w, task.frequencyHz)
	if err != nil {
		return err
	}

consume:
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case batch, ok := <-batches:
			if err := context.Cause(ctx); err != nil {
				return err
			}
			if !ok {
				break consume
			}
			if err := encoder.WriteBatch(batch); err != nil {
				return fmt.Errorf("encode OnCPU batch: %w", err)
			}
		}
	}

	clock := task.clock
	if err := errors.Join(clock.startErr, clock.endErr); err != nil {
		return fmt.Errorf("read capture bounds: %w", err)
	}
	if clock.end == 0 {
		return errors.New("missing OnCPU capture end")
	}
	meta.StartNS, meta.EndNS, meta.Clocks = clock.start, clock.end, clock.clocks
	if err := encoder.Finish(meta); err != nil {
		return fmt.Errorf("finish recording: %w", err)
	}
	if err := w.flush(); err != nil {
		return err
	}
	commit := profiling.RecordingCommit{TotalBytes: w.total, SHA256: hex.EncodeToString(w.digest.Sum(nil))}
	return client.Send(ctx, commit, toolstream.SendOptions{End: true, Commit: true})
}
