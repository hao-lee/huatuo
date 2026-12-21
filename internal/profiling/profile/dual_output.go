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
	"errors"
	"fmt"
	"time"

	"github.com/ccfos/huatuo/internal/log"
	output "github.com/ccfos/huatuo/internal/profiling/formatter"
	"github.com/ccfos/huatuo/internal/profiling/pipeline"
	"github.com/ccfos/huatuo/internal/toolstream"
	"github.com/ccfos/huatuo/pkg/profiling"
)

// At 512 busy CPUs and 99 Hz, a 100 ms burst takes about 20 full batches.
// Both queues also inherit the per-batch hit, frame and text limits.
const dualQueueCapacity = 32

type recordingTask struct {
	collector   Collector[*pipeline.OnCPUBatch]
	frequencyHz int
	clock       *CaptureClock
}

// OnCPUWithRecording opts a single native capture into two independent
// publications. Ordinary OnCPU tasks retain blocking summary delivery.
func OnCPUWithRecording(c Collector[*pipeline.OnCPUBatch], frequencyHz int, clock *CaptureClock) Task {
	return &recordingTask{collector: c, frequencyHz: frequencyHz, clock: clock}
}

func (task *recordingTask) run(ctx context.Context, cfg RunConfig, meta *ProfilerMeta, timeout time.Duration) (returnErr error) {
	if cfg.OutputFormat != output.FormatRemoteStore || task.clock == nil {
		return errors.New("OnCPU recording requires remote-store and a capture clock")
	}
	defer task.clock.stopSampling()

	d := &dualOutput{task: task, id: cfg.ID, batches: make(chan *pipeline.OnCPUBatch, dualQueueCapacity)}
	// Dial the two services concurrently so their setup timeouts do not add.
	connected := make(chan struct{})
	go func() {
		d.client, d.recording.err = toolstream.NewClient(&toolstream.ClientOptions{
			SockPath: cfg.OutputDestination, ServiceName: profiling.RecordingServiceName,
			Version: profiling.RecordingServiceVersion, ToolName: meta.ToolName, TaskID: cfg.ID,
		})
		close(connected)
	}()

	d.formatter, d.summary.err = newFormatter(cfg, meta.ToolName)
	if d.summary.err == nil {
		defer func() { returnErr = errors.Join(returnErr, d.formatter.Close()) }()
		config := meta.pipelineConfig(cfg, d.formatter)
		d.summary.err = config.Validate()
		if d.summary.err == nil {
			d.pipe, d.summary.err = pipeline.NewBufferedOnCPUPipeline(config, dualQueueCapacity)
		}
	}
	<-connected
	if d.recording.err == nil {
		defer func() { returnErr = errors.Join(returnErr, d.client.Close()) }()
	}
	if d.summary.err != nil && d.recording.err != nil {
		return d.result()
	}

	err := runCollection(ctx, cfg, task.collector, d, timeout)
	if err != nil && d.summary.done == nil {
		return fmt.Errorf("task %s: collection did not start, neither output published: %w",
			cfg.ID, errors.Join(err, d.summary.err, d.recording.err))
	}
	return err
}

type dualOutput struct {
	task               *recordingTask
	id                 string
	summary, recording publication
	pipe               *pipeline.Pipeline[*pipeline.OnCPUBatch]
	formatter          output.Formatter
	client             *toolstream.Client
	batches            chan *pipeline.OnCPUBatch
}

// Only the consumer updates err after start. The producer signals rejection
// via cancel so blocked sends wake up and can never commit a partial stream.
type publication struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	done   chan struct{}
	err    error
}

func (p *publication) init(ctx context.Context) {
	p.ctx, p.cancel = context.WithCancelCause(ctx)
	p.done = make(chan struct{})
	if p.err != nil {
		p.cancel(p.err)
		close(p.done)
	}
}

func (d *dualOutput) start(ctx context.Context, cancel context.CancelCauseFunc) {
	d.summary.init(ctx)
	d.recording.init(ctx)
	if d.summary.err == nil {
		go func() {
			defer close(d.summary.done)
			err := d.pipe.Run(d.summary.ctx)
			if err == nil {
				err = d.formatter.Complete(d.summary.ctx)
			}
			if err != nil {
				d.summary.fail(err, &d.recording, cancel)
				d.pipe.Discard()
			}
		}()
	}
	if d.recording.err == nil {
		go func() {
			defer close(d.recording.done)
			if err := d.task.record(d.recording.ctx, d.client, d.id, d.batches); err != nil {
				d.recording.fail(err, &d.summary, cancel)
				for range d.batches {
				}
			}
		}()
	}
}

func (p *publication) fail(err error, other *publication, cancel context.CancelCauseFunc) {
	p.cancel(err)
	p.err = err
	if cause := context.Cause(p.ctx); !errors.Is(err, cause) {
		p.err = errors.Join(cause, err)
	}
	if other.ctx.Err() != nil {
		cancel(errors.New("both profiling outputs stopped"))
	}
}

func (d *dualOutput) enqueue(ctx context.Context, batch *pipeline.OnCPUBatch) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := batch.Validate(); err != nil {
		return err
	}
	if len(batch.Hits) > 0 && batch.FrequencyHz != d.task.frequencyHz {
		return fmt.Errorf("OnCPU frequency changed to %d Hz", batch.FrequencyHz)
	}

	if d.summary.ctx.Err() == nil && !d.pipe.TryEnqueueValidated(batch) {
		d.summary.cancel(errors.New("summary queue full"))
	}
	if d.recording.ctx.Err() == nil {
		select {
		case d.batches <- batch:
		default:
			d.recording.cancel(errors.New("recording queue full"))
		}
	}
	if d.summary.ctx.Err() != nil && d.recording.ctx.Err() != nil {
		return errors.New("no OnCPU output can accept batches")
	}
	return nil
}

func (d *dualOutput) finish(ctx context.Context, _ func() error) error {
	// Stop succeeded or the parent was canceled. Unblock both workers before
	// waiting for either one's commit acknowledgement.
	if d.pipe != nil {
		d.pipe.Close()
	}
	close(d.batches)
	<-d.summary.done
	<-d.recording.done
	d.summary.cancel(nil)
	d.recording.cancel(nil)
	return errors.Join(context.Cause(ctx), d.result())
}

func (d *dualOutput) result() error {
	if d.summary.err == nil && d.recording.err == nil {
		log.Infof("task %s: summary and recording confirmed", d.id)
		return nil
	}
	var summaryErr, recordingErr error
	if d.summary.err != nil {
		summaryErr = fmt.Errorf("summary: %w", d.summary.err)
	}
	if d.recording.err != nil {
		recordingErr = fmt.Errorf("recording: %w", d.recording.err)
	}
	return fmt.Errorf("task %s: summary %s, recording %s: %w", d.id,
		publicationStatus(d.summary.err), publicationStatus(d.recording.err),
		errors.Join(summaryErr, recordingErr))
}

func publicationStatus(err error) string {
	switch {
	case err == nil:
		return "confirmed"
	case errors.Is(err, toolstream.ErrCommitUnconfirmed):
		return "unconfirmed"
	default:
		return "failed"
	}
}
