// Package job runs the guardrail engine on Kafka with Postgres
// checkpoints, outputs and actions (docs/DESIGN.md §16).
//
// Exactly-once state: the engine's whole state and the Kafka offsets it
// covers are written in one Postgres statement. On start the job restores the
// state and resumes from those offsets, so events after the checkpoint are
// replayed exactly once into a state that has not seen them, and events
// before it are never read again. Outputs are upserts (replay-safe) and
// actions are idempotent (package actions).
package job

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/yluoc/experimentation_platform/guardrails/engine"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Topics.
const (
	ExposureTopic = "exposures.v1"
	MetricTopic   = "metrics.v1"
)

// Record is one Kafka record.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}

// Source delivers records from given start offsets.
type Source interface {
	Start(ctx context.Context, offsets map[string]int64) error
	Poll(ctx context.Context) ([]Record, error)
	Close()
}

// ConfigSource lists running experiments.
type ConfigSource interface {
	Load(ctx context.Context) ([]engine.Experiment, error)
}

// CheckpointStore persists (offsets, state) atomically.
type CheckpointStore interface {
	LoadCheckpoint(ctx context.Context, job string) (map[string]int64, []byte, bool, error)
	SaveCheckpoint(ctx context.Context, job string, offsets map[string]int64, state []byte) error
}

// Output receives closed windows and check results.
type Output interface {
	WriteWindows(ctx context.Context, ws []engine.Window) error
	WriteStatus(ctx context.Context, rs []engine.Result) error
}

// Handler acts on results (actions.Actuator).
type Handler interface {
	Handle(ctx context.Context, r engine.Result)
}

// Options are the loop's cadences.
type Options struct {
	Job             string        // checkpoint key, "guardrails"
	CheckpointEvery time.Duration // 5s
	EvalEvery       time.Duration // 1s
	ConfigEvery     time.Duration // 1s
	Log             *slog.Logger
}

// Stats is a snapshot for /metrics, safe to read from other goroutines.
type Stats struct {
	Counters        map[string]int64
	TrackedUnits    int
	PendingEvents   int
	Watermark       time.Time
	CheckpointBytes int
	CheckpointSecs  float64
	Results         []engine.Result
	DecodeErrors    int64
}

// Runner is the job loop.
type Runner struct {
	Engine  *engine.Engine
	Source  Source
	Config  ConfigSource
	Ckpt    CheckpointStore
	Out     Output
	Actions Handler
	Opts    Options

	offsets      map[string]int64
	decodeErrors int64
	mu           sync.Mutex
	stats        Stats
	// OnEvaluate, if set, is called after every evaluation (tests, bench).
	OnEvaluate func(rs []engine.Result)
}

func (r *Runner) defaults() {
	if r.Opts.Job == "" {
		r.Opts.Job = "guardrails"
	}
	if r.Opts.CheckpointEvery <= 0 {
		r.Opts.CheckpointEvery = 5 * time.Second
	}
	if r.Opts.EvalEvery <= 0 {
		r.Opts.EvalEvery = time.Second
	}
	if r.Opts.ConfigEvery <= 0 {
		r.Opts.ConfigEvery = time.Second
	}
	if r.Opts.Log == nil {
		r.Opts.Log = slog.Default()
	}
}

// Stats returns the latest snapshot.
func (r *Runner) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// Run restores the checkpoint and processes records until ctx ends (then it
// writes a final checkpoint) or the source fails (no final checkpoint: the
// next run resumes from the last one, as after a crash).
func (r *Runner) Run(ctx context.Context) error {
	r.defaults()
	offsets, state, ok, err := r.Ckpt.LoadCheckpoint(ctx, r.Opts.Job)
	if err != nil {
		return err
	}
	r.offsets = map[string]int64{}
	if ok {
		if err := r.Engine.Restore(state); err != nil {
			return err
		}
		for k, v := range offsets {
			r.offsets[k] = v
		}
		r.Opts.Log.Info("restored checkpoint", "bytes", len(state), "partitions", len(offsets),
			"watermark", r.Engine.Watermark())
	}
	if err := r.reloadConfig(ctx); err != nil {
		return err
	}
	if err := r.Source.Start(ctx, r.offsets); err != nil {
		return err
	}
	defer r.Source.Close()
	lastCkpt, lastEval, lastCfg := time.Now(), time.Time{}, time.Now()
	for {
		recs, err := r.Source.Poll(ctx)
		// Records already fetched are processed even when shutting down, so
		// the final checkpoint covers them.
		unknown := r.Engine.Counters()["exposures_unknown_experiment"]
		for _, rec := range recs {
			r.process(rec)
		}
		if ctx.Err() != nil {
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			return r.checkpoint(cctx)
		}
		if err != nil {
			return err
		}
		now := time.Now()
		// An exposure for an experiment we do not know yet: it was probably
		// just started, so reload now rather than at the next interval.
		fresh := r.Engine.Counters()["exposures_unknown_experiment"] > unknown && now.Sub(lastCfg) >= 200*time.Millisecond
		if fresh || now.Sub(lastCfg) >= r.Opts.ConfigEvery {
			lastCfg = now
			if err := r.reloadConfig(ctx); err != nil {
				r.Opts.Log.Warn("config reload failed; keeping the previous config", "err", err)
			}
		}
		if now.Sub(lastEval) >= r.Opts.EvalEvery {
			lastEval = now
			r.evaluate(ctx)
		}
		if now.Sub(lastCkpt) >= r.Opts.CheckpointEvery {
			lastCkpt = now
			if err := r.checkpoint(ctx); err != nil {
				r.Opts.Log.Error("checkpoint failed", "err", err)
			}
		}
	}
}

func (r *Runner) process(rec Record) {
	switch rec.Topic {
	case ExposureTopic:
		var ev abv1.ExposureEvent
		if err := proto.Unmarshal(rec.Value, &ev); err != nil {
			r.decodeErrors++
		} else {
			r.Engine.Exposure(&ev)
		}
	case MetricTopic:
		var ev abv1.MetricEvent
		if err := proto.Unmarshal(rec.Value, &ev); err != nil {
			r.decodeErrors++
		} else {
			r.Engine.Metric(&ev)
		}
	}
	r.offsets[TP(rec.Topic, rec.Partition)] = rec.Offset + 1
}

func (r *Runner) reloadConfig(ctx context.Context) error {
	exps, err := r.Config.Load(ctx)
	if err != nil {
		return err
	}
	r.Engine.SetConfig(exps)
	return nil
}

func (r *Runner) evaluate(ctx context.Context) {
	ws := r.Engine.Advance()
	if err := r.Out.WriteWindows(ctx, ws); err != nil && !errors.Is(err, context.Canceled) {
		r.Opts.Log.Error("write windows", "err", err)
	}
	rs := r.Engine.Evaluate()
	if err := r.Out.WriteStatus(ctx, rs); err != nil && !errors.Is(err, context.Canceled) {
		r.Opts.Log.Error("write status", "err", err)
	}
	for _, res := range rs {
		r.Actions.Handle(ctx, res)
	}
	if r.OnEvaluate != nil {
		r.OnEvaluate(rs)
	}
	c := make(map[string]int64, len(r.Engine.Counters()))
	for k, v := range r.Engine.Counters() {
		c[k] = v
	}
	r.mu.Lock()
	r.stats.Counters, r.stats.Results = c, rs
	r.stats.TrackedUnits, r.stats.PendingEvents = r.Engine.TrackedUnits(), r.Engine.PendingEvents()
	r.stats.Watermark, r.stats.DecodeErrors = r.Engine.Watermark(), r.decodeErrors
	r.mu.Unlock()
}

func (r *Runner) checkpoint(ctx context.Context) error {
	start := time.Now()
	st, err := r.Engine.Marshal()
	if err != nil {
		return err
	}
	if err := r.Ckpt.SaveCheckpoint(ctx, r.Opts.Job, r.offsets, st); err != nil {
		return err
	}
	r.mu.Lock()
	r.stats.CheckpointBytes, r.stats.CheckpointSecs = len(st), time.Since(start).Seconds()
	r.mu.Unlock()
	return nil
}
