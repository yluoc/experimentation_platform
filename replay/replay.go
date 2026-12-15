// Package replay plays an adapted dataset (package eventline's lines in
// event-time order) into Kafka, paced and resumable, or straight into the
// sink's Parquet layout (docs/DESIGN.md §17, DECISIONS.md D61).
package replay

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yluoc/experimentation_platform/sink/eventline"
)

// Producer is the part of *kgo.Client replay uses.
type Producer interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
	Flush(ctx context.Context) error
}

// Pace limits the replay speed. Zero values mean "as fast as possible".
type Pace struct {
	Rate    float64 // events per second
	Speedup float64 // event time runs this many times faster than wall time
}

// Checkpoint is the resume point: every line up to and including Line has
// been acknowledged by Kafka.
type Checkpoint struct {
	Input   string `json:"input"`
	Size    int64  `json:"size"`     // input file size, to refuse a different file
	FirstID string `json:"first_id"` // event id of line 1, same reason
	Line    int    `json:"line"`
	Done    bool   `json:"done"`
}

// Options of a Kafka replay.
type Options struct {
	Input           string
	CheckpointPath  string // "" = Input + ".ckpt"
	CheckpointEvery int    // lines between checkpoints (default 50,000)
	Pace            Pace
	Restart         bool // ignore an existing checkpoint
	Now             func() time.Time
	Sleep           func(time.Duration)
}

// Summary is printed as JSON by the command.
type Summary struct {
	Mode        string           `json:"mode"`
	Input       string           `json:"input"`
	Events      map[string]int64 `json:"events"`
	ResumedFrom int              `json:"resumed_from_line"`
	Seconds     float64          `json:"seconds"`
	PerSecond   float64          `json:"events_per_second"`
	Files       int              `json:"files,omitempty"`
}

func eventID(e *eventline.Event) string {
	type ider interface{ GetEventId() string }
	if m, ok := e.Msg.(ider); ok {
		return m.GetEventId()
	}
	return ""
}

func readCheckpoint(path string) (Checkpoint, bool, error) {
	b, err := os.ReadFile(path) //nolint:gosec // operator-chosen path
	if errors.Is(err, os.ErrNotExist) {
		return Checkpoint{}, false, nil
	}
	if err != nil {
		return Checkpoint{}, false, err
	}
	var c Checkpoint
	return c, true, json.Unmarshal(b, &c)
}

func writeCheckpoint(path string, c Checkpoint) error {
	b, _ := json.Marshal(c)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func firstID(path string) (string, int64, error) {
	f, err := os.Open(path) //nolint:gosec // operator-chosen path
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	id := ""
	err = eventline.Read(bufio.NewReader(f), func(_ int, e *eventline.Event) error {
		id = eventID(e)
		return errStop
	})
	if err != nil && !errors.Is(err, errStop) {
		return "", 0, err
	}
	return id, st.Size(), nil
}

var errStop = errors.New("stop")

// Kafka replays opts.Input into Kafka through p.
//
// Delivery is at least once: every CheckpointEvery lines it waits for every
// record to be acknowledged (Flush) and then records the line number. After
// a crash it resumes after the last checkpoint, so up to CheckpointEvery
// events can be produced twice; their event ids are the same (the adapters
// derive them deterministically) and the analysis dedupes by event id (D24).
func Kafka(ctx context.Context, p Producer, opts Options) (Summary, error) {
	if opts.CheckpointPath == "" {
		opts.CheckpointPath = opts.Input + ".ckpt"
	}
	if opts.CheckpointEvery <= 0 {
		opts.CheckpointEvery = 50_000
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Sleep == nil {
		opts.Sleep = time.Sleep
	}
	id, size, err := firstID(opts.Input)
	if err != nil {
		return Summary{}, err
	}
	cp := Checkpoint{Input: opts.Input, Size: size, FirstID: id}
	if old, ok, err := readCheckpoint(opts.CheckpointPath); err != nil {
		return Summary{}, err
	} else if ok && !opts.Restart {
		if old.Size != size || old.FirstID != id {
			return Summary{}, fmt.Errorf("checkpoint %s is for a different input; use -restart", opts.CheckpointPath)
		}
		cp = old
	}
	s := Summary{Mode: "kafka", Input: opts.Input, Events: map[string]int64{}, ResumedFrom: cp.Line}
	if cp.Done {
		return s, nil
	}
	f, err := os.Open(opts.Input)
	if err != nil {
		return s, err
	}
	defer func() { _ = f.Close() }()

	var failed atomic.Int64
	var firstErr atomic.Value
	promise := func(_ *kgo.Record, err error) {
		if err != nil {
			failed.Add(1)
			firstErr.CompareAndSwap(nil, err)
		}
	}
	commit := func(line int) error {
		if err := p.Flush(ctx); err != nil {
			return err
		}
		if n := failed.Load(); n > 0 {
			return fmt.Errorf("%d records failed to produce, first: %v", n, firstErr.Load())
		}
		cp.Line = line
		return writeCheckpoint(opts.CheckpointPath, cp)
	}

	start := opts.Now()
	var t0 time.Time // event time of the first replayed event
	sent := 0
	last := cp.Line
	err = eventline.Read(bufio.NewReaderSize(f, 1<<20), func(n int, e *eventline.Event) error {
		if n <= cp.Line {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Pacing: the later of the rate and the event-time schedule.
		var due time.Duration
		if opts.Pace.Rate > 0 {
			due = time.Duration(float64(sent) / opts.Pace.Rate * float64(time.Second))
		}
		if opts.Pace.Speedup > 0 {
			if t0.IsZero() {
				t0 = e.Arrival
			}
			if d := time.Duration(float64(e.Arrival.Sub(t0)) / opts.Pace.Speedup); d > due {
				due = d
			}
		}
		if wait := due - opts.Now().Sub(start); wait > time.Millisecond {
			opts.Sleep(wait)
		}
		r, err := e.Record()
		if err != nil {
			return err
		}
		p.Produce(ctx, r, promise)
		s.Events[e.Topic]++
		sent++
		last = n
		if n%opts.CheckpointEvery == 0 {
			return commit(n)
		}
		return nil
	})
	if err != nil {
		return s, err
	}
	if err := commit(last); err != nil {
		return s, err
	}
	cp.Done = true
	if err := writeCheckpoint(opts.CheckpointPath, cp); err != nil {
		return s, err
	}
	s.finish(start, opts.Now())
	return s, nil
}

func (s *Summary) finish(start, end time.Time) {
	s.Seconds = end.Sub(start).Seconds()
	var total int64
	for _, n := range s.Events {
		total += n
	}
	if s.Seconds > 0 {
		s.PerSecond = float64(total) / s.Seconds
	}
}

// Parquet writes the input straight into the sink's layout (no Kafka).
func Parquet(input string, w *eventline.ParquetWriter) (Summary, error) {
	f, err := os.Open(input) //nolint:gosec // operator-chosen path
	if err != nil {
		return Summary{}, err
	}
	defer func() { _ = f.Close() }()
	start := time.Now()
	err = eventline.Read(bufio.NewReaderSize(f, 1<<20), func(_ int, e *eventline.Event) error { return w.Add(e) })
	if err == nil {
		err = w.Close()
	}
	s := Summary{Mode: "parquet", Input: input, Events: w.Events, Files: w.Files}
	s.finish(start, time.Now())
	return s, err
}
