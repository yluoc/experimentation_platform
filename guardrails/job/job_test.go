package job

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/yluoc/experimentation_platform/guardrails/engine"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

var t0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

// memLog is an in-memory partitioned log standing in for Kafka.
type memLog struct {
	mu        sync.Mutex
	parts     map[string][]Record // "topic/p" -> records with offsets 0..n-1
	ts        map[string][]int64  // event time of each record
	pos       map[string]int64
	failAfter int // Poll returns an error after this many polls (a crash); 0 = never
	polls     int
	delivered int
	// ck, if set: a crash only happens at least two non-empty polls after
	// the last checkpoint, so some records are always re-delivered.
	ck        *memCkpt
	lastSaves int
	sinceSave int
}

var errCrash = errors.New("simulated crash")

func (m *memLog) Start(_ context.Context, offsets map[string]int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pos = map[string]int64{}
	for k := range m.parts {
		m.pos[k] = offsets[k]
	}
	m.polls = 0
	return nil
}

func (m *memLog) Poll(ctx context.Context) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.polls++
	if m.ck != nil {
		m.ck.mu.Lock()
		if m.ck.saves != m.lastSaves {
			m.lastSaves, m.sinceSave = m.ck.saves, 0
		}
		m.ck.mu.Unlock()
	}
	if m.failAfter > 0 && ((m.polls > m.failAfter && (m.ck == nil || (m.lastSaves > 0 && m.sinceSave >= 2))) || m.drainedLocked()) {
		return nil, errCrash
	}
	time.Sleep(time.Millisecond)
	// Up to 20 records in event-time order across partitions, like a
	// consumer without lag. (With a partition lagging by more than the
	// watermark, late drops would depend on timing in any run, replay or not.)
	var out []Record
	for len(out) < 20 {
		best := ""
		for k, rs := range m.parts {
			if p := m.pos[k]; p < int64(len(rs)) && (best == "" || m.ts[k][p] < m.ts[best][m.pos[best]] ||
				(m.ts[k][p] == m.ts[best][m.pos[best]] && k < best)) {
				best = k
			}
		}
		if best == "" {
			break
		}
		out = append(out, m.parts[best][m.pos[best]])
		m.pos[best]++
	}
	m.delivered += len(out)
	if len(out) > 0 {
		m.sinceSave++
	}
	if len(out) == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	return out, nil
}

func (m *memLog) Close() {}

func (m *memLog) drained() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.drainedLocked()
}

func (m *memLog) drainedLocked() bool {
	for k, rs := range m.parts {
		if m.pos[k] < int64(len(rs)) {
			return false
		}
	}
	return true
}

type memCkpt struct {
	mu      sync.Mutex
	offsets map[string]int64
	state   []byte
	saves   int
}

func (c *memCkpt) LoadCheckpoint(context.Context, string) (map[string]int64, []byte, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == nil {
		return nil, nil, false, nil
	}
	o := map[string]int64{}
	for k, v := range c.offsets {
		o[k] = v
	}
	return o, append([]byte(nil), c.state...), true, nil
}

func (c *memCkpt) SaveCheckpoint(_ context.Context, _ string, o map[string]int64, st []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offsets = map[string]int64{}
	for k, v := range o {
		c.offsets[k] = v
	}
	c.state = append([]byte(nil), st...)
	c.saves++
	return nil
}

type cfg struct{}

func (cfg) Load(context.Context) ([]engine.Experiment, error) {
	return []engine.Experiment{{ID: 1, Key: "exp", Start: t0, Variants: []engine.Variant{
		{Key: "control", Weight: 0.5, Control: true}, {Key: "treatment", Weight: 0.5}}}}, nil
}

type nop struct{}

func (nop) WriteWindows(context.Context, []engine.Window) error { return nil }
func (nop) WriteStatus(context.Context, []engine.Result) error  { return nil }
func (nop) Handle(context.Context, engine.Result)               {}

func makeLog(t *testing.T, n int) *memLog {
	t.Helper()
	r := rand.New(rand.NewPCG(9, 9))
	m := &memLog{parts: map[string][]Record{}, ts: map[string][]int64{}}
	var now int64
	// Like the real topics: keyed (partitioned) by unit, and a unit's variant is sticky.
	add := func(topic string, unit int, msg proto.Message) {
		p := int32(unit % 3)
		k := TP(topic, p)
		b, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		m.parts[k] = append(m.parts[k], Record{Topic: topic, Partition: p, Offset: int64(len(m.parts[k])), Value: b})
		m.ts[k] = append(m.ts[k], now)
	}
	for i := range n {
		now = int64(i)
		ts := timestamppb.New(t0.Add(time.Duration(i) * 50 * time.Millisecond))
		ui := r.IntN(n / 4)
		u := fmt.Sprintf("u%d", ui)
		v := []string{"control", "treatment"}[ui%2]
		i := ui
		add(ExposureTopic, i, &abv1.ExposureEvent{UnitId: u, ExperimentId: 1, Variant: v, Ts: ts})
		tag := []*abv1.Assignment{{ExperimentId: 1, Variant: v}}
		if i%5 == 0 {
			tag = nil // untagged: goes through the join
		}
		add(MetricTopic, i, &abv1.MetricEvent{UnitId: u, MetricName: "request", Value: 1, Ts: ts, Assignments: tag})
		if r.Float64() < 0.05 {
			add(MetricTopic, i, &abv1.MetricEvent{UnitId: u, MetricName: "error", Value: 1, Ts: ts, Assignments: tag})
		}
		add(MetricTopic, i, &abv1.MetricEvent{UnitId: u, MetricName: "latency_ms", Value: 20 + r.Float64()*100, Ts: ts, Assignments: tag})
	}
	add(ExposureTopic, 0, &abv1.ExposureEvent{UnitId: "x", ExperimentId: 1, Variant: "control", Ts: timestamppb.New(t0)})
	return m
}

func runner(src Source, ck CheckpointStore) *Runner {
	return &Runner{Engine: engine.New(engine.DefaultOptions()), Source: src, Config: cfg{}, Ckpt: ck, Out: nop{}, Actions: nop{},
		Opts: Options{CheckpointEvery: 10 * time.Millisecond, EvalEvery: 2 * time.Millisecond,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil))}}
}

// runUntilDrained runs the job until the log is drained, then stops it
// gracefully (final checkpoint).
func runUntilDrained(t *testing.T, m *memLog, ck *memCkpt) *Runner {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := runner(m, ck)
	m.mu.Lock()
	m.pos = map[string]int64{} // not drained until the new run has started and read the log
	m.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	for !m.drained() {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return r
}

// TestRestartDoesNotDoubleCount crashes the job several times at random
// points (no final checkpoint, so everything after the last checkpoint is
// re-delivered) and checks that the final state equals one clean pass.
func TestRestartDoesNotDoubleCount(t *testing.T) {
	ref := makeLog(t, 4000)
	clean := runUntilDrained(t, ref, &memCkpt{})
	want := clean.Engine.Cumulative(1)
	if want["control"].Requests == 0 || want["treatment"].Errors == 0 {
		t.Fatalf("bad reference %+v", want)
	}

	m := makeLog(t, 4000)
	ck := &memCkpt{}
	m.ck = ck
	rnd := rand.New(rand.NewPCG(1, 2))
	crashes := 0
	for !m.drained() && crashes < 50 {
		m.failAfter = 3 + rnd.IntN(30)
		err := runner(m, ck).Run(context.Background())
		if !errors.Is(err, errCrash) {
			t.Fatalf("run: %v", err)
		}
		crashes++
	}
	m.failAfter, m.ck = 0, nil
	final := runUntilDrained(t, m, ck)
	got := final.Engine.Cumulative(1)
	total := 0
	for _, rs := range m.parts {
		total += len(rs)
	}
	if m.delivered <= total {
		t.Fatalf("no record was re-delivered (%d delivered, %d in the log): the test did not exercise replay", m.delivered, total)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("after %d crashes (%d deliveries for %d records):\n got %+v\nwant %+v\ncounters %v vs %v", crashes, m.delivered, total, got, want, final.Engine.Counters(), clean.Engine.Counters())
	}
	t.Logf("%d crashes, %d records delivered for %d in the log; final counts equal a clean pass", crashes, m.delivered, total)
}

// TestNoCheckpointWouldDoubleCount shows what the checkpoint protects
// against: restoring the state but resuming from older offsets counts the
// replayed events twice.
func TestNoCheckpointWouldDoubleCount(t *testing.T) {
	m := makeLog(t, 500)
	ck := &memCkpt{}
	first := runUntilDrained(t, m, ck)
	ck.offsets = map[string]int64{} // offsets lost, state kept
	second := runUntilDrained(t, m, ck)
	if second.Engine.Cumulative(1)["control"].Requests <= first.Engine.Cumulative(1)["control"].Requests {
		t.Fatal("expected double counting without offsets")
	}
}
