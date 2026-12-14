package exposure

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// fakeSink is the in-memory producer used by tests.
type fakeSink struct {
	mu      sync.Mutex
	events  []*abv1.ExposureEvent
	batches []int
	block   chan struct{} // if non-nil, Send waits on it
	fail    bool
}

func (f *fakeSink) Send(ctx context.Context, evs []*abv1.ExposureEvent) error {
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail {
		return errors.New("broker down")
	}
	f.events = append(f.events, evs...)
	f.batches = append(f.batches, len(evs))
	return nil
}

func (f *fakeSink) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.events)
}

func assignment(unit string, exp int64, variant string) eval.Assignment {
	return eval.Assignment{ExperimentID: exp, ExperimentKey: "e", LayerID: 1, Variant: variant,
		UnitType: "user_id", UnitID: unit, ConfigVersion: 3}
}

func closeLogger(t *testing.T, l *Logger) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDedupeAndFields(t *testing.T) {
	sink := &fakeSink{}
	ts := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	l := New(sink, Options{Now: func() time.Time { return ts }})
	for i := 0; i < 5; i++ {
		l.Log(assignment("u1", 7, "treatment"))
	}
	l.Log(assignment("u1", 8, "treatment")) // other experiment
	l.Log(assignment("u2", 7, "treatment")) // other unit
	l.Log(assignment("u1", 7, "control"))   // same unit, second variant: must be emitted
	closeLogger(t, l)

	st := l.Stats()
	if st.Emitted != 4 || st.Deduped != 4 || st.Dropped != 0 {
		t.Fatalf("stats %+v, want emitted=4 deduped=4", st)
	}
	ev := sink.events[0]
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if !uuid.MatchString(ev.GetEventId()) {
		t.Errorf("event_id %q is not a v4 UUID", ev.GetEventId())
	}
	if ev.GetUnitId() != "u1" || ev.GetUnitType() != "user_id" || ev.GetExperimentId() != 7 || ev.GetLayerId() != 1 ||
		ev.GetVariant() != "treatment" || ev.GetConfigVersion() != 3 || !ev.GetTs().AsTime().Equal(ts) {
		t.Errorf("unexpected event %v", ev)
	}
	ids := map[string]bool{}
	for _, e := range sink.events {
		if ids[e.GetEventId()] {
			t.Fatal("duplicate event_id")
		}
		ids[e.GetEventId()] = true
	}
}

func TestLRUEviction(t *testing.T) {
	sink := &fakeSink{}
	l := New(sink, Options{DedupeSize: 2})
	l.Log(assignment("a", 1, "t"))
	l.Log(assignment("b", 1, "t"))
	l.Log(assignment("c", 1, "t")) // evicts a
	l.Log(assignment("a", 1, "t")) // re-emitted
	l.Log(assignment("c", 1, "t")) // still cached
	closeLogger(t, l)
	if st := l.Stats(); st.Emitted != 4 || st.Deduped != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestDropWhenQueueFullNeverBlocks(t *testing.T) {
	sink := &fakeSink{block: make(chan struct{})}
	l := New(sink, Options{QueueSize: 10, BatchSize: 5, FlushInterval: time.Hour})
	start := time.Now()
	for i := 0; i < 1000; i++ {
		l.Log(assignment(fmt.Sprintf("u%d", i), 1, "t"))
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Log blocked for %v with a stuck sink", d)
	}
	st := l.Stats()
	// At most queue (10) + one batch in flight (5) can be accepted.
	if st.Dropped < 1000-15 {
		t.Fatalf("dropped=%d, want >= 985", st.Dropped)
	}
	close(sink.block)
	closeLogger(t, l)
	st = l.Stats()
	if st.Emitted+st.Dropped != 1000 {
		t.Fatalf("emitted %d + dropped %d != 1000", st.Emitted, st.Dropped)
	}
	// A dropped key is forgotten, so the unit is logged again next time.
	l2 := New(&fakeSink{block: make(chan struct{})}, Options{QueueSize: 1, BatchSize: 1, FlushInterval: time.Hour})
	l2.Log(assignment("x", 1, "t")) // taken by run loop or queued
	l2.Log(assignment("y", 1, "t"))
	l2.Log(assignment("z", 1, "t"))
	if l2.Stats().Dropped == 0 {
		t.Fatal("expected a drop")
	}
	l2.mu.Lock()
	n := len(l2.lru.items)
	l2.mu.Unlock()
	if n != 3-int(l2.Stats().Dropped) {
		t.Fatalf("dropped keys still in LRU: %d keys, %d drops", n, l2.Stats().Dropped)
	}
}

func TestBatchingAndFlushInterval(t *testing.T) {
	sink := &fakeSink{}
	l := New(sink, Options{BatchSize: 100, FlushInterval: 20 * time.Millisecond})
	for i := 0; i < 250; i++ {
		l.Log(assignment(fmt.Sprintf("u%d", i), 1, "t"))
	}
	deadline := time.Now().Add(2 * time.Second)
	for sink.count() < 250 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if sink.count() != 250 {
		t.Fatalf("flush interval did not deliver the tail: %d/250", sink.count())
	}
	for _, b := range sink.batches {
		if b > 100 {
			t.Fatalf("batch of %d exceeds BatchSize", b)
		}
	}
	closeLogger(t, l)
}

func TestFailedSendCounted(t *testing.T) {
	sink := &fakeSink{fail: true}
	l := New(sink, Options{})
	l.Log(assignment("u", 1, "t"))
	closeLogger(t, l)
	if st := l.Stats(); st.Failed != 1 || st.Emitted != 0 {
		t.Fatalf("stats %+v", st)
	}
	l.Log(assignment("v", 1, "t")) // after Close: dropped, no panic
	if l.Stats().Dropped != 1 {
		t.Fatal("log after close not counted as dropped")
	}
}

func TestPrometheusCounters(t *testing.T) {
	reg := prometheus.NewRegistry()
	l := New(&fakeSink{}, Options{Registerer: reg})
	l.Log(assignment("u", 1, "t"))
	l.Log(assignment("u", 1, "t"))
	closeLogger(t, l)
	n, err := testutil.GatherAndCount(reg)
	if err != nil || n != 4 {
		t.Fatalf("metrics: n=%d err=%v", n, err)
	}
	mfs, _ := reg.Gather()
	got := map[string]float64{}
	for _, mf := range mfs {
		got[mf.GetName()] = mf.GetMetric()[0].GetCounter().GetValue()
	}
	if got["abp_sdk_exposures_emitted_total"] != 1 || got["abp_sdk_exposures_deduped_total"] != 1 {
		t.Fatalf("counters %v", got)
	}
}

func BenchmarkLogDeduped(b *testing.B) {
	l := New(&fakeSink{}, Options{})
	a := assignment("u", 1, "t")
	l.Log(a)
	b.ReportAllocs()
	for b.Loop() {
		l.Log(a)
	}
}
