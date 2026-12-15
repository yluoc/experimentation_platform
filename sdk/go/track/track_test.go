package track

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

type blockSink struct {
	mu      sync.Mutex
	n       int
	release chan struct{}
	err     error
}

func (b *blockSink) Send(_ context.Context, evs []*abv1.MetricEvent) error {
	if b.release != nil {
		<-b.release
	}
	b.mu.Lock()
	b.n += len(evs)
	b.mu.Unlock()
	return b.err
}

func TestDropsWhenFullNeverBlocks(t *testing.T) {
	s := &blockSink{release: make(chan struct{})}
	l := New(s, Options{QueueSize: 10, BatchSize: 5, FlushInterval: time.Millisecond})
	start := time.Now()
	for range 1000 {
		l.Log(&abv1.MetricEvent{MetricName: "request", Value: 1})
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Log blocked for %v", d)
	}
	close(s.release)
	if err := l.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := l.Stats()
	if st.Dropped == 0 || st.Emitted+st.Dropped != 1000 || int64(s.n) != st.Emitted {
		t.Fatalf("stats %+v, sink got %d", st, s.n)
	}
}

func TestEventIDsAndFailures(t *testing.T) {
	s := &blockSink{err: errors.New("broker down")}
	l := New(s, Options{BatchSize: 2})
	ev := &abv1.MetricEvent{MetricName: "error", Value: 1}
	l.Log(ev)
	l.Log(&abv1.MetricEvent{EventId: "keep-me"})
	if err := l.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(ev.EventId) != 36 {
		t.Fatalf("event id %q", ev.EventId)
	}
	if st := l.Stats(); st.Failed != 2 || st.Emitted != 0 {
		t.Fatalf("stats %+v", st)
	}
	if l.Log(&abv1.MetricEvent{}) {
		t.Fatal("Log after Close must drop")
	}
}
