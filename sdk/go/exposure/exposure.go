// Package exposure records exposures asynchronously: a bounded queue, a
// per-process dedupe LRU, batching, and drop-with-counter backpressure so
// the caller's request path never blocks (docs/DESIGN.md §6, DECISIONS.md D1).
package exposure

import (
	"container/list"
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Sink delivers a batch of exposures (e.g. to Kafka). Send must not retain
// the slice after it returns.
type Sink interface {
	Send(ctx context.Context, events []*abv1.ExposureEvent) error
}

// Options configures a Logger. Zero values take the defaults shown.
type Options struct {
	QueueSize     int           // 10000: events waiting to be sent
	BatchSize     int           // 1000
	FlushInterval time.Duration // 50ms
	SendTimeout   time.Duration // 10s per batch
	DedupeSize    int           // 100000 (unit, experiment, variant) keys
	// Registerer receives the counters; nil means not registered.
	Registerer prometheus.Registerer
	Log        *slog.Logger
	// Now is the clock used for event timestamps (tests).
	Now func() time.Time
}

func (o *Options) defaults() {
	if o.QueueSize <= 0 {
		o.QueueSize = 10000
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 1000
	}
	if o.FlushInterval <= 0 {
		o.FlushInterval = 50 * time.Millisecond
	}
	if o.SendTimeout <= 0 {
		o.SendTimeout = 10 * time.Second
	}
	if o.DedupeSize <= 0 {
		o.DedupeSize = 100000
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

// Stats are cumulative counters since the Logger was created.
type Stats struct {
	Emitted int64 // delivered to the sink
	Dropped int64 // queue full or logger closed
	Deduped int64 // suppressed by the LRU
	Failed  int64 // the sink returned an error for their batch
}

// Logger is safe for concurrent use.
type Logger struct {
	sink Sink
	opts Options
	q    chan *abv1.ExposureEvent

	mu  sync.Mutex
	lru *lru

	emitted, dropped, deduped, failed atomic.Int64
	closed                            atomic.Bool
	stop                              chan struct{}
	done                              chan struct{}
}

// New starts a Logger that sends to sink.
func New(sink Sink, opts Options) *Logger {
	opts.defaults()
	l := &Logger{
		sink: sink, opts: opts,
		q:    make(chan *abv1.ExposureEvent, opts.QueueSize),
		lru:  newLRU(opts.DedupeSize),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	if opts.Registerer != nil {
		for name, v := range map[string]*atomic.Int64{
			"exposures_emitted_total": &l.emitted,
			"exposures_dropped_total": &l.dropped,
			"exposures_deduped_total": &l.deduped,
			"exposures_failed_total":  &l.failed,
		} {
			v := v
			opts.Registerer.MustRegister(prometheus.NewCounterFunc(
				prometheus.CounterOpts{Namespace: "abp_sdk", Name: name, Help: "SDK exposure logger: " + name},
				func() float64 { return float64(v.Load()) }))
		}
	}
	go l.run()
	return l
}

// Stats returns the current counters.
func (l *Logger) Stats() Stats {
	return Stats{Emitted: l.emitted.Load(), Dropped: l.dropped.Load(), Deduped: l.deduped.Load(), Failed: l.failed.Load()}
}

type dedupeKey struct {
	unitType, unitID string
	experimentID     int64
	variant          string
}

// Log records an exposure for a, unless the same (unit, experiment, variant)
// was logged recently by this process. It never blocks: if the queue is full
// the event is dropped and counted. The variant is part of the dedupe key so
// a unit seen in a second variant is still reported (DECISIONS.md D8).
func (l *Logger) Log(a eval.Assignment) {
	if l.closed.Load() {
		l.dropped.Add(1)
		return
	}
	k := dedupeKey{a.UnitType, a.UnitID, a.ExperimentID, a.Variant}
	l.mu.Lock()
	seen := l.lru.addOrTouch(k)
	l.mu.Unlock()
	if seen {
		l.deduped.Add(1)
		return
	}
	ev := &abv1.ExposureEvent{
		EventId:       newUUID(),
		Ts:            timestamppb.New(l.opts.Now()),
		UnitId:        a.UnitID,
		UnitType:      a.UnitType,
		ExperimentId:  a.ExperimentID,
		LayerId:       a.LayerID,
		Variant:       a.Variant,
		ConfigVersion: a.ConfigVersion,
	}
	select {
	case l.q <- ev:
	default:
		l.dropped.Add(1)
		// Forget the key so the next evaluation of this unit tries again.
		l.mu.Lock()
		l.lru.remove(k)
		l.mu.Unlock()
	}
}

func (l *Logger) run() {
	defer close(l.done)
	batch := make([]*abv1.ExposureEvent, 0, l.opts.BatchSize)
	tick := time.NewTicker(l.opts.FlushInterval)
	defer tick.Stop()
	for {
		select {
		case ev := <-l.q:
			batch = append(batch, ev)
			if len(batch) == l.opts.BatchSize {
				batch = l.flush(batch)
			}
		case <-tick.C:
			batch = l.flush(batch)
		case <-l.stop:
			for {
				select {
				case ev := <-l.q:
					batch = append(batch, ev)
					if len(batch) == l.opts.BatchSize {
						batch = l.flush(batch)
					}
				default:
					l.flush(batch)
					return
				}
			}
		}
	}
}

func (l *Logger) flush(batch []*abv1.ExposureEvent) []*abv1.ExposureEvent {
	if len(batch) == 0 {
		return batch
	}
	ctx, cancel := context.WithTimeout(context.Background(), l.opts.SendTimeout)
	err := l.sink.Send(ctx, batch)
	cancel()
	if err != nil {
		l.failed.Add(int64(len(batch)))
		l.opts.Log.Warn("exposure batch failed", "events", len(batch), "err", err)
	} else {
		l.emitted.Add(int64(len(batch)))
	}
	clear(batch)
	return batch[:0]
}

// Close stops accepting exposures, flushes what is queued and waits for the
// final send, or until ctx is done.
func (l *Logger) Close(ctx context.Context) error {
	if l.closed.Swap(true) {
		return nil
	}
	close(l.stop)
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // RFC 4122 variant
	var s [36]byte
	hex.Encode(s[0:8], b[0:4])
	s[8] = '-'
	hex.Encode(s[9:13], b[4:6])
	s[13] = '-'
	hex.Encode(s[14:18], b[6:8])
	s[18] = '-'
	hex.Encode(s[19:23], b[8:10])
	s[23] = '-'
	hex.Encode(s[24:36], b[10:16])
	return string(s[:])
}

// lru is a fixed-capacity set with least-recently-used eviction.
type lru struct {
	cap   int
	ll    *list.List
	items map[dedupeKey]*list.Element
}

func newLRU(capacity int) *lru {
	return &lru{cap: capacity, ll: list.New(), items: make(map[dedupeKey]*list.Element, capacity)}
}

// addOrTouch reports whether k was present; either way k becomes most recent.
func (c *lru) addOrTouch(k dedupeKey) bool {
	if e, ok := c.items[k]; ok {
		c.ll.MoveToFront(e)
		return true
	}
	c.items[k] = c.ll.PushFront(k)
	if c.ll.Len() > c.cap {
		oldest := c.ll.Back()
		c.ll.Remove(oldest)
		delete(c.items, oldest.Value.(dedupeKey))
	}
	return false
}

func (c *lru) remove(k dedupeKey) {
	if e, ok := c.items[k]; ok {
		c.ll.Remove(e)
		delete(c.items, k)
	}
}
