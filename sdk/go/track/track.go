// Package track sends MetricEvents (requests, errors, latency, crashes, ...)
// asynchronously, with the same backpressure policy as exposures: a bounded
// queue, batching, and drop-with-counter so the caller never blocks
// (docs/DESIGN.md §6 and §16). Unlike exposures there is no dedupe: every
// call is a distinct event.
package track

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Sink delivers a batch of metric events (e.g. to Kafka). Send must not
// retain the slice after it returns.
type Sink interface {
	Send(ctx context.Context, events []*abv1.MetricEvent) error
}

// Options configures a Logger. Zero values take the defaults shown.
type Options struct {
	QueueSize     int           // 50000
	BatchSize     int           // 1000
	FlushInterval time.Duration // 50ms
	SendTimeout   time.Duration // 10s per batch
	Registerer    prometheus.Registerer
	Log           *slog.Logger
}

func (o *Options) defaults() {
	if o.QueueSize <= 0 {
		o.QueueSize = 50000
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
	if o.Log == nil {
		o.Log = slog.Default()
	}
}

// Stats are cumulative counters.
type Stats struct {
	Emitted, Dropped, Failed int64
}

// Logger is safe for concurrent use.
type Logger struct {
	sink                     Sink
	opts                     Options
	q                        chan *abv1.MetricEvent
	emitted, dropped, failed atomic.Int64
	closed                   atomic.Bool
	stop, done               chan struct{}
}

// New starts a Logger that sends to sink.
func New(sink Sink, opts Options) *Logger {
	opts.defaults()
	l := &Logger{sink: sink, opts: opts, q: make(chan *abv1.MetricEvent, opts.QueueSize),
		stop: make(chan struct{}), done: make(chan struct{})}
	if r := opts.Registerer; r != nil {
		for name, v := range map[string]*atomic.Int64{
			"metric_events_emitted_total": &l.emitted,
			"metric_events_dropped_total": &l.dropped,
			"metric_events_failed_total":  &l.failed,
		} {
			r.MustRegister(prometheus.NewCounterFunc(
				prometheus.CounterOpts{Namespace: "abp_sdk", Name: name, Help: "SDK metric event logger: " + name},
				func() float64 { return float64(v.Load()) }))
		}
	}
	go l.run()
	return l
}

// Stats returns the counters.
func (l *Logger) Stats() Stats {
	return Stats{Emitted: l.emitted.Load(), Dropped: l.dropped.Load(), Failed: l.failed.Load()}
}

// Log queues ev, assigning an event_id if it has none. It never blocks: a
// full queue drops the event and counts it.
func (l *Logger) Log(ev *abv1.MetricEvent) bool {
	if l.closed.Load() {
		l.dropped.Add(1)
		return false
	}
	if ev.EventId == "" {
		ev.EventId = NewUUID()
	}
	select {
	case l.q <- ev:
		return true
	default:
		l.dropped.Add(1)
		return false
	}
}

func (l *Logger) run() {
	defer close(l.done)
	batch := make([]*abv1.MetricEvent, 0, l.opts.BatchSize)
	tick := time.NewTicker(l.opts.FlushInterval)
	defer tick.Stop()
	add := func(ev *abv1.MetricEvent) {
		batch = append(batch, ev)
		if len(batch) == l.opts.BatchSize {
			batch = l.flush(batch)
		}
	}
	for {
		select {
		case ev := <-l.q:
			add(ev)
		case <-tick.C:
			batch = l.flush(batch)
		case <-l.stop:
			for {
				select {
				case ev := <-l.q:
					add(ev)
				default:
					l.flush(batch)
					return
				}
			}
		}
	}
}

func (l *Logger) flush(batch []*abv1.MetricEvent) []*abv1.MetricEvent {
	if len(batch) == 0 {
		return batch
	}
	ctx, cancel := context.WithTimeout(context.Background(), l.opts.SendTimeout)
	err := l.sink.Send(ctx, batch)
	cancel()
	if err != nil {
		l.failed.Add(int64(len(batch)))
		l.opts.Log.Warn("metric event batch failed", "events", len(batch), "err", err)
	} else {
		l.emitted.Add(int64(len(batch)))
	}
	clear(batch)
	return batch[:0]
}

// Close stops accepting events, flushes the queue and waits for the final
// send, or until ctx is done.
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

// NewUUID returns a random UUIDv4 string.
func NewUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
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
