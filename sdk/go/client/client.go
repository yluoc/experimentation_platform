// Package client is the Go SDK entry point. It keeps a compiled snapshot in
// an atomic.Pointer, updated from the assignment service's WatchConfig
// stream, and evaluates flags locally (docs/DESIGN.md §5).
//
//	c, _ := client.New(client.Options{Target: "localhost:9090", ExposureSink: sink})
//	defer c.Close(ctx)
//	if a, in := c.GetVariant(ctx, "checkout-button", unit); in && a.Variant == "treatment" { ... }
package client

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"
	"github.com/yluoc/experimentation_platform/sdk/go/exposure"
	"github.com/yluoc/experimentation_platform/sdk/go/track"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Options configures a Client.
type Options struct {
	// Target is the assignment service's gRPC address, e.g. "localhost:9090".
	Target string
	// DialOptions default to an insecure (plaintext) connection.
	DialOptions []grpc.DialOption
	ClientID    string

	// ExposureSink receives exposures; nil disables exposure logging.
	ExposureSink exposure.Sink
	Exposure     exposure.Options

	// MetricSink receives events from Track; nil disables Track.
	MetricSink track.Sink
	Metrics    track.Options
	// TrackUnitType is the unit ID Track puts on events ("user_id").
	TrackUnitType string
	// Now is the clock for Track timestamps (default time.Now). Exposure
	// timestamps use Exposure.Now.
	Now func() time.Time

	// Reconnect backoff: full jitter, uniform in [0, min(BackoffMax, BackoffBase*2^attempt)).
	BackoffBase time.Duration // 100ms
	BackoffMax  time.Duration // 30s

	// Registerer receives SDK metrics (config + exposure); nil means none.
	Registerer prometheus.Registerer
	Log        *slog.Logger
	// OnConfig is called after each new snapshot is installed.
	OnConfig func(version int64)
}

// Client is safe for concurrent use.
type Client struct {
	opts      Options
	conn      *grpc.ClientConn
	snap      atomic.Pointer[eval.Snapshot]
	exposures *exposure.Logger
	metrics   *track.Logger

	connected atomic.Bool
	updates   atomic.Int64
	rejected  atomic.Int64

	readyOnce sync.Once
	ready     chan struct{}
	cancel    context.CancelFunc
	done      chan struct{}
}

// New starts the client. It does not wait for config: until the first
// snapshot arrives, GetVariant returns inExperiment=false (callers serve
// their defaults) and logs nothing. Use WaitForConfig to block at startup.
func New(opts Options) (*Client, error) {
	if opts.Target == "" {
		return nil, errors.New("client: Target is required")
	}
	if opts.BackoffBase <= 0 {
		opts.BackoffBase = 100 * time.Millisecond
	}
	if opts.BackoffMax <= 0 {
		opts.BackoffMax = 30 * time.Second
	}
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	if opts.TrackUnitType == "" {
		opts.TrackUnitType = "user_id"
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.DialOptions == nil {
		opts.DialOptions = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	conn, err := grpc.NewClient(opts.Target, opts.DialOptions...)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{opts: opts, conn: conn, ready: make(chan struct{}), cancel: cancel, done: make(chan struct{})}
	if opts.ExposureSink != nil {
		eo := opts.Exposure
		if eo.Registerer == nil {
			eo.Registerer = opts.Registerer
		}
		if eo.Log == nil {
			eo.Log = opts.Log
		}
		c.exposures = exposure.New(opts.ExposureSink, eo)
	}
	if opts.MetricSink != nil {
		mo := opts.Metrics
		if mo.Registerer == nil {
			mo.Registerer = opts.Registerer
		}
		if mo.Log == nil {
			mo.Log = opts.Log
		}
		c.metrics = track.New(opts.MetricSink, mo)
	}
	if r := opts.Registerer; r != nil {
		r.MustRegister(
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "abp_sdk", Name: "config_version",
				Help: "Version of the snapshot the SDK evaluates with (0 = none yet)."},
				func() float64 { return float64(c.Version()) }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "abp_sdk", Name: "config_stream_connected",
				Help: "1 while the WatchConfig stream is delivering, else 0."},
				func() float64 {
					if c.connected.Load() {
						return 1
					}
					return 0
				}),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Namespace: "abp_sdk", Name: "config_updates_total",
				Help: "Snapshots installed."}, func() float64 { return float64(c.updates.Load()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Namespace: "abp_sdk", Name: "config_rejected_total",
				Help: "Snapshots that failed to compile; the previous one was kept."},
				func() float64 { return float64(c.rejected.Load()) }),
		)
	}
	go c.watch(ctx)
	return c, nil
}

// GetVariant evaluates one experiment locally and, if the unit is in it,
// records an exposure. ctx is reserved for future use (tracing); evaluation
// never does I/O.
func (c *Client) GetVariant(_ context.Context, key string, u eval.UnitContext) (eval.Assignment, bool) {
	a, in := c.snap.Load().GetVariant(key, u) // nil snapshot (cold start) -> not in experiment
	if in && c.exposures != nil {
		c.exposures.Log(a)
	}
	return a, in
}

// Track emits a metric event (e.g. "request", "error", "latency_ms",
// "crash") for the unit, tagged with every experiment the unit is in under
// the current snapshot. The assignments come from local evaluation and do
// **not** log exposures: tracking a metric is not a point of use. The event's
// unit_id is the unit's Options.TrackUnitType ID. It never blocks; it
// reports false if the event was dropped (no sink, no unit ID, or a full queue).
func (c *Client) Track(_ context.Context, u eval.UnitContext, metricName string, value float64) bool {
	if c.metrics == nil {
		return false
	}
	id := u.IDs[c.opts.TrackUnitType]
	if id == "" {
		return false
	}
	var buf [8]eval.Assignment
	as := c.snap.Load().EvaluateInto(buf[:0], u)
	ev := &abv1.MetricEvent{
		Ts:         timestamppb.New(c.opts.Now()),
		UnitId:     id,
		UnitType:   c.opts.TrackUnitType,
		MetricName: metricName,
		Value:      value,
	}
	if len(as) > 0 {
		ev.Assignments = make([]*abv1.Assignment, len(as))
		for i, a := range as {
			ev.Assignments[i] = &abv1.Assignment{ExperimentId: a.ExperimentID, Variant: a.Variant, ConfigVersion: a.ConfigVersion}
		}
	}
	return c.metrics.Log(ev)
}

// MetricStats returns Track's counters (zero if Track is disabled).
func (c *Client) MetricStats() track.Stats {
	if c.metrics == nil {
		return track.Stats{}
	}
	return c.metrics.Stats()
}

// Snapshot returns the current compiled snapshot (nil before the first one).
// Evaluating it directly logs no exposures.
func (c *Client) Snapshot() *eval.Snapshot { return c.snap.Load() }

// Version returns the current config version (0 before the first snapshot).
func (c *Client) Version() int64 {
	if s := c.snap.Load(); s != nil {
		return s.Version()
	}
	return 0
}

// ExposureStats returns exposure counters (zero if logging is disabled).
func (c *Client) ExposureStats() exposure.Stats {
	if c.exposures == nil {
		return exposure.Stats{}
	}
	return c.exposures.Stats()
}

// WaitForConfig blocks until the first snapshot is installed or ctx ends.
func (c *Client) WaitForConfig(ctx context.Context) error {
	select {
	case <-c.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops the config stream and flushes pending exposures.
func (c *Client) Close(ctx context.Context) error {
	c.cancel()
	<-c.done
	err := c.conn.Close()
	if c.exposures != nil {
		if cerr := c.exposures.Close(ctx); cerr != nil {
			err = cerr
		}
	}
	if c.metrics != nil {
		if cerr := c.metrics.Close(ctx); cerr != nil {
			err = cerr
		}
	}
	return err
}

func (c *Client) watch(ctx context.Context) {
	defer close(c.done)
	svc := abv1.NewConfigServiceClient(c.conn)
	attempt := 0
	for ctx.Err() == nil {
		got, err := c.watchOnce(ctx, svc)
		c.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		if got {
			attempt = 0
		}
		d := backoff(c.opts.BackoffBase, c.opts.BackoffMax, attempt)
		attempt++
		c.opts.Log.Warn("config stream interrupted; serving last-known-good snapshot",
			"err", err, "version", c.Version(), "retry_in", d)
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return
		}
	}
}

// watchOnce runs one stream until it fails; got reports whether at least one
// message arrived (which resets the backoff).
func (c *Client) watchOnce(ctx context.Context, svc abv1.ConfigServiceClient) (got bool, err error) {
	stream, err := svc.WatchConfig(ctx, &abv1.WatchConfigRequest{SinceVersion: c.Version(), ClientId: c.opts.ClientID})
	if err != nil {
		return false, err
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			return got, err
		}
		got = true
		c.connected.Store(true)
		pb := msg.GetSnapshot()
		if pb.GetVersion() <= c.Version() {
			continue
		}
		snap, err := eval.Compile(pb)
		if err != nil {
			c.rejected.Add(1)
			c.opts.Log.Error("rejected config snapshot; keeping last-known-good",
				"version", pb.GetVersion(), "kept", c.Version(), "err", err)
			continue
		}
		c.snap.Store(snap)
		c.updates.Add(1)
		c.readyOnce.Do(func() { close(c.ready) })
		if c.opts.OnConfig != nil {
			c.opts.OnConfig(snap.Version())
		}
	}
}

// backoff returns a full-jitter delay for the given attempt.
func backoff(base, maxDelay time.Duration, attempt int) time.Duration {
	ceil := maxDelay
	if attempt < 30 {
		ceil = min(maxDelay, base<<attempt)
	}
	if ceil <= 0 {
		return 0
	}
	return rand.N(ceil) //nolint:gosec // jitter, not security
}
