package client

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// fakeConfigServer streams whatever snapshots the test pushes.
type fakeConfigServer struct {
	abv1.UnimplementedConfigServiceServer
	mu    sync.Mutex
	cur   *abv1.ConfigSnapshot
	wake  chan struct{}
	since []int64 // since_version of each WatchConfig call
}

func newFake() *fakeConfigServer { return &fakeConfigServer{wake: make(chan struct{})} }

func (f *fakeConfigServer) publish(s *abv1.ConfigSnapshot) {
	f.mu.Lock()
	f.cur = s
	close(f.wake)
	f.wake = make(chan struct{})
	f.mu.Unlock()
}

func (f *fakeConfigServer) WatchConfig(req *abv1.WatchConfigRequest, stream abv1.ConfigService_WatchConfigServer) error {
	f.mu.Lock()
	f.since = append(f.since, req.GetSinceVersion())
	f.mu.Unlock()
	since := req.GetSinceVersion()
	for {
		f.mu.Lock()
		cur, wake := f.cur, f.wake
		f.mu.Unlock()
		if cur != nil && cur.GetVersion() > since {
			if err := stream.Send(&abv1.WatchConfigResponse{Snapshot: cur}); err != nil {
				return err
			}
			since = cur.GetVersion()
			continue
		}
		select {
		case <-wake:
		case <-stream.Context().Done():
			return nil
		}
	}
}

// server is a restartable in-memory gRPC server.
type server struct {
	lis  *bufconn.Listener
	gs   *grpc.Server
	fake *fakeConfigServer
}

func startServer(fake *fakeConfigServer) *server {
	s := &server{lis: bufconn.Listen(1 << 20), gs: grpc.NewServer(), fake: fake}
	abv1.RegisterConfigServiceServer(s.gs, fake)
	go func() { _ = s.gs.Serve(s.lis) }()
	return s
}

func snapshot(version int64, splitAt int32) *abv1.ConfigSnapshot {
	return &abv1.ConfigSnapshot{Version: version, Layers: []*abv1.Layer{{
		Id: 1, Key: "l", Salt: "layer-salt",
		Experiments: []*abv1.Experiment{{
			Id: 1, Key: "exp", Salt: "exp-salt", UnitType: "user_id",
			Allocation: []*abv1.BucketRange{{Start: 0, End: 10000}},
			Variants: []*abv1.Variant{
				{Id: 1, Key: "control", IsControl: true, Split: &abv1.BucketRange{Start: 0, End: splitAt}},
				{Id: 2, Key: "treatment", Split: &abv1.BucketRange{Start: splitAt, End: 10000}},
			},
		}},
	}}}
}

type memSink struct {
	mu sync.Mutex
	n  int
}

func (m *memSink) Send(_ context.Context, evs []*abv1.ExposureEvent) error {
	m.mu.Lock()
	m.n += len(evs)
	m.mu.Unlock()
	return nil
}

// newClient dials whatever server is currently stored in cur (atomic, since
// gRPC's dialer goroutines read it while the test swaps servers).
func newClient(t *testing.T, cur *atomic.Pointer[server], sink *memSink, onConfig func(int64)) *Client {
	t.Helper()
	opts := Options{
		Target: "passthrough:///bufnet",
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return cur.Load().lis.DialContext(ctx)
			}),
		},
		BackoffBase: 5 * time.Millisecond, BackoffMax: 50 * time.Millisecond,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnConfig: onConfig,
	}
	if sink != nil {
		opts.ExposureSink = sink
	}
	c, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	return c
}

func waitVersion(t *testing.T, c *Client, v int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for c.Version() < v {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for v%d (have v%d)", v, c.Version())
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func unit(id string) eval.UnitContext { return eval.UnitContext{IDs: map[string]string{"user_id": id}} }

func TestColdStartServesDefaultsThenConfig(t *testing.T) {
	fake := newFake()
	srv := startServer(fake)
	defer srv.gs.Stop()
	sink := &memSink{}
	var cur atomic.Pointer[server]
	cur.Store(srv)
	c := newClient(t, &cur, sink, nil)
	ctx := context.Background()

	if _, in := c.GetVariant(ctx, "exp", unit("u1")); in {
		t.Fatal("cold start: unit placed in an experiment before any config")
	}
	fake.publish(snapshot(1, 5000))
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.WaitForConfig(wctx); err != nil {
		t.Fatal(err)
	}
	a, in := c.GetVariant(ctx, "exp", unit("u1"))
	if !in || a.ConfigVersion != 1 {
		t.Fatalf("after config: %+v %v", a, in)
	}
	cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
	defer ccancel()
	_ = c.Close(cctx)
	if st := c.ExposureStats(); st.Emitted != 1 {
		t.Fatalf("exposure stats %+v; want exactly 1 (cold-start call must not log)", st)
	}
}

// TestKeepsServingWhenServiceDies: kill the config server, keep evaluating on
// the last-known-good snapshot, then reconnect and pick up a newer version.
func TestKeepsServingWhenServiceDies(t *testing.T) {
	fake := newFake()
	fake.publish(snapshot(1, 5000))
	srv := startServer(fake)
	var cur atomic.Pointer[server]
	cur.Store(srv)
	c := newClient(t, &cur, nil, nil)
	waitVersion(t, c, 1)
	ctx := context.Background()

	before := map[string]string{}
	for i := 0; i < 1000; i++ {
		id := fmt.Sprintf("u%d", i)
		a, _ := c.GetVariant(ctx, "exp", unit(id))
		before[id] = a.Variant
	}

	srv.gs.Stop() // assignment service killed
	_ = srv.lis.Close()
	time.Sleep(100 * time.Millisecond) // several failed reconnect attempts

	for id, v := range before {
		a, in := c.GetVariant(ctx, "exp", unit(id))
		if !in || a.Variant != v {
			t.Fatalf("after server death: unit %s got %q/%v, want %q", id, a.Variant, in, v)
		}
	}
	if c.connected.Load() {
		t.Fatal("connected gauge still 1 after server death")
	}

	// Service comes back with a newer version; the SDK resumes from since=1.
	fake.publish(snapshot(2, 4000))
	srv = startServer(fake)
	cur.Store(srv)
	defer srv.gs.Stop()
	waitVersion(t, c, 2)
	fake.mu.Lock()
	last := fake.since[len(fake.since)-1]
	fake.mu.Unlock()
	if last != 1 {
		t.Fatalf("reconnect sent since_version=%d, want 1", last)
	}
}

func TestRejectsBadSnapshotKeepsLastKnownGood(t *testing.T) {
	fake := newFake()
	fake.publish(snapshot(1, 5000))
	srv := startServer(fake)
	defer srv.gs.Stop()
	var cur atomic.Pointer[server]
	cur.Store(srv)
	c := newClient(t, &cur, nil, nil)
	waitVersion(t, c, 1)

	bad := snapshot(2, 5000)
	bad.Layers[0].Experiments[0].Variants[1].Split.Start = 6000 // gap in splits
	fake.publish(bad)
	deadline := time.Now().Add(5 * time.Second)
	for c.rejected.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if c.rejected.Load() != 1 || c.Version() != 1 {
		t.Fatalf("rejected=%d version=%d; want 1 rejected, still v1", c.rejected.Load(), c.Version())
	}
	fake.publish(snapshot(3, 5000))
	waitVersion(t, c, 3)
}

func TestBackoffBounds(t *testing.T) {
	for attempt := 0; attempt < 100; attempt++ {
		d := backoff(100*time.Millisecond, 30*time.Second, attempt)
		ceil := min(30*time.Second, 100*time.Millisecond<<min(attempt, 29))
		if d < 0 || d >= ceil {
			t.Fatalf("attempt %d: %v outside [0, %v)", attempt, d, ceil)
		}
	}
}

func BenchmarkClientGetVariant(b *testing.B) {
	fake := newFake()
	fake.publish(snapshot(1, 5000))
	srv := startServer(fake)
	defer srv.gs.Stop()
	c, err := New(Options{
		Target: "passthrough:///bufnet",
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return srv.lis.DialContext(ctx) })},
		ExposureSink: &memSink{},
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.WaitForConfig(ctx); err != nil {
		b.Fatal(err)
	}
	u := unit("bench-user") // same unit: the exposure is deduped after the first call
	b.ReportAllocs()
	for b.Loop() {
		c.GetVariant(ctx, "exp", u)
	}
}
