package client

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

func eval0() eval.UnitContext { return eval.UnitContext{IDs: map[string]string{"device_id": "d"}} }

type metricMem struct {
	mu  sync.Mutex
	evs []*abv1.MetricEvent
}

func (m *metricMem) Send(_ context.Context, evs []*abv1.MetricEvent) error {
	m.mu.Lock()
	m.evs = append(m.evs, evs...)
	m.mu.Unlock()
	return nil
}

func (m *metricMem) all() []*abv1.MetricEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*abv1.MetricEvent(nil), m.evs...)
}

// TestTrackTagsAssignmentsWithoutExposure: Track attaches the unit's
// variants from local evaluation and logs no exposure; before the first
// snapshot, events go out untagged.
func TestTrackTagsAssignmentsWithoutExposure(t *testing.T) {
	fake := newFake()
	var cur atomic.Pointer[server]
	cur.Store(startServer(fake))
	defer cur.Load().gs.Stop()
	expo := &memSink{}
	mets := &metricMem{}
	fixed := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	c, err := New(Options{
		Target: "passthrough:///bufnet",
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return cur.Load().lis.DialContext(ctx)
			}),
		},
		Log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		ExposureSink: expo,
		MetricSink:   mets,
		Now:          func() time.Time { return fixed },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Cold start: no snapshot, so the event is untagged.
	if !c.Track(ctx, unit("u0"), "request", 1) {
		t.Fatal("Track dropped the event")
	}
	fake.publish(snapshot(1, 5000))
	waitVersion(t, c, 1)
	for i := range 200 {
		c.Track(ctx, unit(string(rune('a'+i%26))+"x"), "latency_ms", 12.5)
	}
	if c.Track(ctx, eval0(), "request", 1) {
		t.Fatal("an event without the unit ID must be refused")
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Close(cctx); err != nil {
		t.Fatal(err)
	}
	evs := mets.all()
	if len(evs) != 201 {
		t.Fatalf("got %d events, want 201", len(evs))
	}
	if len(evs[0].GetAssignments()) != 0 {
		t.Fatalf("cold-start event is tagged: %v", evs[0].GetAssignments())
	}
	for _, ev := range evs[1:] {
		as := ev.GetAssignments()
		if len(as) != 1 || as[0].GetExperimentId() != 1 || as[0].GetConfigVersion() != 1 {
			t.Fatalf("bad assignments %v", as)
		}
		want, _ := c.Snapshot().GetVariant("exp", unit(ev.GetUnitId()))
		if as[0].GetVariant() != want.Variant {
			t.Fatalf("unit %s tagged %s, evaluates to %s", ev.GetUnitId(), as[0].GetVariant(), want.Variant)
		}
		if ev.GetEventId() == "" || !ev.GetTs().AsTime().Equal(fixed) || ev.GetUnitType() != "user_id" {
			t.Fatalf("bad event %v", ev)
		}
	}
	if expo.n != 0 || c.ExposureStats().Emitted != 0 {
		t.Fatalf("Track logged %d exposures", expo.n)
	}
	if s := c.MetricStats(); s.Emitted != 201 || s.Dropped != 0 {
		t.Fatalf("stats %+v", s)
	}
}
