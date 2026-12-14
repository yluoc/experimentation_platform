package replay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// input writes n metric lines one second apart (event time).
func input(t *testing.T, n int) string {
	t.Helper()
	var b strings.Builder
	base := int64(1793700000000000)
	for i := 1; i <= n; i++ {
		ts := base + int64(i)*1_000_000
		fmt.Fprintf(&b, "M\tid-%d\t%d\t%d\tu%d\tuser_id\tvisit\t1\n", i, ts, ts, i%7)
	}
	p := filepath.Join(t.TempDir(), "events.tsv")
	if err := os.WriteFile(p, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// fakeKafka records acknowledged event ids; it can fail after `failAfter`
// produced records (a crash before the next flush).
type fakeKafka struct {
	pending, acked []string
	keys           map[string]bool
	failAfter      int
	produced       int
}

var errCrash = errors.New("crash")

func (f *fakeKafka) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	f.produced++
	var m abv1.MetricEvent
	_ = proto.Unmarshal(r.Value, &m)
	if f.keys == nil {
		f.keys = map[string]bool{}
	}
	f.keys[string(r.Key)] = true
	if f.failAfter > 0 && f.produced > f.failAfter {
		promise(r, errCrash)
		return
	}
	f.pending = append(f.pending, m.GetEventId())
	promise(r, nil)
}

func (f *fakeKafka) Flush(context.Context) error {
	f.acked = append(f.acked, f.pending...)
	f.pending = nil
	return nil
}

func TestKafkaResumesAfterCrash(t *testing.T) {
	in := input(t, 1000)
	k1 := &fakeKafka{failAfter: 430}
	_, err := Kafka(context.Background(), k1, Options{Input: in, CheckpointEvery: 100})
	if err == nil || !strings.Contains(err.Error(), "crash") {
		t.Fatalf("first run: %v", err)
	}
	cp, ok, _ := readCheckpoint(in + ".ckpt")
	if !ok || cp.Line != 400 || cp.Done {
		t.Fatalf("checkpoint after crash: %+v", cp)
	}
	k2 := &fakeKafka{}
	s, err := Kafka(context.Background(), k2, Options{Input: in, CheckpointEvery: 100})
	if err != nil || s.ResumedFrom != 400 || s.Events["metrics.v1"] != 600 {
		t.Fatalf("resume: %+v %v", s, err)
	}
	// Every event acknowledged at least once; duplicates only from the
	// unacknowledged tail of the crashed run (here none were acked twice).
	seen := map[string]int{}
	for _, id := range append(k1.acked, k2.acked...) {
		seen[id]++
	}
	if len(seen) != 1000 {
		t.Fatalf("%d distinct events delivered, want 1000", len(seen))
	}
	if !k2.keys["u3"] {
		t.Error("records must be keyed by unit_id")
	}
	// Done: a third run is a no-op.
	k3 := &fakeKafka{}
	if s, err := Kafka(context.Background(), k3, Options{Input: in}); err != nil || k3.produced != 0 || s.ResumedFrom != 1000 {
		t.Fatalf("after done: produced %d, %+v %v", k3.produced, s, err)
	}
	if _, err := Kafka(context.Background(), &fakeKafka{}, Options{Input: in, Restart: true}); err != nil {
		t.Fatal(err)
	}
}

func TestKafkaRefusesCheckpointOfOtherInput(t *testing.T) {
	in := input(t, 10)
	if err := writeCheckpoint(in+".ckpt", Checkpoint{Size: 1, FirstID: "x", Line: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := Kafka(context.Background(), &fakeKafka{}, Options{Input: in}); err == nil {
		t.Fatal("a checkpoint of another file must not be used")
	}
}

// fakeClock advances only when replay sleeps.
type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time        { return c.now }
func (c *fakeClock) Sleep(d time.Duration) { c.now = c.now.Add(d) }

func TestPacing(t *testing.T) {
	in := input(t, 101) // 100 s of event time
	for _, tc := range []struct {
		pace Pace
		want time.Duration
	}{
		{Pace{Speedup: 10}, 10 * time.Second}, // 100 s / 10
		{Pace{Rate: 20}, 5 * time.Second},     // 100 gaps / 20 per s
		{Pace{Rate: 20, Speedup: 10}, 10 * time.Second},
		{Pace{}, 0},
	} {
		c := &fakeClock{now: time.Unix(0, 0)}
		_, err := Kafka(context.Background(), &fakeKafka{}, Options{Input: in, Pace: tc.pace, Restart: true,
			Now: c.Now, Sleep: c.Sleep})
		if err != nil {
			t.Fatal(err)
		}
		if got := c.now.Sub(time.Unix(0, 0)); got < tc.want-10*time.Millisecond || got > tc.want+10*time.Millisecond {
			t.Errorf("%+v: replay took %v, want %v", tc.pace, got, tc.want)
		}
	}
}
