package consumer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yluoc/experimentation_platform/sink/internal/sinktest"
)

// Integration tests against Redpanda. Run with `make test-integration`.

func config(f *sinktest.Fixture, reg prometheus.Registerer) Config {
	return Config{
		Brokers: f.Brokers, Group: f.Group, Topics: []string{f.Exp, f.Met}, Root: f.Root, DLQTopic: f.DLQ,
		MaxRows: 700, MaxAge: time.Hour, Lateness: 48 * time.Hour, MaxSkew: time.Hour,
		IdleExit: 1500 * time.Millisecond, Registerer: reg,
		// Small fetches make many flushes per run, so failpoints land mid-stream.
		KgoOpts: []kgo.Opt{kgo.FetchMaxPartitionBytes(16 << 10)},
	}
}

func run(t *testing.T, cfg Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	return Run(ctx, cfg)
}

func TestSinkWritesEveryRecordOnce(t *testing.T) {
	t.Parallel()
	f := sinktest.NewFixture(t, 3)
	f.Produce(t, 6000, 50, 97)
	reg := prometheus.NewRegistry()
	if err := run(t, config(f, reg)); err != nil {
		t.Fatal(err)
	}
	rep := f.Verify(t)
	m := newMetricsView(t, reg)
	if got := m.counter("abp_sink_late_events_total", f.Met); got != float64(f.Late[f.Met]) {
		t.Errorf("late counter %v, want %d", got, f.Late[f.Met])
	}
	if got := m.counter("abp_sink_decode_errors_total", f.Met); got != float64(f.Bad) {
		t.Errorf("decode errors %v, want %d", got, f.Bad)
	}
	if n := f.DLQCount(t); n != f.Bad {
		t.Errorf("dead-letter records %d, want %d", n, f.Bad)
	}
	e := rep.Topics[f.Exp]
	t.Logf("exposures: on-time %d, late %d, files %d", e.OnTimeRows, e.LateRows, e.Files)
}

func TestCrashRestart(t *testing.T) {
	cases := []struct {
		stage string
		nth   int64
	}{
		{"before-rename", 7}, // mid-flush: some files of the flush renamed, one only .tmp
		{"after-rename", 4},  // all files renamed, offsets not committed
		{"after-commit", 3},  // clean point
	}
	for _, c := range cases {
		t.Run(c.stage, func(t *testing.T) {
			t.Parallel()
			f := sinktest.NewFixture(t, 3)
			f.Produce(t, 6000, 40, 0)
			var calls atomic.Int64
			cfg := config(f, nil)
			cfg.Failpoint = func(stage string) error {
				if stage == c.stage && calls.Add(1) == c.nth {
					return errors.New("boom")
				}
				return nil
			}
			err := run(t, cfg)
			if !errors.Is(err, errCrash) {
				t.Fatalf("first run: err = %v, want crash", err)
			}
			before := listFiles(t, f.Root)
			if len(before) == 0 {
				t.Fatal("crash happened before any file was written")
			}

			reg := prometheus.NewRegistry()
			if err := run(t, config(f, reg)); err != nil {
				t.Fatalf("second run: %v", err)
			}
			f.Verify(t)
			after := listFiles(t, f.Root)
			afterSet := map[string]bool{}
			for _, p := range after {
				afterSet[p] = true
			}
			// Files renamed before the crash are never replaced by files
			// with other names: the replay rewrites the same names.
			for _, p := range before {
				if strings.HasSuffix(p, ".parquet") && !afterSet[p] {
					t.Errorf("file %s from the crashed run disappeared", p)
				}
			}
			replays := testutil.ToFloat64(mustCounter(t, reg, "abp_sink_replayed_flushes_total"))
			if c.stage == "after-rename" && replays == 0 {
				t.Error("after-rename crash should have forced a replay")
			}
			t.Logf("%s: %d files after crash, %d after restart, replayed flushes %v", c.stage, len(before), len(after), replays)
		})
	}
}

func listFiles(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			out = append(out, p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

type metricsView struct {
	t   *testing.T
	reg *prometheus.Registry
}

func newMetricsView(t *testing.T, reg *prometheus.Registry) metricsView { return metricsView{t, reg} }

// counter sums a counter family's samples whose topic label equals topic.
func (m metricsView) counter(name, topic string) float64 {
	m.t.Helper()
	mfs, err := m.reg.Gather()
	if err != nil {
		m.t.Fatal(err)
	}
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, s := range mf.GetMetric() {
			for _, l := range s.GetLabel() {
				if l.GetName() == "topic" && l.GetValue() == topic {
					sum += s.GetCounter().GetValue()
				}
			}
		}
	}
	return sum
}

func mustCounter(t *testing.T, reg *prometheus.Registry, name string) prometheus.Collector {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			c := prometheus.NewCounter(prometheus.CounterOpts{Name: name})
			c.Add(mf.GetMetric()[0].GetCounter().GetValue())
			return c
		}
	}
	t.Fatalf("metric %s not found", name)
	return nil
}
