package consumer

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The per-topic error counters exist at 0 before any error (initTopics).
func TestInitTopicsExportsZeroCounters(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := newMetrics(reg)
	m.initTopics([]string{"exposures.v1", "metrics.v1"})
	for _, name := range []string{
		"abp_sink_dead_lettered_total", "abp_sink_decode_errors_total",
		"abp_sink_late_events_total", "abp_sink_clock_skew_events_total",
	} {
		if n, err := testutil.GatherAndCount(reg, name); err != nil || n != 2 {
			t.Errorf("%s: %d series (err %v), want 2", name, n, err)
		}
	}
	if v := testutil.ToFloat64(m.deadLettered.WithLabelValues("metrics.v1")); v != 0 {
		t.Errorf("dead_lettered_total{metrics.v1} = %v, want 0", v)
	}
}
