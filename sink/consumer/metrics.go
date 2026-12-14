package consumer

import "github.com/prometheus/client_golang/prometheus"

// metrics are the sink's Prometheus series (namespace abp_sink).
type metrics struct {
	lag          *prometheus.GaugeVec
	rows         *prometheus.CounterVec
	files        *prometheus.CounterVec
	late         *prometheus.CounterVec
	skewed       *prometheus.CounterVec
	decodeErrors *prometheus.CounterVec
	deadLettered *prometheus.CounterVec
	flushSeconds prometheus.Histogram
	replays      prometheus.Counter
	tmpRemoved   prometheus.Counter
}

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "abp_sink", Name: "consumer_lag",
			Help: "High watermark minus next offset to consume, at the last fetch.",
		}, []string{"topic", "partition"}),
		rows: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "rows_written_total",
			Help: "Rows written to renamed Parquet files (rewrites after a crash count again).",
		}, []string{"topic", "kind"}),
		files: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "files_written_total", Help: "Parquet files renamed into place.",
		}, []string{"topic", "kind"}),
		late: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "late_events_total",
			Help: "Events older than the lateness window relative to their ingest time (written under late/).",
		}, []string{"topic"}),
		skewed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "clock_skew_events_total",
			Help: "Events whose ts is more than max-skew after ingest time; placed by ingest time.",
		}, []string{"topic"}),
		decodeErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "decode_errors_total", Help: "Records that could not be decoded.",
		}, []string{"topic"}),
		deadLettered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "dead_lettered_total", Help: "Records produced to the dead-letter topic.",
		}, []string{"topic"}),
		flushSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "abp_sink", Name: "flush_duration_seconds",
			Help:    "Time to write, rename and commit one partition flush.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 15),
		}),
		replays: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "replayed_flushes_total",
			Help: "Flushes that regenerated uncommitted files left by a previous run.",
		}),
		tmpRemoved: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "abp_sink", Name: "tmp_files_removed_total", Help: "Leftover .tmp files removed on recovery.",
		}),
	}
	if reg != nil {
		reg.MustRegister(m.lag, m.rows, m.files, m.late, m.skewed, m.decodeErrors, m.deadLettered,
			m.flushSeconds, m.replays, m.tmpRemoved)
	}
	return m
}

// initTopics creates the per-topic error counters at 0, so the series exist
// before the first error: a healthy sink still exports them (the dashboard
// shows 0, not "no data"), and increase() in the SinkDeadLetters alert sees
// the first dead letter as 0 -> 1 instead of a new series.
func (m *metrics) initTopics(topics []string) {
	for _, t := range topics {
		m.late.WithLabelValues(t)
		m.skewed.WithLabelValues(t)
		m.decodeErrors.WithLabelValues(t)
		m.deadLettered.WithLabelValues(t)
	}
}
