package job

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/yluoc/experimentation_platform/guardrails/engine"
)

// Collector exports the runner's latest Stats and the actuator's counts as
// Prometheus metrics (namespace abp_guardrails).
type Collector struct {
	Runner  *Runner
	Actions interface {
		Counts() map[string]int64
		CircuitOpen() bool
	}
}

var (
	descEvents   = prometheus.NewDesc("abp_guardrails_events_total", "Events handled by the guardrail engine, by outcome.", []string{"kind"}, nil)
	descUnits    = prometheus.NewDesc("abp_guardrails_join_units", "Units in the exposure join state.", nil, nil)
	descPending  = prometheus.NewDesc("abp_guardrails_join_pending_events", "Untagged metric events waiting for their exposure.", nil, nil)
	descWM       = prometheus.NewDesc("abp_guardrails_watermark_timestamp_seconds", "Event-time watermark.", nil, nil)
	descCkBytes  = prometheus.NewDesc("abp_guardrails_checkpoint_bytes", "Size of the last checkpoint.", nil, nil)
	descCkSecs   = prometheus.NewDesc("abp_guardrails_checkpoint_seconds", "Duration of the last checkpoint.", nil, nil)
	descStatus   = prometheus.NewDesc("abp_guardrails_check_status", "Check status: 0 ok, 1 insufficient data, 2 triggered, 3 incident.", []string{"experiment", "check"}, nil)
	descP        = prometheus.NewDesc("abp_guardrails_check_p_value", "Always-valid p-value of the check (rate and SRM checks).", []string{"experiment", "check"}, nil)
	descActions  = prometheus.NewDesc("abp_guardrails_actions_total", "Actions taken by the guardrail bot.", []string{"action"}, nil)
	descCircuit  = prometheus.NewDesc("abp_guardrails_circuit_open", "1 while auto-kill is suspended by the circuit breaker.", nil, nil)
	descDecodeEr = prometheus.NewDesc("abp_guardrails_decode_errors_total", "Records that failed to decode.", nil, nil)
)

// Describe implements prometheus.Collector.
func (c Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descEvents, descUnits, descPending, descWM, descCkBytes, descCkSecs,
		descStatus, descP, descActions, descCircuit, descDecodeEr} {
		ch <- d
	}
}

func statusCode(s string) float64 {
	switch s {
	case engine.StatusOK:
		return 0
	case engine.StatusInsufficient:
		return 1
	case engine.StatusTriggered:
		return 2
	}
	return 3
}

// Collect implements prometheus.Collector.
func (c Collector) Collect(ch chan<- prometheus.Metric) {
	s := c.Runner.Stats()
	for k, v := range s.Counters {
		ch <- prometheus.MustNewConstMetric(descEvents, prometheus.CounterValue, float64(v), k)
	}
	ch <- prometheus.MustNewConstMetric(descUnits, prometheus.GaugeValue, float64(s.TrackedUnits))
	ch <- prometheus.MustNewConstMetric(descPending, prometheus.GaugeValue, float64(s.PendingEvents))
	if !s.Watermark.IsZero() {
		ch <- prometheus.MustNewConstMetric(descWM, prometheus.GaugeValue, float64(s.Watermark.Unix()))
	}
	ch <- prometheus.MustNewConstMetric(descCkBytes, prometheus.GaugeValue, float64(s.CheckpointBytes))
	ch <- prometheus.MustNewConstMetric(descCkSecs, prometheus.GaugeValue, s.CheckpointSecs)
	ch <- prometheus.MustNewConstMetric(descDecodeEr, prometheus.CounterValue, float64(s.DecodeErrors))
	for _, r := range s.Results {
		exp := strconv.FormatInt(r.ExpID, 10)
		ch <- prometheus.MustNewConstMetric(descStatus, prometheus.GaugeValue, statusCode(r.Status), exp, r.Check.Name)
		if r.Check.Type == engine.RateIncrease || r.Check.Type == engine.SRM {
			ch <- prometheus.MustNewConstMetric(descP, prometheus.GaugeValue, r.P, exp, r.Check.Name)
		}
	}
	if c.Actions != nil {
		for k, v := range c.Actions.Counts() {
			ch <- prometheus.MustNewConstMetric(descActions, prometheus.CounterValue, float64(v), k)
		}
		open := 0.0
		if c.Actions.CircuitOpen() {
			open = 1
		}
		ch <- prometheus.MustNewConstMetric(descCircuit, prometheus.GaugeValue, open)
	}
}
