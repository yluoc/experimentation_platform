package resultsapi

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// WithMetrics serves Prometheus metrics at /metrics (Go runtime, process,
// request count and latency by method and status code, and any extra
// collectors, e.g. a PipelineCollector) and h for every other path. Each call
// uses its own registry, so tests can build several handlers.
func WithMetrics(h http.Handler, extra ...prometheus.Collector) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	reg.MustRegister(extra...)
	labels := prometheus.Labels{"service": "resultsapi"}
	reqs := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "abp_http_requests_total", Help: "HTTP requests served.", ConstLabels: labels,
	}, []string{"code", "method"})
	dur := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "abp_http_request_duration_seconds", Help: "HTTP request latency.", ConstLabels: labels,
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14), // 0.5 ms .. 4 s
	}, []string{"code", "method"})
	reg.MustRegister(reqs, dur)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/", promhttp.InstrumentHandlerDuration(dur, promhttp.InstrumentHandlerCounter(reqs, h)))
	return mux
}
