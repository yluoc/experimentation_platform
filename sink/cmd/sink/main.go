// Command sink consumes exposures.v1 and metrics.v1 and writes hourly Parquet
// files partitioned by event time (docs/DESIGN.md §8).
//
//	sink -brokers localhost:19092 -out data -metrics :9102
//
// SIGINT/SIGTERM flush every buffer and commit before exiting.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yluoc/experimentation_platform/sink/consumer"
)

func main() {
	var (
		brokers  = flag.String("brokers", "localhost:19092", "comma-separated Kafka brokers")
		group    = flag.String("group", "abp-sink", "consumer group")
		topics   = flag.String("topics", "exposures.v1,metrics.v1", "comma-separated topics")
		out      = flag.String("out", "data", "output data root")
		dlq      = flag.String("dlq", "deadletter.v1", "dead-letter topic")
		maxRows  = flag.Int("max-rows", 200_000, "flush a partition at this many buffered rows")
		maxBytes = flag.Int("max-bytes", 32<<20, "flush a partition at about this many buffered bytes")
		maxAge   = flag.Duration("max-age", 30*time.Second, "flush a partition when its oldest row is this old")
		lateness = flag.Duration("lateness", 48*time.Hour, "events older than this vs ingest time go to late/")
		maxSkew  = flag.Duration("max-skew", time.Hour, "events this far ahead of ingest time are placed by ingest time")
		idleExit = flag.Duration("idle-exit", 0, "exit after a final flush once idle this long (0 = run forever)")
		metrics  = flag.String("metrics", ":9102", "Prometheus listen address (empty = off)")
		session  = flag.Duration("session-timeout", 45*time.Second, "consumer group session timeout")
		statsOut = flag.String("stats-out", "", "write a JSON summary (rows, files, counters, active seconds) here on exit")
	)
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	if *metrics != "" {
		srv := &http.Server{Addr: *metrics, Handler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("metrics server", "err", err)
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	start := time.Now()
	var tr consumer.Tracker
	err := consumer.Run(ctx, consumer.Config{
		Brokers: strings.Split(*brokers, ","), Group: *group, Topics: strings.Split(*topics, ","),
		Root: *out, DLQTopic: *dlq, MaxRows: *maxRows, MaxBytes: *maxBytes, MaxAge: *maxAge,
		Lateness: *lateness, MaxSkew: *maxSkew, IdleExit: *idleExit, Registerer: reg, Logger: log,
		KgoOpts: []kgo.Opt{kgo.SessionTimeout(*session)}, OnFlush: tr.OnFlush,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "sink:", err)
		os.Exit(1)
	}
	sum := tr.Summary()
	log.Info("sink stopped", "uptime", time.Since(start).Round(time.Millisecond), "rows", sum.Rows,
		"files", sum.Files, "active_seconds", sum.ActiveSeconds, "rows_per_second", int64(sum.RowsPerSecond))
	if *statsOut != "" {
		if err := writeStats(*statsOut, sum, reg); err != nil {
			fmt.Fprintln(os.Stderr, "sink: stats:", err)
			os.Exit(1)
		}
	}
}

// writeStats writes the tracker summary plus every abp_sink counter, keyed
// "name{label=value,...}".
func writeStats(path string, sum consumer.Summary, reg *prometheus.Registry) error {
	mfs, err := reg.Gather()
	if err != nil {
		return err
	}
	counters := map[string]float64{}
	for _, mf := range mfs {
		if !strings.HasPrefix(mf.GetName(), "abp_sink_") || mf.GetType() != dto.MetricType_COUNTER {
			continue
		}
		for _, m := range mf.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			counters[mf.GetName()+"{"+strings.Join(labels, ",")+"}"] = m.GetCounter().GetValue()
		}
	}
	b, err := json.MarshalIndent(map[string]any{"summary": sum, "counters": counters}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o600)
}
