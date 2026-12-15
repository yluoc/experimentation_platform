// Command guardrails is the real-time guardrail job (docs/DESIGN.md §16):
// Kafka (exposures.v1, metrics.v1) -> in-memory windows and cumulative state
// -> always-valid checks every second -> guardrail_status in Postgres,
// alerts to the webhook, and auto-kill through the admin API.
//
//	guardrails -db postgres://abp:abp@localhost:5432/abplatform -brokers localhost:19092 \
//	    -admin http://127.0.0.1:8090 -webhook http://127.0.0.1:8765/ -metrics :9103
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/yluoc/experimentation_platform/guardrails/actions"
	"github.com/yluoc/experimentation_platform/guardrails/engine"
	"github.com/yluoc/experimentation_platform/guardrails/job"
)

func main() {
	var (
		db        = flag.String("db", envOr("DATABASE_URL", "postgres://abp:abp@localhost:5432/abplatform"), "Postgres URL")
		brokers   = flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:19092"), "Kafka brokers, comma separated")
		admin     = flag.String("admin", envOr("ADMIN_URL", "http://127.0.0.1:8090"), "assignment admin API")
		webhook   = flag.String("webhook", os.Getenv("ALERT_WEBHOOK"), "alert webhook URL (empty: log only)")
		dashboard = flag.String("dashboard", envOr("DASHBOARD_URL", "http://localhost:8091"), "dashboard base URL for alert links")
		metrics   = flag.String("metrics", ":9103", "Prometheus /metrics address (empty: off)")
		jobName   = flag.String("job", "guardrails", "checkpoint key")
		fromEnd   = flag.Bool("from-end", true, "without a checkpoint, start at the end of the topics (new traffic only)")
		ckEvery   = flag.Duration("checkpoint-every", 5*time.Second, "checkpoint interval")
		evalEvery = flag.Duration("eval-every", time.Second, "evaluation interval (wall clock)")
		watermark = flag.Duration("watermark", 2*time.Minute, "allowed event-time lateness")
		circuitN  = flag.Int("circuit-n", 3, "more than this many experiments triggering kills ...")
		circuitW  = flag.Duration("circuit-window", 10*time.Minute, "... within this window suspends auto-kill")
		cooldown  = flag.Duration("cooldown", 15*time.Minute, "repeat interval for alerts of one (experiment, check)")
	)
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *db)
	if err != nil {
		fatal(log, "postgres", err)
	}
	defer pool.Close()
	pg := job.PG{Pool: pool}
	if err := pg.Ping(ctx); err != nil {
		fatal(log, "postgres", err)
	}
	act := actions.New(job.AdminStopper{BaseURL: strings.TrimRight(*admin, "/"), Actor: "guardrail-bot"},
		job.Webhook{URL: *webhook}, pg, actions.Options{CircuitN: *circuitN, CircuitWindow: *circuitW,
			Cooldown: *cooldown, DashboardURL: strings.TrimRight(*dashboard, "/"), Log: log})
	if err := act.Init(ctx); err != nil {
		fatal(log, "load kills", err)
	}
	opts := engine.DefaultOptions()
	opts.Watermark = *watermark
	r := &job.Runner{
		Engine: engine.New(opts),
		Source: &job.Kafka{Brokers: strings.Split(*brokers, ","), Topics: []string{job.ExposureTopic, job.MetricTopic}, FromEnd: *fromEnd},
		Config: pg, Ckpt: pg, Out: pg, Actions: act,
		Opts: job.Options{Job: *jobName, CheckpointEvery: *ckEvery, EvalEvery: *evalEvery, Log: log},
	}
	if *metrics != "" {
		reg := prometheus.NewRegistry()
		reg.MustRegister(job.Collector{Runner: r, Actions: act})
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
		srv := &http.Server{Addr: *metrics, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("metrics server", "err", err)
			}
		}()
		defer func() { _ = srv.Close() }()
	}
	log.Info("guardrails running", "brokers", *brokers, "admin", *admin, "webhook", *webhook)
	if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fatal(log, "run", err)
	}
	log.Info("stopped; final checkpoint written")
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func fatal(log *slog.Logger, what string, err error) {
	log.Error(what, "err", err)
	os.Exit(1)
}
