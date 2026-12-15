// Command resultsapi serves the results API (and optionally the built dashboard).
//
//	DATABASE_URL=postgres://abp:abp@localhost:5432/abplatform resultsapi -http :8091 \
//	    -admin http://127.0.0.1:8090 [-static dashboard/dist]
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yluoc/experimentation_platform/resultsapi"
)

func main() {
	addr := flag.String("http", ":8091", "listen address")
	dbURL := flag.String("db", os.Getenv("DATABASE_URL"), "Postgres URL (default $DATABASE_URL)")
	admin := flag.String("admin", "http://127.0.0.1:8090", "assignment admin API to proxy /api/admin/ to ('' = off)")
	static := flag.String("static", "", "directory to serve at / (the built dashboard)")
	grace := flag.Duration("freshness-grace", 6*time.Hour, "how long after midnight UTC yesterday's results are due")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(*addr, *dbURL, *admin, *static, *grace, log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(addr, dbURL, admin, static string, grace time.Duration, log *slog.Logger) error {
	if dbURL == "" {
		return errors.New("set -db or DATABASE_URL")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	cfg := resultsapi.Config{Pool: pool, Static: static, FreshnessGrace: grace, Log: log}
	if admin != "" {
		if cfg.Admin, err = url.Parse(admin); err != nil {
			return err
		}
	}
	hs := &http.Server{Addr: addr, Handler: resultsapi.WithMetrics(resultsapi.Handler(cfg), resultsapi.NewPipelineCollector(pool)), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
			stop()
		}
	}()
	log.Info("results API started", "http", addr, "admin", admin, "static", static)
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return hs.Shutdown(sctx)
}
