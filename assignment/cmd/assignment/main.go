// Command assignment runs the admin HTTP API and the gRPC config stream.
//
//	DATABASE_URL=postgres://abp:abp@localhost:5432/abplatform assignment -http :8090 -grpc :9090
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/yluoc/experimentation_platform/assignment/admin"
	"github.com/yluoc/experimentation_platform/assignment/configstream"
	"github.com/yluoc/experimentation_platform/assignment/store"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

func main() {
	httpAddr := flag.String("http", ":8090", "admin HTTP listen address")
	grpcAddr := flag.String("grpc", ":9090", "gRPC (WatchConfig) listen address")
	dbURL := flag.String("db", os.Getenv("DATABASE_URL"), "Postgres URL (default $DATABASE_URL)")
	cooldown := flag.Duration("cooldown", 7*24*time.Hour, "how long released buckets stay unusable")
	resync := flag.Duration("resync", 30*time.Second, "reload the latest snapshot at least this often")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(*httpAddr, *grpcAddr, *dbURL, *cooldown, *resync, log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(httpAddr, grpcAddr, dbURL string, cooldown, resync time.Duration, log *slog.Logger) error {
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
	st := store.New(pool, cooldown)

	hub := configstream.NewHub()
	go configstream.Listen(ctx, pool, store.NotifyChannel, st, hub, resync, log)

	gs := grpc.NewServer()
	abv1.RegisterConfigServiceServer(gs, &configstream.Server{Hub: hub, Log: log})
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return err
	}
	go func() {
		if err := gs.Serve(lis); err != nil {
			log.Error("grpc server", "err", err)
			stop()
		}
	}()

	hs := &http.Server{Addr: httpAddr, Handler: admin.WithMetrics(admin.Handler(st, log)), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
			stop()
		}
	}()
	log.Info("assignment service started", "http", httpAddr, "grpc", grpcAddr)

	<-ctx.Done()
	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = hs.Shutdown(sctx)
	// Watch streams never end on their own, so GracefulStop is bounded; SDKs
	// keep their last-known-good snapshot and reconnect elsewhere.
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-sctx.Done():
		gs.Stop()
	}
	return nil
}
