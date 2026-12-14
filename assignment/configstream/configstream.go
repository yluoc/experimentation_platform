// Package configstream serves ConfigService.WatchConfig: SDKs receive the
// current snapshot on connect and every newer snapshot as it is published
// (docs/DESIGN.md §5).
package configstream

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/status"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Hub holds the latest snapshot and wakes watchers when it changes.
type Hub struct {
	mu      sync.Mutex
	cur     *abv1.ConfigSnapshot
	changed chan struct{} // closed and replaced on every update
}

// NewHub returns an empty hub.
func NewHub() *Hub { return &Hub{changed: make(chan struct{})} }

// Current returns the latest snapshot (nil before the first one) and a
// channel that is closed when a newer snapshot arrives.
func (h *Hub) Current() (*abv1.ConfigSnapshot, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cur, h.changed
}

// Update installs s if it is newer than the current snapshot. Older or equal
// versions are ignored, so out-of-order loads can never move SDKs backwards.
func (h *Hub) Update(s *abv1.ConfigSnapshot) bool {
	if s == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cur != nil && s.GetVersion() <= h.cur.GetVersion() {
		return false
	}
	h.cur = s
	close(h.changed)
	h.changed = make(chan struct{})
	return true
}

// Server implements abv1.ConfigServiceServer on top of a Hub.
type Server struct {
	abv1.UnimplementedConfigServiceServer
	Hub *Hub
	Log *slog.Logger
}

// WatchConfig streams snapshots newer than since_version. If several versions
// are published while a send is in flight, the watcher receives only the
// newest: snapshots are complete, so intermediate ones carry no extra
// information (DECISIONS.md D5).
func (s *Server) WatchConfig(req *abv1.WatchConfigRequest, stream abv1.ConfigService_WatchConfigServer) error {
	since := req.GetSinceVersion()
	ctx := stream.Context()
	s.Log.Debug("watch start", "client", req.GetClientId(), "since", since)
	for {
		snap, changed := s.Hub.Current()
		if snap != nil && snap.GetVersion() > since {
			if err := stream.Send(&abv1.WatchConfigResponse{Snapshot: snap}); err != nil {
				return err
			}
			since = snap.GetVersion()
			continue // something newer may have arrived during Send
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
}

// Loader loads the newest published snapshot (store.Store satisfies it).
type Loader interface {
	LatestSnapshot(ctx context.Context) (*abv1.ConfigSnapshot, error)
}

// Listen keeps the hub up to date: it LISTENs on channel, reloads the latest
// snapshot on every notification, and also reloads after (re)connecting and
// every resync interval, so a notification missed during a disconnect can
// only delay an update, never lose it. It returns when ctx is cancelled.
func Listen(ctx context.Context, pool *pgxpool.Pool, channel string, loader Loader, hub *Hub,
	resync time.Duration, log *slog.Logger) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := listenOnce(ctx, pool, channel, loader, hub, resync, log)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errResync) {
			backoff = 100 * time.Millisecond
			continue // routine: pgx closed the conn on the resync timeout
		}
		log.Warn("config listener disconnected; retrying", "err", err, "backoff", backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, 10*time.Second)
	}
}

// errResync ends a listen session after a resync timeout closed the connection.
var errResync = errors.New("resync")

func listenOnce(ctx context.Context, pool *pgxpool.Pool, channel string, loader Loader, hub *Hub,
	resync time.Duration, log *slog.Logger) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
		return err
	}
	reload := func() error {
		snap, err := loader.LatestSnapshot(ctx)
		if err != nil {
			return err
		}
		if hub.Update(snap) {
			log.Info("config loaded", "version", snap.GetVersion())
		}
		return nil
	}
	if err := reload(); err != nil {
		return err
	}
	for {
		wctx, cancel := context.WithTimeout(ctx, resync)
		_, err := conn.Conn().WaitForNotification(wctx)
		timedOut := err != nil && wctx.Err() != nil && ctx.Err() == nil
		cancel()
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil && !timedOut:
			return err // real connection error
		}
		// A notification, or a periodic resync: reload either way.
		if err := reload(); err != nil {
			return err
		}
		if timedOut && conn.Conn().IsClosed() {
			return errResync
		}
	}
}
