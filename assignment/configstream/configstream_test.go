package configstream

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

func TestHubIgnoresOlderVersions(t *testing.T) {
	h := NewHub()
	if !h.Update(&abv1.ConfigSnapshot{Version: 2}) {
		t.Fatal("first update ignored")
	}
	_, ch := h.Current()
	if h.Update(&abv1.ConfigSnapshot{Version: 2}) || h.Update(&abv1.ConfigSnapshot{Version: 1}) {
		t.Fatal("older/equal version accepted")
	}
	select {
	case <-ch:
		t.Fatal("watchers woken for a stale version")
	default:
	}
	h.Update(&abv1.ConfigSnapshot{Version: 3})
	select {
	case <-ch:
	default:
		t.Fatal("watchers not woken")
	}
}

func startServer(t *testing.T, hub *Hub) abv1.ConfigServiceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	abv1.RegisterConfigServiceServer(gs, &Server{Hub: hub, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return abv1.NewConfigServiceClient(conn)
}

func recv(t *testing.T, s abv1.ConfigService_WatchConfigClient) int64 {
	t.Helper()
	type res struct {
		v   int64
		err error
	}
	ch := make(chan res, 1)
	go func() {
		m, err := s.Recv()
		ch <- res{m.GetSnapshot().GetVersion(), err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a snapshot")
		return 0
	}
}

func TestWatchConfigSendsCurrentThenUpdates(t *testing.T) {
	hub := NewHub()
	hub.Update(&abv1.ConfigSnapshot{Version: 5})
	client := startServer(t, hub)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Cold start: since=0 gets the current snapshot immediately.
	s, err := client.WatchConfig(ctx, &abv1.WatchConfigRequest{SinceVersion: 0, ClientId: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if v := recv(t, s); v != 5 {
		t.Fatalf("got v%d, want v5", v)
	}
	hub.Update(&abv1.ConfigSnapshot{Version: 6})
	if v := recv(t, s); v != 6 {
		t.Fatalf("got v%d, want v6", v)
	}

	// Reconnect with since=current: nothing until something newer exists.
	s2, err := client.WatchConfig(ctx, &abv1.WatchConfigRequest{SinceVersion: 6})
	if err != nil {
		t.Fatal(err)
	}
	hub.Update(&abv1.ConfigSnapshot{Version: 7})
	if v := recv(t, s2); v != 7 {
		t.Fatalf("got v%d, want v7 (v6 must not be resent)", v)
	}
}
