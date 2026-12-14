// Package e2e runs the assignment service in-process against a real Postgres
// (docker compose) and talks to it over real TCP with the Go SDK: admin HTTP
// -> Postgres transaction + NOTIFY -> listener -> gRPC stream -> SDK.
// Skipped unless ABP_TEST_DATABASE_URL is set (`make test-integration`).
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/yluoc/experimentation_platform/assignment/admin"
	"github.com/yluoc/experimentation_platform/assignment/configstream"
	"github.com/yluoc/experimentation_platform/assignment/internal/testdb"
	"github.com/yluoc/experimentation_platform/assignment/store"
	"github.com/yluoc/experimentation_platform/sdk/go/client"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

type env struct {
	http     *httptest.Server
	grpcAddr string
	grpc     *grpc.Server
	cancel   context.CancelFunc
}

func start(t *testing.T) *env {
	t.Helper()
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st := store.New(pool, 0)
	hub := configstream.NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	go configstream.Listen(ctx, pool, store.NotifyChannel, st, hub, 30*time.Second, log)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	abv1.RegisterConfigServiceServer(gs, &configstream.Server{Hub: hub, Log: log})
	go func() { _ = gs.Serve(lis) }()
	hs := httptest.NewServer(admin.Handler(st, log))
	e := &env{http: hs, grpcAddr: lis.Addr().String(), grpc: gs, cancel: cancel}
	t.Cleanup(func() { hs.Close(); gs.Stop(); cancel() })
	return e
}

// call sends a JSON request and decodes the response into out (if non-nil).
func (e *env) call(t *testing.T, method, path string, body any, out any) int {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, e.http.URL+path, r)
	req.Header.Set("X-Actor", "e2e")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if out != nil && resp.StatusCode < 300 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, path, raw, err)
		}
	}
	if m, ok := out.(*map[string]any); ok && resp.StatusCode >= 300 {
		_ = json.Unmarshal(raw, m)
	}
	return resp.StatusCode
}

func (e *env) mustCall(t *testing.T, method, path string, body, out any, want int) {
	t.Helper()
	if got := e.call(t, method, path, body, out); got != want {
		t.Fatalf("%s %s: status %d, want %d", method, path, got, want)
	}
}

type versioned struct {
	store.Experiment
	ConfigVersion int64 `json:"config_version"`
}

func experimentBody(layerID int64, key string, alloc ...map[string]int) map[string]any {
	return map[string]any{
		"key": key, "layer_id": layerID, "owner": "e2e", "primary_metric": "sessions",
		"variants": []map[string]any{
			{"key": "control", "is_control": true, "split": map[string]int{"start": 0, "end": 5000}},
			{"key": "treatment", "split": map[string]int{"start": 5000, "end": 10000}, "payload": map[string]any{"on": true}},
		},
		"allocation": alloc,
	}
}

func rng(s, e int) map[string]int { return map[string]int{"start": s, "end": e} }

// sdk connects a client whose OnConfig callback records arrival times.
type sdk struct {
	*client.Client
	mu      sync.Mutex
	arrived map[int64]time.Time
	notify  chan int64
}

func newSDK(t *testing.T, addr string) *sdk {
	t.Helper()
	s := &sdk{arrived: map[int64]time.Time{}, notify: make(chan int64, 1024)}
	c, err := client.New(client.Options{
		Target: addr, ClientID: "e2e",
		BackoffBase: 10 * time.Millisecond, BackoffMax: 200 * time.Millisecond,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnConfig: func(v int64) {
			now := time.Now()
			s.mu.Lock()
			s.arrived[v] = now
			s.mu.Unlock()
			s.notify <- v
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Client = c
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return s
}

// waitFor blocks until the SDK has installed version >= v.
func (s *sdk) waitFor(t *testing.T, v int64) time.Time {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		s.mu.Lock()
		at, ok := s.arrived[v]
		s.mu.Unlock()
		if ok {
			return at
		}
		if s.Version() > v {
			t.Fatalf("SDK skipped v%d (at v%d) while waiting for it", v, s.Version())
		}
		select {
		case <-s.notify:
		case <-deadline:
			t.Fatalf("SDK did not receive v%d within 10s (has v%d)", v, s.Version())
		}
	}
}

func TestPublishReachesSDK(t *testing.T) {
	e := start(t)
	s := newSDK(t, e.grpcAddr)

	var layer store.Layer
	e.mustCall(t, "POST", "/layers", map[string]any{"key": "home"}, &layer, 201)
	var exp store.Experiment
	e.mustCall(t, "POST", "/experiments", experimentBody(layer.ID, "checkout", rng(0, 2000)), &exp, 201)

	ctx := context.Background()
	u := eval.UnitContext{IDs: map[string]string{"user_id": "user-1"}}
	if _, in := s.GetVariant(ctx, "checkout", u); in {
		t.Fatal("draft visible to SDK")
	}

	var started versioned
	e.mustCall(t, "POST", fmt.Sprintf("/experiments/%d/start", exp.ID), nil, &started, 200)
	s.waitFor(t, started.ConfigVersion)

	// Count how many of 20k users are in the experiment at 20% allocation.
	inCount := func() (n int, variants map[string]string) {
		variants = map[string]string{}
		for i := 0; i < 20000; i++ {
			id := fmt.Sprintf("user-%d", i)
			if a, in := s.Snapshot().GetVariant("checkout", eval.UnitContext{IDs: map[string]string{"user_id": id}}); in {
				n++
				variants[id] = a.Variant
			}
		}
		return n, variants
	}
	n1, v1 := inCount()

	// Ramp 20% -> 50%: new units join, nobody moves.
	var ramped versioned
	e.mustCall(t, "POST", fmt.Sprintf("/experiments/%d/ramp", exp.ID),
		map[string]any{"allocation": []map[string]int{rng(0, 5000)}}, &ramped, 200)
	s.waitFor(t, ramped.ConfigVersion)
	n2, v2 := inCount()
	for id, v := range v1 {
		if v2[id] != v {
			t.Fatalf("unit %s moved from %s to %q after ramp-up", id, v, v2[id])
		}
	}
	t.Logf("units in experiment: %d at 20%%, %d at 50%% (of 20000)", n1, n2)
	if n2 <= n1 {
		t.Fatal("ramp-up added no units")
	}

	// Unsafe changes: 409 with the reason, and nothing is published.
	var errBody map[string]any
	code := e.call(t, "POST", fmt.Sprintf("/experiments/%d/ramp", exp.ID),
		map[string]any{"allocation": []map[string]int{rng(0, 4000)}}, &errBody)
	if code != 409 || !strings.Contains(fmt.Sprint(errBody["error"]), "ramp-down") {
		t.Fatalf("ramp-down: status %d body %v", code, errBody)
	}
	code = e.call(t, "PUT", fmt.Sprintf("/experiments/%d/variants", exp.ID), []map[string]any{
		{"key": "control", "is_control": true, "split": rng(0, 9000)},
		{"key": "treatment", "split": rng(9000, 10000), "payload": map[string]any{"on": true}},
	}, &errBody)
	if code != 409 || !strings.Contains(fmt.Sprint(errBody["error"]), "split changed") {
		t.Fatalf("split change: status %d body %v", code, errBody)
	}
	var latest map[string]any
	e.mustCall(t, "GET", "/config/latest", nil, &latest, 200)
	if latest["version"] != fmt.Sprint(ramped.ConfigVersion) {
		t.Fatalf("rejected change published something: latest=%v", latest["version"])
	}

	// Stop: the SDK stops placing units; the audit log has every step.
	var stopped versioned
	e.mustCall(t, "POST", fmt.Sprintf("/experiments/%d/stop", exp.ID), nil, &stopped, 200)
	s.waitFor(t, stopped.ConfigVersion)
	if _, in := s.GetVariant(ctx, "checkout", u); in {
		t.Fatal("stopped experiment still served")
	}
	var audit []store.AuditEntry
	e.mustCall(t, "GET", fmt.Sprintf("/audit?entity_type=experiment&entity_id=%d", exp.ID), nil, &audit, 200)
	if len(audit) != 4 {
		t.Fatalf("audit has %d entries, want 4 (create, start, ramp, stop)", len(audit))
	}
}

func TestSDKSurvivesServiceKill(t *testing.T) {
	e := start(t)
	s := newSDK(t, e.grpcAddr)
	var layer store.Layer
	e.mustCall(t, "POST", "/layers", map[string]any{"key": "home"}, &layer, 201)
	var exp store.Experiment
	e.mustCall(t, "POST", "/experiments", experimentBody(layer.ID, "exp", rng(0, 10000)), &exp, 201)
	var started versioned
	e.mustCall(t, "POST", fmt.Sprintf("/experiments/%d/start", exp.ID), nil, &started, 200)
	s.waitFor(t, started.ConfigVersion)

	ctx := context.Background()
	want := map[string]string{}
	for i := 0; i < 5000; i++ {
		id := fmt.Sprintf("u-%d", i)
		a, _ := s.GetVariant(ctx, "exp", eval.UnitContext{IDs: map[string]string{"user_id": id}})
		want[id] = a.Variant
	}

	e.grpc.Stop() // kill the config stream server
	e.http.Close()
	time.Sleep(500 * time.Millisecond) // reconnect attempts fail meanwhile

	for id, v := range want {
		a, in := s.GetVariant(ctx, "exp", eval.UnitContext{IDs: map[string]string{"user_id": id}})
		if !in || a.Variant != v {
			t.Fatalf("after kill: unit %s got %q/%v, want %q", id, a.Variant, in, v)
		}
	}
}

// TestPropagationLatency publishes 100 ramps through the admin API and
// measures the time from sending the HTTP request until the SDK has installed
// the resulting version. With ABP_BENCH_OUT set, raw results are appended
// there (used by `make bench`).
func TestPropagationLatency(t *testing.T) {
	const n = 100
	e := start(t)
	s := newSDK(t, e.grpcAddr)
	var layer store.Layer
	e.mustCall(t, "POST", "/layers", map[string]any{"key": "home"}, &layer, 201)
	var exp store.Experiment
	e.mustCall(t, "POST", "/experiments", experimentBody(layer.ID, "exp", rng(0, 10)), &exp, 201)
	var started versioned
	e.mustCall(t, "POST", fmt.Sprintf("/experiments/%d/start", exp.ID), nil, &started, 200)
	s.waitFor(t, started.ConfigVersion)

	lat := make([]time.Duration, 0, n)
	for i := 1; i <= n; i++ {
		body := map[string]any{"allocation": []map[string]int{rng(0, 10+10*i)}}
		t0 := time.Now()
		var r versioned
		e.mustCall(t, "POST", fmt.Sprintf("/experiments/%d/ramp", exp.ID), body, &r, 200)
		at := s.waitFor(t, r.ConfigVersion)
		lat = append(lat, at.Sub(t0))
	}
	sorted := append([]time.Duration(nil), lat...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pct := func(p float64) time.Duration { return sorted[int(p*float64(n-1)+0.5)] } // nearest rank
	summary := fmt.Sprintf("config propagation (admin POST /ramp -> SDK installed snapshot), n=%d publishes:\n"+
		"  min=%v p50=%v p90=%v p99=%v max=%v\n", n, sorted[0], pct(0.50), pct(0.90), pct(0.99), sorted[n-1])
	t.Log(summary)
	if out := os.Getenv("ABP_BENCH_OUT"); out != "" {
		var b strings.Builder
		b.WriteString(summary)
		_, _ = fmt.Fprintf(&b, "  GOMAXPROCS=%d; raw latencies (ms, in publish order):\n ", runtime.GOMAXPROCS(0))
		for i, d := range lat {
			_, _ = fmt.Fprintf(&b, " %.3f", float64(d.Microseconds())/1000)
			if (i+1)%10 == 0 {
				b.WriteString("\n ")
			}
		}
		b.WriteString("\n")
		f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644) //nolint:gosec // bench output path from Makefile
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(b.String()); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
