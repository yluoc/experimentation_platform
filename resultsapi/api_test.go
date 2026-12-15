package resultsapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yluoc/experimentation_platform/resultsapi/internal/testdb"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// now: three days of results (11-16..11-18) are due at 11-19 07:00.
var now = *ts("2026-11-19T07:00:00Z")

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%v\n%s", err, sql)
	}
}

// fixture: experiment 1 (registered, running, 40/60 split) with three days
// of results, an SRM on the last day; experiment 7 (registered, draft, no
// results); experiment 500 (results only, unregistered).
func fixture(t *testing.T) *pgxpool.Pool {
	pool := testdb.New(t)
	exec(t, pool, `INSERT INTO layers (key, salt) VALUES ('home', 'ls')`)
	exec(t, pool, `INSERT INTO experiments (id, key, layer_id, salt, owner, status, primary_metric, started_at, guardrails)
		OVERRIDING SYSTEM VALUE VALUES (1, 'feed', 1, 's1', 'feed-team', 'running', 'sessions', '2026-11-16T00:00:00Z',
		'{latency_per_session}')`)
	exec(t, pool, `INSERT INTO variants (experiment_id, key, is_control, split) VALUES
		(1, 'control', true, '[0,4000)'), (1, 'treatment', false, '[4000,10000)')`)
	exec(t, pool, `INSERT INTO experiments (id, key, layer_id, salt, owner) OVERRIDING SYSTEM VALUE
		VALUES (7, 'draft_exp', 1, 's7', 'x')`)
	for i, d := range []string{"2026-11-16", "2026-11-17", "2026-11-18"} {
		srm := i == 2
		trust := "'trusted'"
		reasons := "NULL"
		if srm {
			trust, reasons = "'untrusted'", "'{srm}'"
		}
		units := []int64{400, 700, 900}[i]
		for _, m := range []struct{ name, kind, role string }{
			{"sessions", "mean", "primary"}, {"latency_per_session", "mean", "guardrail"}, {"ctr", "ratio", "secondary"},
		} {
			exec(t, pool, fmt.Sprintf(`INSERT INTO results (experiment_id, experiment_key, variant, is_control, metric,
				metric_kind, metric_role, as_of_date, n, mean, srm_flag, srm_p_value, n_multi_variant, n_no_pre, alpha,
				trust_status, untrusted_reasons)
				VALUES (1, 'feed', 'control', true, '%s', '%s', '%s', '%s', %d, 1.0, %v, %v, 0, 0, 0.05, %s, %s)`,
				m.name, m.kind, m.role, d, units, srm, []float64{0.5, 0.2, 1e-6}[i], trust, reasons))
			exec(t, pool, fmt.Sprintf(`INSERT INTO results (experiment_id, experiment_key, variant, is_control, metric,
				metric_kind, metric_role, as_of_date, n, mean, control_n, control_mean, rel_effect, rel_ci_low, rel_ci_high,
				p_value, cuped_rel_effect, cuped_rel_ci_low, cuped_rel_ci_high, cuped_p_value, variance_reduction,
				decision_basis, always_valid_p, srm_flag, srm_p_value, n_multi_variant, n_no_pre, alpha, trust_status,
				untrusted_reasons, guardrail_status)
				VALUES (1, 'feed', 'treatment', false, '%s', '%s', '%s', '%s', %d, 1.1, %d, 1.0, 0.1, %v, 0.2,
				0.01, 0.1, 0.05, 0.15, 0.001, 0.4, 'cuped', 'NaN', %v, %v, 0, 0, 0.05, %s, %s, %s)`,
				m.name, m.kind, m.role, d, units*3/2, units, []float64{-0.1, 0.01, 0.02}[i], srm,
				[]float64{0.5, 0.2, 1e-6}[i], trust, reasons, map[bool]string{true: "'PASS'", false: "NULL"}[m.role == "guardrail"]))
		}
	}
	exec(t, pool, `INSERT INTO results (experiment_id, experiment_key, variant, is_control, metric, metric_kind,
		metric_role, as_of_date, n, srm_flag, n_multi_variant, n_no_pre, alpha)
		VALUES (500, 'sim_only', 'control', true, 'clicks', 'mean', 'primary', '2026-11-10', 10, false, 0, 0, 0.05)`)
	return pool
}

type client struct {
	t   *testing.T
	srv *httptest.Server
}

func newClient(t *testing.T, cfg Config) client {
	cfg.Now = func() time.Time { return now }
	cfg.Log = discard()
	srv := httptest.NewServer(Handler(cfg))
	t.Cleanup(srv.Close)
	return client{t, srv}
}

func (c client) get(path string, out any) int {
	c.t.Helper()
	resp, err := http.Get(c.srv.URL + path)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil && resp.StatusCode == 200 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			c.t.Fatalf("%s: %v", path, err)
		}
	}
	return resp.StatusCode
}

func TestAPI(t *testing.T) {
	c := newClient(t, Config{Pool: fixture(t)})

	var list []Summary
	if c.get("/api/experiments", &list) != 200 || len(list) != 3 {
		t.Fatalf("list: %+v", list)
	}
	byID := map[int64]Summary{}
	for _, s := range list {
		byID[s.ID] = s
	}
	feed := byID[1]
	if feed.Status != "running" || feed.Owner != "feed-team" || feed.Layer != "home" || feed.DaysRunning != 4 ||
		feed.StartedAt.Location() != time.UTC {
		t.Errorf("feed summary: %+v", feed)
	}
	if feed.Trust.Status != TrustUntrusted || !feed.Trust.SRMFlag || !feed.Untrusted || feed.Freshness.Stale {
		t.Errorf("feed trust/freshness: %+v %+v", feed.Trust, feed.Freshness)
	}
	if len(feed.Headline) != 1 || feed.Headline[0].Metric != "sessions" || feed.Headline[0].Effect.Basis != "cuped" ||
		feed.Headline[0].Effect.Direction != "positive" || feed.Headline[0].AlwaysValidP.Valid {
		t.Errorf("headline (NaN always-valid p must be null): %+v", feed.Headline)
	}
	if d := byID[7]; d.Status != "draft" || d.Trust.Status != TrustNoResults || d.Untrusted {
		t.Errorf("draft: %+v", d)
	}
	if u := byID[500]; u.Status != "unregistered" || u.Key != "sim_only" || u.PrimaryMetric != "clicks" {
		t.Errorf("unregistered: %+v", u)
	}

	// Results: newest date by default, a given date on request.
	var res ResultsResponse
	if c.get("/api/experiments/1/results", &res) != 200 {
		t.Fatal("results")
	}
	if res.AsOf.Format(time.DateOnly) != "2026-11-18" || len(res.AsOfDates) != 3 || len(res.Rows) != 6 {
		t.Fatalf("results: as_of %v dates %d rows %d", res.AsOf, len(res.AsOfDates), len(res.Rows))
	}
	if res.Rows[0].Metric != "sessions" || !res.Rows[0].IsControl || res.Rows[5].MetricRole != "secondary" &&
		res.Rows[5].MetricRole != "guardrail" {
		t.Errorf("row order: %s/%v ... %s", res.Rows[0].Metric, res.Rows[0].IsControl, res.Rows[5].MetricRole)
	}
	if res.Trust.Status != TrustUntrusted {
		t.Errorf("results trust: %+v", res.Trust)
	}
	if c.get("/api/experiments/1/results?as_of=2026-11-17", &res) != 200 || res.Trust.Status != TrustTrusted ||
		res.Rows[1].RelCILow.V != 0.01 {
		t.Errorf("as_of=11-17: %+v", res.Trust)
	}

	// Time series: the primary metric by default, treatment rows only.
	var tsr TimeseriesResponse
	if c.get("/api/experiments/1/timeseries", &tsr) != 200 || tsr.Metric != "sessions" || len(tsr.Points) != 3 ||
		len(tsr.Metrics) != 3 || tsr.Metrics[0] != "sessions" {
		t.Fatalf("timeseries: %+v", tsr)
	}
	if !tsr.Points[2].SRMFlag || tsr.Points[0].RelCILow.V != -0.1 || tsr.Points[0].CupedPValue.V != 0.001 {
		t.Errorf("points: %+v", tsr.Points)
	}
	if c.get("/api/experiments/1/timeseries?metric=ctr", &tsr) != 200 || tsr.MetricKind != "ratio" {
		t.Errorf("ratio metric: %+v", tsr)
	}

	// Health: expected split from the variants table, daily new units, SRM by day.
	var h HealthResponse
	if c.get("/api/experiments/1/health", &h) != 200 {
		t.Fatal("health")
	}
	if len(h.Variants) != 2 || h.Variants[0].ExpectedShare != 0.4 || h.Variants[1].ExpectedShare != 0.6 {
		t.Errorf("variants: %+v", h.Variants)
	}
	if len(h.Exposures) != 6 || h.Exposures[2].NewUnits != 300 || h.Exposures[3].NewUnits != 450 ||
		h.Exposures[3].Share.V != 0.6 {
		t.Errorf("exposures: %+v", h.Exposures)
	}
	if len(h.SRM) != 3 || h.SRM[0].Flag || !h.SRM[2].Flag || h.SRM[2].PValue.V != 1e-6 || h.ComputedAt == nil {
		t.Errorf("srm: %+v", h.SRM)
	}
}

func TestAPIErrors(t *testing.T) {
	c := newClient(t, Config{Pool: fixture(t)})
	for path, want := range map[string]int{
		"/api/experiments/abc":                         400,
		"/api/experiments/0/results":                   400,
		"/api/experiments/999":                         404,
		"/api/experiments/999/results":                 404,
		"/api/experiments/1/results?as_of=11/18/2026":  400,
		"/api/experiments/1/results?as_of=2026-01-01":  404,
		"/api/experiments/1/timeseries?metric=nothing": 404,
		"/api/experiments/7/timeseries":                404, // no results yet
		"/api/experiments/7/results":                   200, // draft: empty scorecard
		"/api/admin/experiments":                       503, // no admin URL configured
	} {
		if got := c.get(path, nil); got != want {
			t.Errorf("%s: %d, want %d", path, got, want)
		}
	}
}

// TestStaleData: a running experiment whose newest results are two days old
// gets the banner even though its checks passed.
func TestStaleData(t *testing.T) {
	pool := fixture(t)
	exec(t, pool, `DELETE FROM results WHERE as_of_date = '2026-11-18'`)
	c := newClient(t, Config{Pool: pool})
	c.srv.Config.Handler = Handler(Config{Pool: pool, Log: discard(), Now: func() time.Time { return now.AddDate(0, 0, 1) }})
	var s Summary
	if c.get("/api/experiments/1", &s) != 200 {
		t.Fatal("get")
	}
	if s.Trust.Status != TrustTrusted || !s.Freshness.Stale || s.Freshness.LagDays != 2 || !s.Untrusted {
		t.Fatalf("stale: %+v %+v", s.Trust, s.Freshness)
	}
}

// TestStatic: the built dashboard is served at / next to the API routes.
func TestStatic(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<html>dashboard</html>"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := newClient(t, Config{Static: dir})
	resp, err := http.Get(c.srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), "dashboard") {
		t.Fatalf("static: %d %s", resp.StatusCode, b)
	}
	if got := c.get("/api/healthz", nil); got != 200 {
		t.Fatalf("healthz next to static: %d", got)
	}
}

// TestAdminProxy: path rewrite, default actor, and the assignment service's
// status and message passed through unchanged (the ramp form shows them).
func TestAdminProxy(t *testing.T) {
	var gotPath, gotActor, gotBody string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotPath, gotActor, gotBody = r.URL.Path, r.Header.Get("X-Actor"), string(b)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":"unsafe change: ramp-down"}`)
	}))
	defer backend.Close()
	u, _ := url.Parse(backend.URL)
	c := newClient(t, Config{Admin: u})
	resp, err := http.Post(c.srv.URL+"/api/admin/experiments/3/ramp", "application/json",
		strings.NewReader(`{"allocation":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 409 || !strings.Contains(string(body), "ramp-down") {
		t.Errorf("status %d body %s", resp.StatusCode, body)
	}
	if gotPath != "/experiments/3/ramp" || gotActor != "dashboard" || gotBody != `{"allocation":[]}` {
		t.Errorf("forwarded %q actor %q body %q", gotPath, gotActor, gotBody)
	}
	backend.Close()
	if got := c.get("/api/admin/layers", nil); got != http.StatusBadGateway {
		t.Errorf("backend down: %d", got)
	}
}

// TestDirectionAndProvenance covers the phase 15 fields: metric_direction and
// verdict on rows and headlines (from metric_catalog), the provenance columns,
// and the provenance block with the producing and the newest pipeline run.
func TestDirectionAndProvenance(t *testing.T) {
	pool := fixture(t)
	exec(t, pool, `INSERT INTO metric_catalog (metric, kind, numerator, denominator, direction, tolerance, display, type)
		VALUES ('sessions', 'mean', 'sessions', NULL, 'higher_is_better', 0.02, 'Sessions per user', 'count'),
		       ('latency_per_session', 'ratio', 'latency_ms', 'sessions', 'lower_is_better', 0.02, 'Latency per session', 'ratio')`)
	exec(t, pool, `UPDATE results SET engine = 'sql', engine_version = 'duckdb 2.0.1', sql_version = 'abc123def456',
		run_date = '2026-11-18', input_fingerprint = 'fp-18' WHERE experiment_id = 1 AND as_of_date = '2026-11-18'`)
	exec(t, pool, `INSERT INTO pipeline_runs (run_date, input_fingerprint, engine, started_at, finished_at, status, run_id,
		trigger, input_files, input_bytes) VALUES
		('2026-11-18', 'fp-18', 'sql', '2026-11-19T02:00:00Z', '2026-11-19T02:01:00Z', 'success', 'scheduled__1', 'scheduled', 4, 100),
		('2026-11-18', 'fp-old', 'sql', '2026-11-19T01:00:00Z', '2026-11-19T01:01:00Z', 'success', 'manual__0', 'manual', 3, 90)`)
	exec(t, pool, `INSERT INTO pipeline_runs (run_date, input_fingerprint, engine, started_at, status, run_id, trigger,
		input_files, input_bytes, error) VALUES ('2026-11-19', 'fp-19', 'sql', '2026-11-19T06:00:00Z', 'failed',
		'late__1', 'late_data', 5, 120, 'freshness')`)
	c := newClient(t, Config{Pool: pool, SQLFilesURL: "https://example.test/sql"})

	var res ResultsResponse
	if c.get("/api/experiments/1/results", &res) != 200 {
		t.Fatal("results")
	}
	// Every treatment CI (CUPED basis) is above 0: good for a higher-is-better
	// metric, bad for a lower-is-better one, "changed" without a catalogue row.
	want := map[string][2]string{
		"sessions": {HigherIsBetter, "good"}, "latency_per_session": {LowerIsBetter, "bad"}, "ctr": {"", "changed"},
	}
	for _, r := range res.Rows {
		w := want[r.Metric]
		dir := ""
		if r.MetricDirection != nil {
			dir = *r.MetricDirection
		}
		wantVerdict := w[1]
		if r.IsControl {
			wantVerdict = "inconclusive" // no comparison on the control row
		}
		if dir != w[0] || r.Verdict != wantVerdict {
			t.Errorf("%s/%s: direction %q verdict %q, want %q %q", r.Metric, r.Variant, dir, r.Verdict, w[0], wantVerdict)
		}
		if r.Engine == nil || *r.Engine != "sql" || *r.EngineVersion != "duckdb 2.0.1" || *r.SQLVersion != "abc123def456" ||
			r.RunDate == nil || r.RunDate.Format(time.DateOnly) != "2026-11-18" || *r.InputFingerprint != "fp-18" {
			t.Errorf("%s/%s provenance: %v %v %v %v %v", r.Metric, r.Variant, r.Engine, r.EngineVersion, r.SQLVersion,
				r.RunDate, r.InputFingerprint)
		}
	}
	p := res.Provenance
	if p.WindowStart.Format(time.DateOnly) != "2026-11-16" || p.WindowEnd.Format(time.DateOnly) != "2026-11-18" ||
		*p.Engine != "sql" || *p.SQLVersion != "abc123def456" || *p.InputFingerprint != "fp-18" ||
		p.SQLFiles != "https://example.test/sql" {
		t.Errorf("provenance: %+v", p)
	}
	if b := p.ProducedBy; b == nil || b.RunID != "scheduled__1" || b.Status != "success" || b.FinishedAt == nil ||
		b.RunDate.Format(time.DateOnly) != "2026-11-18" {
		t.Errorf("produced_by: %+v", b)
	}
	if l := p.LastRun; l == nil || l.RunID != "late__1" || l.Status != "failed" || l.Error != "freshness" ||
		l.FinishedAt != nil || l.Trigger != "late_data" {
		t.Errorf("last_run: %+v", l)
	}

	// Rows loaded before phase 15: no provenance, no producing run; the newest run still shows.
	var old ResultsResponse
	if c.get("/api/experiments/1/results?as_of=2026-11-17", &old) != 200 {
		t.Fatal("results 11-17")
	}
	if p := old.Provenance; p.Engine != nil || p.RunDate != nil || p.ProducedBy != nil || p.LastRun == nil ||
		p.WindowEnd.Format(time.DateOnly) != "2026-11-17" {
		t.Errorf("provenance of pre-0007 rows: %+v", p)
	}

	// Headlines carry the verdict too.
	var s Summary
	if c.get("/api/experiments/1", &s) != 200 || len(s.Headline) != 1 || s.Headline[0].Effect.Verdict != "good" {
		t.Errorf("headline verdict: %+v", s.Headline)
	}
}
