package job

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yluoc/experimentation_platform/guardrails/actions"
	"github.com/yluoc/experimentation_platform/guardrails/engine"
	"github.com/yluoc/experimentation_platform/guardrails/internal/testdb"
)

func pgExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%v\n%s", err, sql)
	}
}

// fixture: experiment 1 running 30/70 with auto-kill on and an override of
// error_rate; experiment 2 a draft (not loaded).
func pgFixture(t *testing.T) PG {
	pool := testdb.New(t)
	pgExec(t, pool, `INSERT INTO layers (key, salt) VALUES ('home', 'ls')`)
	pgExec(t, pool, `INSERT INTO experiments (id, key, layer_id, salt, owner, status, started_at, auto_kill_enabled)
		OVERRIDING SYSTEM VALUE VALUES (1, 'feed', 1, 's1', 'o', 'running', '2026-12-01T00:00:00Z', true),
		                               (2, 'draft', 1, 's2', 'o', 'draft', NULL, false)`)
	pgExec(t, pool, `INSERT INTO variants (experiment_id, key, is_control, split) VALUES
		(1, 'treatment', false, '[3000,10000)'), (1, 'control', true, '[0,3000)'), (2, 'control', true, '[0,10000)')`)
	pgExec(t, pool, `INSERT INTO guardrails (experiment_id, name, metric, type, threshold, alpha, min_sample, persistence_windows, action, enabled)
		VALUES (1, 'error_rate', 'error', 'rate_increase', 0.02, 0.05, 10, 1, 'alert', true)`)
	return PG{Pool: pool}
}

func TestPGLoad(t *testing.T) {
	p := pgFixture(t)
	exps, err := p.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(exps) != 1 || exps[0].ID != 1 || !exps[0].AutoKillEnabled || exps[0].DryRun {
		t.Fatalf("running experiments: %+v", exps)
	}
	e := exps[0]
	if len(e.Variants) != 2 || e.Variants[0].Key != "control" || !e.Variants[0].Control ||
		e.Variants[0].Weight != 0.3 || e.Variants[1].Weight != 0.7 {
		t.Fatalf("variants: %+v", e.Variants)
	}
	checks := map[string]engine.Check{}
	for _, c := range e.Checks {
		checks[c.Name] = c
	}
	if len(checks) != 5 {
		t.Fatalf("checks: %+v", e.Checks)
	}
	if c := checks["error_rate"]; c.Threshold != 0.02 || c.Action != "alert" || c.MinSample != 10 {
		t.Errorf("override not applied: %+v", c)
	}
	if c := checks["latency_p99"]; c.Threshold != 1.5 || c.Persistence != 3 || c.Action != "auto_kill" {
		t.Errorf("default latency_p99: %+v", c)
	}
}

func TestPGCheckpointRoundTrip(t *testing.T) {
	p := pgFixture(t)
	ctx := context.Background()
	if _, _, ok, err := p.LoadCheckpoint(ctx, "j"); ok || err != nil {
		t.Fatalf("empty: ok=%v err=%v", ok, err)
	}
	for i, off := range []int64{10, 20} {
		if err := p.SaveCheckpoint(ctx, "j", map[string]int64{"metrics.v1/0": off}, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	offs, st, ok, err := p.LoadCheckpoint(ctx, "j")
	if err != nil || !ok || offs["metrics.v1/0"] != 20 || len(st) != 1 || st[0] != 1 {
		t.Fatalf("checkpoint: %v %v %v %v", offs, st, ok, err)
	}
	if _, _, ok, _ := p.LoadCheckpoint(ctx, "other"); ok {
		t.Fatal("checkpoints are per job")
	}
}

// Outputs are upserts: replaying a window or status after a restart
// overwrites the row instead of adding one.
func TestPGOutputsAreIdempotent(t *testing.T) {
	p := pgFixture(t)
	ctx := context.Background()
	m0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	w := engine.Window{ExpID: 1, Variant: "treatment", Start: m0, Counts: engine.Counts{Units: 5, Requests: 100, Errors: 3}}
	w.Counts.Lat.Add(50, 100)
	for i := 0; i < 2; i++ {
		if err := p.WriteWindows(ctx, []engine.Window{w}); err != nil {
			t.Fatal(err)
		}
	}
	r := engine.Result{ExpID: 1, Check: engine.Check{Name: "error_rate"}, Status: "ok", Minute: m0, Value: 0.001, P: 1,
		Detail: map[string]float64{"n": 100}}
	if err := p.WriteStatus(ctx, []engine.Result{r}); err != nil {
		t.Fatal(err)
	}
	r.Status, r.P = "triggered", 0.001
	if err := p.WriteStatus(ctx, []engine.Result{r}); err != nil {
		t.Fatal(err)
	}
	var n int
	var p99 float64
	var status string
	_ = p.Pool.QueryRow(ctx, `SELECT count(*), max(latency_p99_ms) FROM guardrail_windows`).Scan(&n, &p99)
	if n != 1 || p99 < 49 || p99 > 51 {
		t.Errorf("windows: %d rows, p99 %v", n, p99)
	}
	_ = p.Pool.QueryRow(ctx, `SELECT count(*), max(status) FROM guardrail_status`).Scan(&n, &status)
	if n != 1 || status != "triggered" {
		t.Errorf("status: %d rows, newest %q", n, status)
	}
}

// One kill per experiment, enforced by the database: a second claim gets the
// same row; after it is done, claims report done; a failed stop is retried.
func TestPGClaimKillIsIdempotent(t *testing.T) {
	p := pgFixture(t)
	ctx := context.Background()
	rec := actions.Record{ExpID: 1, Check: "error_rate", Action: actions.ActKill, Detail: map[string]any{"p": 0.001}}
	id1, done, err := p.ClaimKill(ctx, rec)
	if err != nil || done {
		t.Fatalf("first claim: %v %v", done, err)
	}
	if err := p.FinishKill(ctx, id1, 0, errors.New("admin API down")); err != nil {
		t.Fatal(err)
	}
	if ids, _ := p.KilledExperiments(ctx); len(ids) != 0 {
		t.Fatalf("failed kill listed as done: %v", ids)
	}
	id2, done, err := p.ClaimKill(ctx, rec)
	if err != nil || done || id2 != id1 {
		t.Fatalf("retry claim: id %d (first %d) done %v err %v", id2, id1, done, err)
	}
	if err := p.FinishKill(ctx, id2, 7, nil); err != nil {
		t.Fatal(err)
	}
	if _, done, err := p.ClaimKill(ctx, rec); err != nil || !done {
		t.Fatalf("claim after done: %v %v", done, err)
	}
	if ids, _ := p.KilledExperiments(ctx); len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("killed: %v", ids)
	}
	var n int
	var version int64
	_ = p.Pool.QueryRow(ctx, `SELECT count(*), max(config_version) FROM guardrail_actions WHERE action = 'kill'`).Scan(&n, &version)
	if n != 1 || version != 7 {
		t.Fatalf("kill rows %d, config_version %d", n, version)
	}
	// The unique index holds even for a direct insert.
	if _, err := p.Pool.Exec(ctx, `INSERT INTO guardrail_actions (experiment_id, check_name, action) VALUES (1, 'x', 'kill')`); err == nil {
		t.Fatal("second kill row accepted")
	}
	// Non-kill actions are plain inserts.
	for i := 0; i < 2; i++ {
		if err := p.Insert(ctx, actions.Record{ExpID: 1, Check: "srm", Action: actions.ActAlert}); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}
