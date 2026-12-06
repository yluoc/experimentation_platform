package resultsapi

import (
	"strings"
	"testing"
)

func TestLive(t *testing.T) {
	pool := fixture(t)
	exec(t, pool, `UPDATE experiments SET status = 'stopped', stopped_at = '2026-12-01T11:09:31Z', auto_kill_enabled = true WHERE id = 1`)
	// 70 minutes of windows for both variants; the newest is 11:09.
	exec(t, pool, `INSERT INTO guardrail_windows (experiment_id, variant, window_start, new_units, requests, errors, crashes, latency_p99_ms)
		SELECT 1, v, '2026-12-01T10:00:00Z'::timestamptz + make_interval(mins => m), 10, 1000, 10 * (m % 3), 0,
		       CASE WHEN m = 69 THEN NULL ELSE 120 END
		FROM generate_series(0, 69) m, unnest(ARRAY['control', 'treatment']) v`)
	exec(t, pool, `INSERT INTO guardrail_windows (experiment_id, variant, window_start, new_units, requests, errors, crashes)
		VALUES (1, 'control', '2026-12-01T11:10:00Z', 0, 0, 0, 0)`)
	exec(t, pool, `INSERT INTO guardrail_status (experiment_id, check_name, window_start, status, value, p_value, detail) VALUES
		(1, 'error_rate', '2026-12-01T11:08:00Z', 'ok', 0.001, 0.9, '{}'),
		(1, 'error_rate', '2026-12-01T11:09:00Z', 'triggered', 0.004, 0.001, '{"variant":"treatment"}'),
		(1, 'srm', '2026-12-01T11:09:00Z', 'insufficient_data', NULL, NULL, '{}')`)
	exec(t, pool, `INSERT INTO guardrail_actions (experiment_id, check_name, action, detected_at, stop_status, config_version, detail)
		VALUES (1, 'error_rate', 'kill', '2026-12-01T11:09:30Z', 'done', 9, '{"p_value":0.001}')`)
	exec(t, pool, `INSERT INTO config_versions (version, snapshot, snapshot_sha256, published_by)
		SELECT v, '', sha256(''), 't' FROM unnest(ARRAY[3, 9]) v`)
	exec(t, pool, `INSERT INTO audit_log (ts, actor, action, entity_type, entity_id, config_version, reason) VALUES
		('2026-12-01T10:00:00Z', 'owner', 'experiment.start', 'experiment', 1, 3, NULL),
		('2026-12-01T11:09:31Z', 'guardrail-bot', 'experiment.stop', 'experiment', 1, 9, '{"check":"error_rate"}'),
		('2026-12-01T11:09:32Z', 'owner', 'experiment.update', 'experiment', 1, NULL, NULL)`)

	c := newClient(t, Config{Pool: pool})
	var out LiveResponse
	if code := c.get("/api/experiments/1/live", &out); code != 200 {
		t.Fatalf("status %d", code)
	}
	if out.Status != "stopped" || !out.AutoKillEnabled || out.DryRun || out.Minutes != 60 {
		t.Errorf("header: %+v", out)
	}
	// The last 60 minutes before the newest window: 10:11..11:10 -> 59 x 2 + 1.
	if len(out.Windows) != 119 {
		t.Fatalf("windows: %d", len(out.Windows))
	}
	first, last := out.Windows[0], out.Windows[len(out.Windows)-1]
	if first.WindowStart.Format("15:04") != "10:11" || last.WindowStart.Format("15:04") != "11:10" {
		t.Errorf("window range %v..%v", first.WindowStart, last.WindowStart)
	}
	if last.ErrorRate.Valid || last.LatencyP99MS.Valid {
		t.Errorf("empty window: error rate and p99 must be null: %+v", last)
	}
	if w := out.Windows[0]; !w.ErrorRate.Valid || w.ErrorRate.V != float64(w.Errors)/1000 || w.LatencyP99MS.V != 120 {
		t.Errorf("window: %+v", w)
	}
	if len(out.Checks) != 2 || out.Checks[0].Check != "error_rate" || out.Checks[0].Status != "triggered" ||
		out.Checks[0].PValue.V != 0.001 || out.Checks[1].Value.Valid {
		t.Errorf("checks (newest per check): %+v", out.Checks)
	}
	// Timeline: newest first, update is not a lifecycle event.
	kinds := []string{}
	for _, e := range out.Timeline {
		kinds = append(kinds, e.Source+":"+e.Kind)
	}
	want := []string{"audit:experiment.stop", "guardrails:kill", "audit:experiment.start"}
	if len(kinds) != len(want) {
		t.Fatalf("timeline %v, want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("timeline %v, want %v", kinds, want)
		}
	}
	if k := out.Timeline[1]; k.Check != "error_rate" || k.ConfigVersion == nil || *k.ConfigVersion != 9 || k.Actor != "guardrail-bot" {
		t.Errorf("kill event: %+v", k)
	}
	if s := out.Timeline[0]; !strings.Contains(string(s.Detail), `"error_rate"`) || s.Actor != "guardrail-bot" {
		t.Errorf("stop event: %+v %s", s, s.Detail)
	}

	var short LiveResponse
	if c.get("/api/experiments/1/live?minutes=5", &short); len(short.Windows) != 9 {
		t.Errorf("minutes=5: %d windows", len(short.Windows))
	}
	if code := c.get("/api/experiments/999/live", nil); code != 404 {
		t.Errorf("missing experiment: %d", code)
	}
	if code := c.get("/api/experiments/abc/live", nil); code != 400 {
		t.Errorf("bad id: %d", code)
	}
	// An experiment without guardrail data: empty arrays, not nulls.
	var empty LiveResponse
	if c.get("/api/experiments/7/live", &empty) != 200 || empty.Windows == nil || empty.Checks == nil || len(empty.Timeline) != 0 {
		t.Errorf("no data: %+v", empty)
	}
}
