package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yluoc/experimentation_platform/guardrails/actions"
	"github.com/yluoc/experimentation_platform/guardrails/engine"
)

// PG implements ConfigSource, CheckpointStore, Output and actions.Store on
// the assignment database (migration 0004).
type PG struct{ Pool *pgxpool.Pool }

// Load returns every running experiment with its variants (weights from the
// split widths), safety switches and effective guardrail checks.
func (p PG) Load(ctx context.Context) ([]engine.Experiment, error) {
	rows, err := p.Pool.Query(ctx, `
		SELECT id, key, started_at, auto_kill_enabled, dry_run
		FROM experiments WHERE status = 'running' ORDER BY id`)
	if err != nil {
		return nil, err
	}
	exps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (engine.Experiment, error) {
		var e engine.Experiment
		err := r.Scan(&e.ID, &e.Key, &e.Start, &e.AutoKillEnabled, &e.DryRun)
		return e, err
	})
	if err != nil || len(exps) == 0 {
		return exps, err
	}
	byID := map[int64]*engine.Experiment{}
	ids := make([]int64, len(exps))
	for i := range exps {
		byID[exps[i].ID] = &exps[i]
		ids[i] = exps[i].ID
	}
	rows, err = p.Pool.Query(ctx, `
		SELECT experiment_id, key, is_control, upper(split) - lower(split)
		FROM variants WHERE experiment_id = ANY($1) ORDER BY experiment_id, lower(split)`, ids)
	if err != nil {
		return nil, err
	}
	var (
		id    int64
		v     engine.Variant
		width int
	)
	if _, err := pgx.ForEachRow(rows, []any{&id, &v.Key, &v.Control, &width}, func() error {
		v.Weight = float64(width) / 10000
		byID[id].Variants = append(byID[id].Variants, v)
		return nil
	}); err != nil {
		return nil, err
	}
	// Effective checks: the experiment's own row of a name replaces the default.
	rows, err = p.Pool.Query(ctx, `
		SELECT e.id, g.name, g.metric, g.type, g.threshold, g.alpha, g.min_sample, g.persistence_windows, g.action, g.enabled
		FROM unnest($1::bigint[]) AS e(id)
		CROSS JOIN LATERAL (
			SELECT DISTINCT ON (name) * FROM guardrails
			WHERE experiment_id = e.id OR experiment_id IS NULL
			ORDER BY name, experiment_id NULLS LAST) g
		ORDER BY e.id, g.name`, ids)
	if err != nil {
		return nil, err
	}
	var c engine.Check
	if _, err := pgx.ForEachRow(rows, []any{&id, &c.Name, &c.Metric, &c.Type, &c.Threshold, &c.Alpha, &c.MinSample,
		&c.Persistence, &c.Action, &c.Enabled}, func() error {
		byID[id].Checks = append(byID[id].Checks, c)
		return nil
	}); err != nil {
		return nil, err
	}
	return exps, nil
}

// LoadCheckpoint returns the job's last checkpoint (ok = false if none).
func (p PG) LoadCheckpoint(ctx context.Context, job string) (offsets map[string]int64, state []byte, ok bool, err error) {
	var raw []byte
	err = p.Pool.QueryRow(ctx, `SELECT offsets, state FROM guardrail_checkpoints WHERE job = $1`, job).Scan(&raw, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	err = json.Unmarshal(raw, &offsets)
	return offsets, state, err == nil, err
}

// SaveCheckpoint writes the state and the offsets it covers in one statement
// (one transaction).
func (p PG) SaveCheckpoint(ctx context.Context, job string, offsets map[string]int64, state []byte) error {
	b, err := json.Marshal(offsets)
	if err != nil {
		return err
	}
	_, err = p.Pool.Exec(ctx, `
		INSERT INTO guardrail_checkpoints (job, offsets, state, updated_at) VALUES ($1, $2, $3, now())
		ON CONFLICT (job) DO UPDATE SET offsets = EXCLUDED.offsets, state = EXCLUDED.state, updated_at = now()`,
		job, b, state)
	return err
}

// WriteWindows upserts closed windows (idempotent on replay).
func (p PG) WriteWindows(ctx context.Context, ws []engine.Window) error {
	if len(ws) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, w := range ws {
		b.Queue(`
			INSERT INTO guardrail_windows (experiment_id, variant, window_start, new_units, requests, errors, crashes, latency_p99_ms)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (experiment_id, variant, window_start) DO UPDATE SET
				new_units = EXCLUDED.new_units, requests = EXCLUDED.requests, errors = EXCLUDED.errors,
				crashes = EXCLUDED.crashes, latency_p99_ms = EXCLUDED.latency_p99_ms`,
			w.ExpID, w.Variant, w.Start, w.Counts.Units, w.Counts.Requests, w.Counts.Errors, w.Counts.Crashes,
			nullF(w.Counts.Lat.Quantile(0.99)))
	}
	return p.Pool.SendBatch(ctx, b).Close()
}

// WriteStatus upserts one guardrail_status row per (experiment, check,
// event-time minute); the newest evaluation within a minute wins.
func (p PG) WriteStatus(ctx context.Context, rs []engine.Result) error {
	if len(rs) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, r := range rs {
		d := map[string]any{"variant": r.Variant}
		for k, v := range r.Detail {
			d[k] = nullF(v)
		}
		dj, err := json.Marshal(d)
		if err != nil {
			return err
		}
		b.Queue(`
			INSERT INTO guardrail_status (experiment_id, check_name, window_start, status, value, p_value, detail, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, now())
			ON CONFLICT (experiment_id, check_name, window_start) DO UPDATE SET
				status = EXCLUDED.status, value = EXCLUDED.value, p_value = EXCLUDED.p_value,
				detail = EXCLUDED.detail, updated_at = now()`,
			r.ExpID, r.Check.Name, r.Minute, r.Status, nullF(r.Value), nullF(r.P), dj)
	}
	return p.Pool.SendBatch(ctx, b).Close()
}

func nullF(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}

// ---- actions.Store

// ClaimKill inserts the experiment's kill row (pending) unless one exists.
func (p PG) ClaimKill(ctx context.Context, r actions.Record) (int64, bool, error) {
	d, err := json.Marshal(r.Detail)
	if err != nil {
		return 0, false, err
	}
	var id int64
	err = p.Pool.QueryRow(ctx, `
		INSERT INTO guardrail_actions (experiment_id, check_name, action, event_time, detail, stop_status, stop_requested_at)
		VALUES ($1, $2, 'kill', $3, $4, 'pending', now())
		ON CONFLICT (experiment_id) WHERE action = 'kill' DO NOTHING
		RETURNING id`, r.ExpID, r.Check, nullT(r.EventTime), d).Scan(&id)
	if err == nil {
		return id, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, false, err
	}
	var status string
	err = p.Pool.QueryRow(ctx, `
		UPDATE guardrail_actions SET stop_requested_at = now()
		WHERE experiment_id = $1 AND action = 'kill' RETURNING id, stop_status`, r.ExpID).Scan(&id, &status)
	return id, status == "done", err
}

// FinishKill records the outcome of the stop call.
func (p PG) FinishKill(ctx context.Context, id, version int64, stopErr error) error {
	status, msg := "done", ""
	if stopErr != nil {
		status, msg = "failed", stopErr.Error()
	}
	var v *int64
	if version > 0 {
		v = &version
	}
	_, err := p.Pool.Exec(ctx, `
		UPDATE guardrail_actions SET stop_status = $2, stop_completed_at = now(), config_version = $3, error = NULLIF($4, '')
		WHERE id = $1`, id, status, v, msg)
	return err
}

// Insert records a non-kill action.
func (p PG) Insert(ctx context.Context, r actions.Record) error {
	d, err := json.Marshal(r.Detail)
	if err != nil {
		return err
	}
	_, err = p.Pool.Exec(ctx, `
		INSERT INTO guardrail_actions (experiment_id, check_name, action, event_time, detail)
		VALUES ($1, $2, $3, $4, $5)`, r.ExpID, r.Check, r.Action, nullT(r.EventTime), d)
	return err
}

// KilledExperiments lists experiments whose kill completed.
func (p PG) KilledExperiments(ctx context.Context) ([]int64, error) {
	rows, err := p.Pool.Query(ctx, `SELECT experiment_id FROM guardrail_actions WHERE action = 'kill' AND stop_status = 'done'`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func nullT(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// Ping fails fast when the schema is missing.
func (p PG) Ping(ctx context.Context) error {
	var n int
	if err := p.Pool.QueryRow(ctx, `SELECT count(*) FROM guardrails WHERE experiment_id IS NULL`).Scan(&n); err != nil {
		return fmt.Errorf("guardrail schema missing (run make migrate): %w", err)
	}
	return nil
}
