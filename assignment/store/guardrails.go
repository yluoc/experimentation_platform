package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Guardrail is one real-time guardrail check (migration 0004, DESIGN.md §16).
// ExperimentID nil means a default applied to every experiment.
type Guardrail struct {
	ID                 int64   `json:"id,omitempty"`
	ExperimentID       *int64  `json:"experiment_id"`
	Name               string  `json:"name"`
	Metric             string  `json:"metric"`
	Type               string  `json:"type"`
	Threshold          float64 `json:"threshold"`
	Alpha              float64 `json:"alpha"`
	MinSample          int64   `json:"min_sample"`
	PersistenceWindows int     `json:"persistence_windows"`
	Action             string  `json:"action"`
	Enabled            bool    `json:"enabled"`
}

// GuardrailSettings are the per-experiment safety switches. Nil fields are
// left unchanged.
type GuardrailSettings struct {
	AutoKillEnabled *bool `json:"auto_kill_enabled"`
	DryRun          *bool `json:"dry_run"`
}

// SetGuardrailSettings changes auto_kill_enabled and/or dry_run. They are not
// part of the published config, so nothing is published; the change is audited.
func (s *Store) SetGuardrailSettings(ctx context.Context, actor string, id int64, in GuardrailSettings) (Experiment, error) {
	var out Experiment
	err := s.write(ctx, func(tx pgx.Tx) error {
		before, err := getExperiment(ctx, tx, id, true)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE experiments SET auto_kill_enabled = COALESCE($2, auto_kill_enabled),
			                       dry_run = COALESCE($3, dry_run), updated_at = now()
			WHERE id = $1`, id, in.AutoKillEnabled, in.DryRun); err != nil {
			return err
		}
		if out, err = getExperiment(ctx, tx, id, false); err != nil {
			return err
		}
		type sw struct {
			AutoKillEnabled bool `json:"auto_kill_enabled"`
			DryRun          bool `json:"dry_run"`
		}
		return audit(ctx, tx, actor, "experiment.guardrail_settings", "experiment", id,
			sw{before.AutoKillEnabled, before.DryRun}, sw{out.AutoKillEnabled, out.DryRun}, nil)
	})
	return out, err
}

const guardrailCols = `id, experiment_id, name, metric, type, threshold, alpha, min_sample, persistence_windows, action, enabled`

func scanGuardrail(r pgx.CollectableRow) (Guardrail, error) {
	var g Guardrail
	err := r.Scan(&g.ID, &g.ExperimentID, &g.Name, &g.Metric, &g.Type, &g.Threshold, &g.Alpha,
		&g.MinSample, &g.PersistenceWindows, &g.Action, &g.Enabled)
	return g, err
}

// EffectiveGuardrails returns the checks that apply to an experiment: every
// default, replaced by the experiment's own row of the same name, plus the
// experiment's extra rows. Disabled checks are included (Enabled = false).
func (s *Store) EffectiveGuardrails(ctx context.Context, id int64) ([]Guardrail, error) {
	if _, err := getExperiment(ctx, s.pool, id, false); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (name) `+guardrailCols+`
		FROM guardrails WHERE experiment_id = $1 OR experiment_id IS NULL
		ORDER BY name, experiment_id NULLS LAST`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanGuardrail)
}

// PutGuardrails replaces an experiment's own guardrail rows (overrides and
// additions). Defaults are not touched. Allowed in any status: guardrails
// only decide alerts and kills, never assignment.
func (s *Store) PutGuardrails(ctx context.Context, actor string, id int64, gs []Guardrail) ([]Guardrail, error) {
	for _, g := range gs {
		if g.Name == "" || g.Metric == "" || g.Type == "" || g.Action == "" {
			return nil, invalid("guardrail needs name, metric, type and action")
		}
	}
	err := s.write(ctx, func(tx pgx.Tx) error {
		if _, err := getExperiment(ctx, tx, id, true); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT `+guardrailCols+` FROM guardrails WHERE experiment_id = $1 ORDER BY name`, id)
		if err != nil {
			return err
		}
		before, err := pgx.CollectRows(rows, scanGuardrail)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM guardrails WHERE experiment_id = $1`, id); err != nil {
			return err
		}
		for _, g := range gs {
			alpha := g.Alpha
			if alpha == 0 {
				alpha = 0.01
			}
			pw := g.PersistenceWindows
			if pw == 0 {
				pw = 1
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO guardrails (experiment_id, name, metric, type, threshold, alpha, min_sample,
				                        persistence_windows, action, enabled)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
				id, g.Name, g.Metric, g.Type, g.Threshold, alpha, g.MinSample, pw, g.Action, g.Enabled); err != nil {
				return err
			}
		}
		return audit(ctx, tx, actor, "experiment.guardrails", "experiment", id, before, gs, nil)
	})
	if err != nil {
		return nil, err
	}
	return s.EffectiveGuardrails(ctx, id)
}
