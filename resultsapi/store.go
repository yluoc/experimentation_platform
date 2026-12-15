package resultsapi

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errNotFound = errors.New("not found")

// rowColumns is the select list scanned by scanRow.
const rowColumns = `as_of_date, variant, is_control, metric, metric_kind, metric_role, n, mean,
	control_n, control_mean, abs_effect, abs_ci_low, abs_ci_high, rel_effect, rel_ci_low,
	rel_ci_high, p_value, cuped_mean, cuped_control_mean, cuped_abs_effect, cuped_abs_ci_low,
	cuped_abs_ci_high, cuped_rel_effect, cuped_rel_ci_low, cuped_rel_ci_high, cuped_p_value,
	variance_reduction, decision_basis, p_value_bh, always_valid_p, srm_p_value, srm_flag,
	guardrail_status, n_multi_variant, n_no_pre, alpha, trust_status, untrusted_reasons, computed_at,
	(SELECT c.direction FROM metric_catalog c WHERE c.metric = results.metric) AS metric_direction,
	engine, engine_version, sql_version, run_date, input_fingerprint`

// rowOrder: primary, secondary, guardrail; then metric; control first.
const rowOrder = `as_of_date,
	CASE metric_role WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END,
	metric, NOT is_control, variant`

func scanRow(r pgx.CollectableRow) (Row, error) {
	return scanRowWith(r)
}

// scanRowWith scans rowColumns, after any leading destinations.
func scanRowWith(r pgx.CollectableRow, lead ...any) (Row, error) {
	var x Row
	var asOf time.Time
	var runDate *time.Time
	nums := []*Num{&x.Mean, &x.ControlMean, &x.AbsEffect, &x.AbsCILow, &x.AbsCIHigh, &x.RelEffect,
		&x.RelCILow, &x.RelCIHigh, &x.PValue, &x.CupedMean, &x.CupedControlMean, &x.CupedAbsEffect,
		&x.CupedAbsCILow, &x.CupedAbsCIHigh, &x.CupedRelEffect, &x.CupedRelCILow, &x.CupedRelCIHigh,
		&x.CupedPValue, &x.VarianceReduct, &x.PValueBH, &x.AlwaysValidP, &x.SRMPValue}
	f := make([]*float64, len(nums))
	dest := append(lead, &asOf, &x.Variant, &x.IsControl, &x.Metric, &x.MetricKind, &x.MetricRole, &x.N, &f[0],
		&x.ControlN, &f[1], &f[2], &f[3], &f[4], &f[5], &f[6],
		&f[7], &f[8], &f[9], &f[10], &f[11], &f[12],
		&f[13], &f[14], &f[15], &f[16], &f[17],
		&f[18], &x.DecisionBasis, &f[19], &f[20], &f[21], &x.SRMFlag,
		&x.GuardrailStatus, &x.NMultiVariant, &x.NNoPre, &x.Alpha, &x.TrustStatus, &x.UntrustedReasons, &x.ComputedAt,
		&x.MetricDirection, &x.Engine, &x.EngineVersion, &x.SQLVersion, &runDate, &x.InputFingerprint)
	if err := r.Scan(dest...); err != nil {
		return x, err
	}
	x.AsOf = day(asOf)
	if runDate != nil {
		d := day(*runDate)
		x.RunDate = &d
	}
	x.ComputedAt = x.ComputedAt.UTC()
	for i, dst := range nums {
		*dst = num(f[i])
	}
	if x.UntrustedReasons == nil {
		x.UntrustedReasons = []string{}
	}
	x.Verdict = x.DecisionEffect().Verdict
	return x, nil
}

type store struct{ pool *pgxpool.Pool }

// summaries returns every registered experiment plus experiments that only
// have results (simulated runs that were never registered), without the
// derived fields.
func (s store) summaries(ctx context.Context, id int64) ([]Summary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT e.id, e.key, e.status, e.owner, l.key, e.description, e.hypothesis,
		       COALESCE(e.primary_metric, ''), e.guardrails, e.started_at, e.stopped_at, e.source
		FROM experiments e JOIN layers l ON l.id = e.layer_id
		WHERE $1 = 0 OR e.id = $1
		UNION ALL
		SELECT r.experiment_id, min(r.experiment_key), 'unregistered', '', '', '', '',
		       COALESCE(min(r.metric) FILTER (WHERE r.metric_role = 'primary'), ''), '{}'::text[], NULL, NULL, 'native'
		FROM results r
		WHERE ($1 = 0 OR r.experiment_id = $1)
		  AND NOT EXISTS (SELECT 1 FROM experiments e WHERE e.id = r.experiment_id)
		GROUP BY r.experiment_id
		ORDER BY 1`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Summary, error) {
		var x Summary
		err := r.Scan(&x.ID, &x.Key, &x.Status, &x.Owner, &x.Layer, &x.Description, &x.Hypothesis,
			&x.PrimaryMetric, &x.Guardrails, &x.StartedAt, &x.StoppedAt, &x.Source)
		x.StartedAt, x.StoppedAt = utc(x.StartedAt), utc(x.StoppedAt)
		return x, err
	})
}

// latestRows returns, per experiment, the rows of its newest as-of date.
func (s store) latestRows(ctx context.Context, id int64) (map[int64][]Row, error) {
	rows, err := s.pool.Query(ctx, `SELECT experiment_id, `+rowColumns+` FROM results
		WHERE (experiment_id, as_of_date) IN (
			SELECT experiment_id, max(as_of_date) FROM results
			WHERE $1 = 0 OR experiment_id = $1 GROUP BY experiment_id)
		ORDER BY experiment_id, `+rowOrder, id)
	if err != nil {
		return nil, err
	}
	out := map[int64][]Row{}
	_, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (struct{}, error) {
		var eid int64
		x, err := scanRowWith(r, &eid)
		if err == nil {
			out[eid] = append(out[eid], x)
		}
		return struct{}{}, err
	})
	return out, err
}

// rows returns the rows of one experiment at one as-of date.
func (s store) rows(ctx context.Context, id int64, asOf time.Time) ([]Row, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+rowColumns+` FROM results
		WHERE experiment_id = $1 AND as_of_date = $2 ORDER BY `+rowOrder, id, asOf)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

// metricRows returns every as-of date of one metric (all variants).
func (s store) metricRows(ctx context.Context, id int64, metric string) ([]Row, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+rowColumns+` FROM results
		WHERE experiment_id = $1 AND metric = $2 ORDER BY `+rowOrder, id, metric)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

func (s store) asOfDates(ctx context.Context, id int64) ([]Date, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT as_of_date FROM results WHERE experiment_id = $1 ORDER BY 1`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Date, error) {
		var t time.Time
		err := r.Scan(&t)
		return day(t), err
	})
}

func (s store) metrics(ctx context.Context, id int64) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT metric FROM results WHERE experiment_id = $1 GROUP BY metric
		ORDER BY min(CASE metric_role WHEN 'primary' THEN 0 WHEN 'secondary' THEN 1 ELSE 2 END), metric`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s store) variants(ctx context.Context, id int64) ([]Variant, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT key, is_control, (upper(split) - lower(split)) / 10000.0
		FROM variants WHERE experiment_id = $1 ORDER BY lower(split)`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Variant, error) {
		var v Variant
		err := r.Scan(&v.Key, &v.IsControl, &v.ExpectedShare)
		return v, err
	})
}

// exposures returns the exposed units per (as-of date, variant): the largest
// n over the mean metrics (every exposed unit counts in a mean metric).
func (s store) exposures(ctx context.Context, id int64) ([]ExposureDay, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT as_of_date, variant, max(n) FROM results
		WHERE experiment_id = $1 AND metric_kind = 'mean'
		GROUP BY as_of_date, variant ORDER BY as_of_date, variant`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (ExposureDay, error) {
		var d ExposureDay
		var t time.Time
		err := r.Scan(&t, &d.Variant, &d.Units)
		d.AsOf = day(t)
		return d, err
	})
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// producingRun returns the pipeline_runs row with this run date and input
// fingerprint (the run that wrote a results row); nil if either is unknown
// (rows loaded by the analysis CLI, or before migration 0007).
func (s store) producingRun(ctx context.Context, date *Date, fingerprint *string) (*PipelineRun, error) {
	if date == nil || fingerprint == nil {
		return nil, nil
	}
	return s.pipelineRun(ctx, ` WHERE run_date = $1 AND input_fingerprint = $2`, date.Time, *fingerprint)
}

// lastRun returns the newest pipeline_runs row of any date.
func (s store) lastRun(ctx context.Context) (*PipelineRun, error) { return s.pipelineRun(ctx, "") }

func (s store) pipelineRun(ctx context.Context, where string, args ...any) (*PipelineRun, error) {
	q := `SELECT run_date, status, trigger, run_id, engine, input_fingerprint, started_at, finished_at, error
		FROM pipeline_runs` + where + ` ORDER BY id DESC LIMIT 1`
	var p PipelineRun
	var rd time.Time
	var errText *string
	err := s.pool.QueryRow(ctx, q, args...).Scan(&rd, &p.Status, &p.Trigger, &p.RunID, &p.Engine,
		&p.InputFingerprint, &p.StartedAt, &p.FinishedAt, &errText)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	p.RunDate = day(rd)
	p.StartedAt = p.StartedAt.UTC()
	p.FinishedAt = utc(p.FinishedAt)
	if errText != nil {
		p.Error = *errText
	}
	return &p, nil
}
