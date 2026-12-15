// Package store is the Postgres-backed config store. Every mutation runs in
// one transaction that first takes an exclusive lock on config_versions, so
// mutations (and the snapshots they publish) are serialized and config
// versions are gap-free and commit in order (DECISIONS.md D4).
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/yluoc/experimentation_platform/assignment/ramp"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// NotifyChannel is the Postgres NOTIFY channel used to wake config watchers.
const NotifyChannel = "config_published"

// Store reads and writes experiment config.
type Store struct {
	pool *pgxpool.Pool
	// cooldown is how long released buckets stay unusable (DESIGN.md §4).
	cooldown time.Duration
}

// New returns a Store. cooldown is the bucket-reuse cooldown (0 disables it).
func New(pool *pgxpool.Pool, cooldown time.Duration) *Store {
	return &Store{pool: pool, cooldown: cooldown}
}

type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// write runs fn in a transaction holding the config_versions lock.
func (s *Store) write(ctx context.Context, fn func(pgx.Tx) error) error {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE config_versions IN EXCLUSIVE MODE"); err != nil {
			return err
		}
		return fn(tx)
	})
	return mapPgError(err)
}

func mapPgError(err error) error {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return err
	}
	switch pg.Code {
	case "23P01": // exclusion_violation
		if strings.Contains(pg.ConstraintName, "allocations") {
			return conflict("bucket range overlaps a live allocation of another experiment in this layer (%s)", pg.Detail)
		}
		return conflict("overlapping ranges: %s", pg.Detail)
	case "23505": // unique_violation
		return conflict("already exists: %s", pg.Detail)
	case "23503": // foreign_key_violation
		return invalid("referenced entity does not exist: %s", pg.Detail)
	case "23514", "23502", "22P02", "22023", "22003": // check, not null, bad input, bad param, out of range
		return invalid("%s", pg.Message)
	}
	return err
}

func newSalt() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return hex.EncodeToString(b)
}

// ---------------------------------------------------------------- layers

// CreateLayer creates a layer. A random salt is generated unless one is given.
func (s *Store) CreateLayer(ctx context.Context, actor string, in Layer) (Layer, error) {
	if in.Salt == "" {
		in.Salt = newSalt()
	}
	err := s.write(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx,
			`INSERT INTO layers (key, salt, description) VALUES ($1, $2, $3) RETURNING id, created_at`,
			in.Key, in.Salt, in.Description).Scan(&in.ID, &in.CreatedAt)
		if err != nil {
			return err
		}
		return audit(ctx, tx, actor, "layer.create", "layer", in.ID, nil, in, nil)
	})
	return in, err
}

// ListLayers returns all layers ordered by id.
func (s *Store) ListLayers(ctx context.Context) ([]Layer, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, key, salt, description, created_at FROM layers ORDER BY id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Layer, error) {
		var l Layer
		err := r.Scan(&l.ID, &l.Key, &l.Salt, &l.Description, &l.CreatedAt)
		return l, err
	})
}

// GetLayer returns one layer.
func (s *Store) GetLayer(ctx context.Context, id int64) (Layer, error) {
	var l Layer
	err := s.pool.QueryRow(ctx, `SELECT id, key, salt, description, created_at FROM layers WHERE id = $1`, id).
		Scan(&l.ID, &l.Key, &l.Salt, &l.Description, &l.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, ErrNotFound
	}
	return l, err
}

// DeleteLayer deletes a layer that has no experiments.
func (s *Store) DeleteLayer(ctx context.Context, actor string, id int64) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM experiments WHERE layer_id = $1`, id).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			return conflict("layer %d has %d experiments; layers that ever held an experiment are kept for history", id, n)
		}
		tag, err := tx.Exec(ctx, `DELETE FROM layers WHERE id = $1`, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return audit(ctx, tx, actor, "layer.delete", "layer", id, nil, nil, nil)
	})
}

// ---------------------------------------------------------------- experiments

// metricName is the form of analysis metric names (analysis/metrics.py).
var metricName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// validateInput normalizes and checks an experiment definition. It compiles
// the experiment with the SDK evaluator, so anything accepted here can be
// evaluated exactly as specified.
func validateInput(in *ExperimentInput) error {
	in.Key = strings.TrimSpace(in.Key)
	if in.Key == "" || in.Owner == "" || in.LayerID <= 0 {
		return invalid("key, owner and layer_id are required")
	}
	if in.UnitType == "" {
		in.UnitType = "user_id"
	}
	seen := map[string]bool{}
	for _, g := range in.Guardrails {
		if !metricName.MatchString(g) || seen[g] {
			return invalid("guardrails: %q is not a metric name or is repeated", g)
		}
		seen[g] = true
	}
	if in.Metrics != nil && len(in.Metrics) == 0 {
		return invalid("metrics: omit it for the default set; an empty list analyses nothing")
	}
	seenM := map[string]bool{}
	for _, m := range in.Metrics {
		if !metricName.MatchString(m) || seenM[m] {
			return invalid("metrics: %q is not a metric name or is repeated", m)
		}
		seenM[m] = true
	}
	for i := range in.Variants {
		p := in.Variants[i].Payload
		if len(p) == 0 || string(p) == "null" {
			in.Variants[i].Payload = json.RawMessage(`{}`)
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal(p, &obj); err != nil {
			return invalid("variant %q: payload must be a JSON object: %v", in.Variants[i].Key, err)
		}
	}
	if err := ramp.ValidateRanges(in.Allocation); err != nil {
		return invalid("allocation: %v", err)
	}
	tg, err := parseTargeting(in.Targeting)
	if err != nil {
		return err
	}
	if tg == nil {
		in.Targeting = nil
	}
	e := toProtoExperiment(0, in.Key, "validation-salt", in.UnitType, in.Variants, in.Allocation, tg, nil)
	snap := &abv1.ConfigSnapshot{Layers: []*abv1.Layer{{Id: in.LayerID, Key: "l", Salt: "s", Experiments: []*abv1.Experiment{e}}}}
	if _, err := eval.Compile(snap); err != nil {
		return invalid("%v", err)
	}
	return nil
}

func parseTargeting(raw json.RawMessage) (*abv1.TargetingGroup, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	tg := &abv1.TargetingGroup{}
	if err := protojson.Unmarshal(raw, tg); err != nil {
		return nil, invalid("targeting: %v", err)
	}
	return tg, nil
}

func toProtoExperiment(id int64, key, salt, unitType string, vs []Variant, alloc []ramp.Range,
	tg *abv1.TargetingGroup, holdouts []int64) *abv1.Experiment {
	e := &abv1.Experiment{Id: id, Key: key, Salt: salt, UnitType: unitType, Targeting: tg, HoldoutIds: holdouts}
	for _, r := range alloc {
		e.Allocation = append(e.Allocation, &abv1.BucketRange{Start: int32(r.Start), End: int32(r.End)}) //nolint:gosec // validated range
	}
	for _, v := range vs {
		e.Variants = append(e.Variants, &abv1.Variant{
			Id: v.ID, Key: v.Key, IsControl: v.IsControl, PayloadJson: string(v.Payload),
			Split: &abv1.BucketRange{Start: int32(v.Split.Start), End: int32(v.Split.End)}, //nolint:gosec // validated range
		})
	}
	return e
}

// CreateExperiment creates a draft experiment with a fresh random salt.
func (s *Store) CreateExperiment(ctx context.Context, actor string, in ExperimentInput) (Experiment, error) {
	if err := validateInput(&in); err != nil {
		return Experiment{}, err
	}
	var out Experiment
	err := s.write(ctx, func(tx pgx.Tx) error {
		if err := checkLayerUnitType(ctx, tx, in.LayerID, in.UnitType, 0); err != nil {
			return err
		}
		if err := metricsCover(in.PrimaryMetric, guardrailsOr(in.Guardrails, DefaultGuardrails), in.Metrics); err != nil {
			return err
		}
		var id int64
		err := tx.QueryRow(ctx, `
			INSERT INTO experiments (key, layer_id, salt, unit_type, owner, description, hypothesis, primary_metric, guardrails, metrics)
			VALUES ($1, $2, $3, $4, $5, $6, $7, NULLIF($8, ''), $9, $10)
			RETURNING id`,
			in.Key, in.LayerID, newSalt(), in.UnitType, in.Owner, in.Description, in.Hypothesis, in.PrimaryMetric,
			guardrailsOr(in.Guardrails, DefaultGuardrails), in.Metrics,
		).Scan(&id)
		if err != nil {
			return err
		}
		if err := s.insertChildren(ctx, tx, id, in); err != nil {
			return err
		}
		if out, err = getExperiment(ctx, tx, id, false); err != nil {
			return err
		}
		return audit(ctx, tx, actor, "experiment.create", "experiment", id, nil, out, nil)
	})
	return out, err
}

// checkLayerUnitType enforces one unit type per layer (DECISIONS.md D13):
// mutual exclusion only holds if every experiment hashes the same ID.
func checkLayerUnitType(ctx context.Context, q querier, layerID int64, unitType string, exceptID int64) error {
	var key, other string
	err := q.QueryRow(ctx, `
		SELECT key, unit_type FROM experiments
		WHERE layer_id = $1 AND status <> 'stopped' AND unit_type <> $2 AND id <> $3
		LIMIT 1`, layerID, unitType, exceptID).Scan(&key, &other)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return invalid("layer %d already has experiment %q with unit_type %q; all experiments in a layer must hash the same unit type (got %q)",
		layerID, key, other, unitType)
}

func (s *Store) insertChildren(ctx context.Context, tx pgx.Tx, id int64, in ExperimentInput) error {
	for _, v := range in.Variants {
		_, err := tx.Exec(ctx, `
			INSERT INTO variants (experiment_id, key, is_control, split, payload)
			VALUES ($1, $2, $3, int4range($4, $5), $6::jsonb)`,
			id, v.Key, v.IsControl, v.Split.Start, v.Split.End, string(v.Payload))
		if err != nil {
			return err
		}
	}
	if err := s.insertAllocations(ctx, tx, id, in.LayerID, in.Allocation); err != nil {
		return err
	}
	if in.Targeting != nil {
		if _, err := tx.Exec(ctx, `INSERT INTO targeting_rules (experiment_id, rule) VALUES ($1, $2::jsonb)`,
			id, string(in.Targeting)); err != nil {
			return err
		}
	}
	for _, h := range dedupe(in.HoldoutIDs) {
		if _, err := tx.Exec(ctx, `INSERT INTO holdout_experiments (holdout_id, experiment_id) VALUES ($1, $2)`, h, id); err != nil {
			return err
		}
	}
	return nil
}

// insertAllocations adds layer-bucket ranges to an experiment, enforcing the
// reuse cooldown. Overlap with live allocations is rejected by the database.
func (s *Store) insertAllocations(ctx context.Context, tx pgx.Tx, expID, layerID int64, rs []ramp.Range) error {
	for _, r := range rs {
		if s.cooldown > 0 {
			var key string
			var released time.Time
			err := tx.QueryRow(ctx, `
				SELECT e.key, a.released_at FROM allocations a JOIN experiments e ON e.id = a.experiment_id
				WHERE a.layer_id = $1 AND a.released_at > now() - make_interval(secs => $2)
				  AND a.buckets && int4range($3, $4)
				ORDER BY a.released_at DESC LIMIT 1`,
				layerID, s.cooldown.Seconds(), r.Start, r.End).Scan(&key, &released)
			if err == nil {
				return conflict("buckets [%d,%d) overlap buckets released by experiment %q at %s; they can be reused after %s (cooldown %s, limits carryover)",
					r.Start, r.End, key, released.UTC().Format(time.RFC3339),
					released.Add(s.cooldown).UTC().Format(time.RFC3339), s.cooldown)
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO allocations (experiment_id, layer_id, buckets) VALUES ($1, $2, int4range($3, $4))`,
			expID, layerID, r.Start, r.End); err != nil {
			return err
		}
	}
	return nil
}

func dedupe(ids []int64) []int64 {
	seen := map[int64]bool{}
	var out []int64
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// GetExperiment returns one experiment with its variants, allocation,
// targeting and holdouts.
func (s *Store) GetExperiment(ctx context.Context, id int64) (Experiment, error) {
	return getExperiment(ctx, s.pool, id, false)
}

// ListExperiments returns experiments, optionally filtered by status.
func (s *Store) ListExperiments(ctx context.Context, status string) ([]Experiment, error) {
	rows, err := s.pool.Query(ctx, `SELECT id FROM experiments WHERE $1 = '' OR status = $1 ORDER BY id`, status)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, err
	}
	out := make([]Experiment, 0, len(ids))
	for _, id := range ids {
		e, err := s.GetExperiment(ctx, id)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

func getExperiment(ctx context.Context, q querier, id int64, forUpdate bool) (Experiment, error) {
	var e Experiment
	sql := `SELECT id, key, layer_id, salt, unit_type, status, owner, description, hypothesis,
	               COALESCE(primary_metric, ''), guardrails, metrics, started_at, stopped_at, created_at, updated_at,
	               auto_kill_enabled, dry_run, source
	        FROM experiments WHERE id = $1`
	if forUpdate {
		sql += " FOR UPDATE"
	}
	err := q.QueryRow(ctx, sql, id).Scan(&e.ID, &e.Key, &e.LayerID, &e.Salt, &e.UnitType, &e.Status, &e.Owner,
		&e.Description, &e.Hypothesis, &e.PrimaryMetric, &e.Guardrails, &e.Metrics, &e.StartedAt, &e.StoppedAt, &e.CreatedAt, &e.UpdatedAt,
		&e.AutoKillEnabled, &e.DryRun, &e.Source)
	if errors.Is(err, pgx.ErrNoRows) {
		return e, ErrNotFound
	}
	if err != nil {
		return e, err
	}
	rows, err := q.Query(ctx, `
		SELECT id, key, is_control, lower(split), upper(split), payload::text
		FROM variants WHERE experiment_id = $1 ORDER BY lower(split)`, id)
	if err != nil {
		return e, err
	}
	e.Variants, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (Variant, error) {
		var v Variant
		var payload string
		err := r.Scan(&v.ID, &v.Key, &v.IsControl, &v.Split.Start, &v.Split.End, &payload)
		v.Payload = json.RawMessage(payload)
		return v, err
	})
	if err != nil {
		return e, err
	}
	// The live allocation (released ranges are history, kept for the cooldown).
	rows, err = q.Query(ctx, `
		SELECT lower(buckets), upper(buckets) FROM allocations
		WHERE experiment_id = $1 AND released_at IS NULL ORDER BY lower(buckets)`, id)
	if err != nil {
		return e, err
	}
	alloc, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (ramp.Range, error) {
		var rg ramp.Range
		err := r.Scan(&rg.Start, &rg.End)
		return rg, err
	})
	if err != nil {
		return e, err
	}
	e.Allocation = ramp.FromSet(ramp.ToSet(alloc)) // merged, sorted
	if e.Allocation == nil {
		e.Allocation = []ramp.Range{}
	}
	var rule *string
	err = q.QueryRow(ctx, `SELECT rule::text FROM targeting_rules WHERE experiment_id = $1`, id).Scan(&rule)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return e, err
	}
	if rule != nil {
		e.Targeting = json.RawMessage(*rule)
	}
	rows, err = q.Query(ctx, `SELECT holdout_id FROM holdout_experiments WHERE experiment_id = $1 ORDER BY holdout_id`, id)
	if err != nil {
		return e, err
	}
	e.HoldoutIDs, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	if e.HoldoutIDs == nil {
		e.HoldoutIDs = []int64{}
	}
	return e, err
}

// UpdateExperiment replaces an experiment's definition.
//
//   - draft: anything may change.
//   - running: only safe changes (ramp.ValidateRunningChange): adding buckets,
//     and editing owner/description/hypothesis. Unsafe changes return a
//     *ramp.UnsafeChangeError (HTTP 409). Adding buckets publishes a new config.
//   - stopped: nothing may change.
func (s *Store) UpdateExperiment(ctx context.Context, actor string, id int64, in ExperimentInput) (Experiment, *Published, error) {
	if err := validateInput(&in); err != nil {
		return Experiment{}, nil, err
	}
	var out Experiment
	var pub *Published
	err := s.write(ctx, func(tx pgx.Tx) error {
		before, err := getExperiment(ctx, tx, id, true)
		if err != nil {
			return err
		}
		if err := refuseImported(before); err != nil {
			return err
		}
		in.Guardrails = guardrailsOr(in.Guardrails, before.Guardrails)
		if in.Metrics == nil {
			in.Metrics = before.Metrics
		}
		if err := metricsCover(in.PrimaryMetric, in.Guardrails, in.Metrics); err != nil {
			return err
		}
		switch before.Status {
		case StatusStopped:
			return conflict("experiment %q is stopped and can no longer change; create a new experiment", before.Key)
		case StatusDraft:
			if err := checkLayerUnitType(ctx, tx, in.LayerID, in.UnitType, id); err != nil {
				return err
			}
			for _, t := range []string{"variants", "allocations", "targeting_rules", "holdout_experiments"} {
				if _, err := tx.Exec(ctx, "DELETE FROM "+t+" WHERE experiment_id = $1", id); err != nil { //nolint:gosec // fixed table names
					return err
				}
			}
			if _, err := tx.Exec(ctx, `
				UPDATE experiments SET key = $2, layer_id = $3, unit_type = $4, owner = $5, description = $6,
				       hypothesis = $7, primary_metric = NULLIF($8, ''), guardrails = $9, metrics = $10, updated_at = now()
				WHERE id = $1`,
				id, in.Key, in.LayerID, in.UnitType, in.Owner, in.Description, in.Hypothesis, in.PrimaryMetric,
				in.Guardrails, in.Metrics); err != nil {
				return err
			}
			if err := s.insertChildren(ctx, tx, id, in); err != nil {
				return err
			}
			if out, err = getExperiment(ctx, tx, id, false); err != nil {
				return err
			}
			return audit(ctx, tx, actor, "experiment.update", "experiment", id, before, out, nil)
		}

		// Running.
		switch {
		case in.Key != before.Key:
			return &ramp.UnsafeChangeError{Reason: "key changed (SDK callers look experiments up by key)"}
		case in.LayerID != before.LayerID:
			return &ramp.UnsafeChangeError{Reason: "layer changed"}
		case in.PrimaryMetric != before.PrimaryMetric:
			return &ramp.UnsafeChangeError{Reason: "primary metric changed after start (pre-registration)"}
		case !slices.Equal(in.Guardrails, before.Guardrails):
			return &ramp.UnsafeChangeError{Reason: "guardrails changed after start (pre-registration)"}
		case !slices.Equal(in.Metrics, before.Metrics):
			return &ramp.UnsafeChangeError{Reason: "metrics changed after start (pre-registration)"}
		}
		oldSpec, err := toSpec(ctx, tx, before.ExperimentInput)
		if err != nil {
			return err
		}
		newSpec, err := toSpec(ctx, tx, in)
		if err != nil {
			return err
		}
		if err := ramp.ValidateRunningChange(oldSpec, newSpec); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE experiments SET owner = $2, description = $3, hypothesis = $4, updated_at = now() WHERE id = $1`,
			id, in.Owner, in.Description, in.Hypothesis); err != nil {
			return err
		}
		var version *int64
		if added := ramp.Added(before.Allocation, in.Allocation); len(added) > 0 {
			if err := s.insertAllocations(ctx, tx, id, before.LayerID, added); err != nil {
				return err
			}
			v, err := s.publish(ctx, tx, actor, fmt.Sprintf("ramp %s: +%d buckets %s (now %d)",
				before.Key, ramp.Count(added), ramp.Format(added), ramp.Count(in.Allocation)))
			if err != nil {
				return err
			}
			version, pub = &v, &Published{ConfigVersion: v}
		}
		if out, err = getExperiment(ctx, tx, id, false); err != nil {
			return err
		}
		action := "experiment.update"
		if version != nil {
			action = "experiment.ramp"
		}
		return audit(ctx, tx, actor, action, "experiment", id, before, out, version)
	})
	return out, pub, err
}

// toSpec extracts the assignment-relevant state, with JSON canonicalized by
// Postgres (jsonb::text) so formatting differences are not seen as changes.
func toSpec(ctx context.Context, q querier, in ExperimentInput) (ramp.Spec, error) {
	sp := ramp.Spec{UnitType: in.UnitType, Allocation: in.Allocation, HoldoutIDs: dedupe(in.HoldoutIDs)}
	for _, v := range in.Variants {
		p, err := canonJSON(ctx, q, v.Payload)
		if err != nil {
			return sp, err
		}
		sp.Variants = append(sp.Variants, ramp.Variant{Key: v.Key, IsControl: v.IsControl, Split: v.Split, Payload: p})
	}
	t, err := canonJSON(ctx, q, in.Targeting)
	sp.Targeting = t
	return sp, err
}

func canonJSON(ctx context.Context, q querier, raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var out string
	err := q.QueryRow(ctx, `SELECT $1::jsonb::text`, string(raw)).Scan(&out)
	return out, err
}

// Ramp sets a running experiment's allocation. Only growth is accepted.
func (s *Store) Ramp(ctx context.Context, actor string, id int64, alloc []ramp.Range) (Experiment, *Published, error) {
	cur, err := s.GetExperiment(ctx, id)
	if err != nil {
		return cur, nil, err
	}
	if err := refuseImported(cur); err != nil {
		return cur, nil, err
	}
	if cur.Status != StatusRunning {
		return cur, nil, conflict("ramp applies to running experiments; %q is %s (edit the draft with PUT instead)", cur.Key, cur.Status)
	}
	in := cur.ExperimentInput
	in.Allocation = alloc
	return s.UpdateExperiment(ctx, actor, id, in)
}

// DeleteExperiment deletes a draft.
func (s *Store) DeleteExperiment(ctx context.Context, actor string, id int64) error {
	return s.write(ctx, func(tx pgx.Tx) error {
		before, err := getExperiment(ctx, tx, id, true)
		if err != nil {
			return err
		}
		if err := refuseImported(before); err != nil {
			return err
		}
		if before.Status != StatusDraft {
			return conflict("only drafts can be deleted; %q is %s", before.Key, before.Status)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM experiments WHERE id = $1`, id); err != nil {
			return err
		}
		return audit(ctx, tx, actor, "experiment.delete", "experiment", id, before, nil, nil)
	})
}

// Start moves a draft to running and publishes a new config.
func (s *Store) Start(ctx context.Context, actor string, id int64) (Experiment, *Published, error) {
	return s.transition(ctx, actor, id, "experiment.start", func(ctx context.Context, tx pgx.Tx, e Experiment) error {
		if e.Status != StatusDraft {
			return conflict("only drafts can be started; %q is %s (a stopped experiment is never restarted, create a new one)", e.Key, e.Status)
		}
		if len(e.Allocation) == 0 {
			return invalid("experiment %q has no allocation; add layer buckets before starting", e.Key)
		}
		if err := checkLayerUnitType(ctx, tx, e.LayerID, e.UnitType, e.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE experiments SET status = 'running', started_at = now(), updated_at = now() WHERE id = $1`, e.ID)
		return err
	})
}

// Stop ends a running experiment, releases its buckets and publishes.
func (s *Store) Stop(ctx context.Context, actor string, id int64) (Experiment, *Published, error) {
	return s.StopWithReason(ctx, actor, id, nil)
}

// StopWithReason is Stop with a structured reason (any JSON object) recorded
// in the audit entry, e.g. the guardrail check that triggered an auto-kill.
func (s *Store) StopWithReason(ctx context.Context, actor string, id int64, reason json.RawMessage) (Experiment, *Published, error) {
	if len(reason) > 0 && !json.Valid(reason) {
		return Experiment{}, nil, invalid("reason is not valid JSON")
	}
	return s.transitionWithReason(ctx, actor, id, "experiment.stop", reason, func(ctx context.Context, tx pgx.Tx, e Experiment) error {
		if e.Status != StatusRunning {
			return conflict("only running experiments can be stopped; %q is %s", e.Key, e.Status)
		}
		if _, err := tx.Exec(ctx, `UPDATE experiments SET status = 'stopped', stopped_at = now(), updated_at = now() WHERE id = $1`, e.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE allocations SET released_at = now() WHERE experiment_id = $1 AND released_at IS NULL`, e.ID)
		return err
	})
}

func (s *Store) transition(ctx context.Context, actor string, id int64, action string,
	apply func(context.Context, pgx.Tx, Experiment) error) (Experiment, *Published, error) {
	return s.transitionWithReason(ctx, actor, id, action, nil, apply)
}

func (s *Store) transitionWithReason(ctx context.Context, actor string, id int64, action string, reason json.RawMessage,
	apply func(context.Context, pgx.Tx, Experiment) error) (Experiment, *Published, error) {
	var out Experiment
	var pub *Published
	err := s.write(ctx, func(tx pgx.Tx) error {
		before, err := getExperiment(ctx, tx, id, true)
		if err != nil {
			return err
		}
		if err := refuseImported(before); err != nil {
			return err
		}
		if err := apply(ctx, tx, before); err != nil {
			return err
		}
		v, err := s.publish(ctx, tx, actor, action+" "+before.Key)
		if err != nil {
			return err
		}
		pub = &Published{ConfigVersion: v}
		if out, err = getExperiment(ctx, tx, id, false); err != nil {
			return err
		}
		return auditWithReason(ctx, tx, actor, action, "experiment", id, before, out, &v, reason)
	})
	return out, pub, err
}

// ---------------------------------------------------------------- holdouts

// CreateHoldout creates an active holdout. It covers no experiment until a
// draft lists it in holdout_ids, so no config is published.
func (s *Store) CreateHoldout(ctx context.Context, actor string, in Holdout) (Holdout, error) {
	if in.Salt == "" {
		in.Salt = newSalt()
	}
	if in.UnitType == "" {
		in.UnitType = "user_id"
	}
	if err := ramp.ValidateRanges([]ramp.Range{in.Buckets}); err != nil {
		return in, invalid("buckets: %v", err)
	}
	in.Active = true
	err := s.write(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO holdouts (key, salt, unit_type, buckets, description)
			VALUES ($1, $2, $3, int4range($4, $5), $6) RETURNING id, created_at`,
			in.Key, in.Salt, in.UnitType, in.Buckets.Start, in.Buckets.End, in.Description).Scan(&in.ID, &in.CreatedAt)
		if err != nil {
			return err
		}
		return audit(ctx, tx, actor, "holdout.create", "holdout", in.ID, nil, in, nil)
	})
	return in, err
}

// ListHoldouts returns all holdouts.
func (s *Store) ListHoldouts(ctx context.Context) ([]Holdout, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, key, salt, unit_type, lower(buckets), upper(buckets), description, active, created_at
		FROM holdouts ORDER BY id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Holdout, error) {
		var h Holdout
		err := r.Scan(&h.ID, &h.Key, &h.Salt, &h.UnitType, &h.Buckets.Start, &h.Buckets.End, &h.Description, &h.Active, &h.CreatedAt)
		return h, err
	})
}

// DeactivateHoldout releases a holdout's units into the experiments it
// covered and publishes. Units only enter experiments (never leave), which
// is as safe as a ramp-up.
func (s *Store) DeactivateHoldout(ctx context.Context, actor string, id int64) (*Published, error) {
	var pub *Published
	err := s.write(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE holdouts SET active = false WHERE id = $1 AND active`, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return conflict("holdout %d does not exist or is already inactive", id)
		}
		v, err := s.publish(ctx, tx, actor, fmt.Sprintf("deactivate holdout %d", id))
		if err != nil {
			return err
		}
		pub = &Published{ConfigVersion: v}
		return audit(ctx, tx, actor, "holdout.deactivate", "holdout", id, nil, nil, &v)
	})
	return pub, err
}

// ---------------------------------------------------------------- snapshots

// publish builds the snapshot of all running experiments, checks that the SDK
// evaluator accepts it, and writes it as the next config version. The caller
// holds the config_versions lock (see write).
func (s *Store) publish(ctx context.Context, tx pgx.Tx, actor, summary string) (int64, error) {
	snap, err := buildSnapshot(ctx, tx)
	if err != nil {
		return 0, err
	}
	if _, err := eval.Compile(snap); err != nil {
		return 0, invalid("the resulting config would be invalid: %v", err)
	}
	var v int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(max(version), 0) + 1 FROM config_versions`).Scan(&v); err != nil {
		return 0, err
	}
	snap.Version = v
	snap.PublishedAt = timestamppb.Now()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(snap)
	if err != nil {
		return 0, err
	}
	sum := sha256.Sum256(b)
	if _, err := tx.Exec(ctx, `
		INSERT INTO config_versions (version, snapshot, snapshot_sha256, published_by, summary)
		VALUES ($1, $2, $3, $4, $5)`, v, b, sum[:], actor, summary); err != nil {
		return 0, err
	}
	// Delivered to listeners only when the transaction commits.
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, NotifyChannel, strconv.FormatInt(v, 10)); err != nil {
		return 0, err
	}
	return v, nil
}

// buildSnapshot reads every running experiment (4 queries, independent of
// the number of experiments).
func buildSnapshot(ctx context.Context, q querier) (*abv1.ConfigSnapshot, error) {
	snap := &abv1.ConfigSnapshot{}
	rows, err := q.Query(ctx, `
		SELECT e.id, e.key, e.salt, e.unit_type, l.id, l.key, l.salt
		FROM experiments e JOIN layers l ON l.id = e.layer_id
		WHERE e.status = 'running' ORDER BY l.id, e.id`)
	if err != nil {
		return nil, err
	}
	exps := map[int64]*abv1.Experiment{}
	layers := map[int64]*abv1.Layer{}
	var ids []int64
	for rows.Next() {
		e := &abv1.Experiment{}
		var lid int64
		var lkey, lsalt string
		if err := rows.Scan(&e.Id, &e.Key, &e.Salt, &e.UnitType, &lid, &lkey, &lsalt); err != nil {
			rows.Close()
			return nil, err
		}
		l, ok := layers[lid]
		if !ok {
			l = &abv1.Layer{Id: lid, Key: lkey, Salt: lsalt}
			layers[lid] = l
			snap.Layers = append(snap.Layers, l)
		}
		l.Experiments = append(l.Experiments, e)
		exps[e.Id] = e
		ids = append(ids, e.Id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	err = forRows(ctx, q, `
		SELECT experiment_id, id, key, is_control, lower(split), upper(split), payload::text
		FROM variants WHERE experiment_id = ANY($1) ORDER BY experiment_id, lower(split)`, ids,
		func(r pgx.Rows) error {
			var eid int64
			var s, e int32
			v := &abv1.Variant{}
			if err := r.Scan(&eid, &v.Id, &v.Key, &v.IsControl, &s, &e, &v.PayloadJson); err != nil {
				return err
			}
			v.Split = &abv1.BucketRange{Start: s, End: e}
			exps[eid].Variants = append(exps[eid].Variants, v)
			return nil
		})
	if err != nil {
		return nil, err
	}
	err = forRows(ctx, q, `
		SELECT experiment_id, lower(buckets), upper(buckets) FROM allocations
		WHERE experiment_id = ANY($1) AND released_at IS NULL ORDER BY experiment_id, lower(buckets)`, ids,
		func(r pgx.Rows) error {
			var eid int64
			var s, e int32
			if err := r.Scan(&eid, &s, &e); err != nil {
				return err
			}
			exps[eid].Allocation = append(exps[eid].Allocation, &abv1.BucketRange{Start: s, End: e})
			return nil
		})
	if err != nil {
		return nil, err
	}
	err = forRows(ctx, q, `SELECT experiment_id, rule::text FROM targeting_rules WHERE experiment_id = ANY($1)`, ids,
		func(r pgx.Rows) error {
			var eid int64
			var rule string
			if err := r.Scan(&eid, &rule); err != nil {
				return err
			}
			tg, err := parseTargeting(json.RawMessage(rule))
			if err != nil {
				return fmt.Errorf("experiment %d: stored %w", eid, err)
			}
			exps[eid].Targeting = tg
			return nil
		})
	if err != nil {
		return nil, err
	}
	// Only active holdouts are part of the snapshot; links to inactive ones are dropped.
	err = forRows(ctx, q, `
		SELECT he.experiment_id, h.id FROM holdout_experiments he JOIN holdouts h ON h.id = he.holdout_id
		WHERE he.experiment_id = ANY($1) AND h.active ORDER BY he.experiment_id, h.id`, ids,
		func(r pgx.Rows) error {
			var eid, hid int64
			if err := r.Scan(&eid, &hid); err != nil {
				return err
			}
			exps[eid].HoldoutIds = append(exps[eid].HoldoutIds, hid)
			return nil
		})
	if err != nil {
		return nil, err
	}
	err = forRows(ctx, q, `
		SELECT id, key, salt, unit_type, lower(buckets), upper(buckets) FROM holdouts WHERE active ORDER BY id`, nil,
		func(r pgx.Rows) error {
			h := &abv1.Holdout{Range: &abv1.BucketRange{}}
			if err := r.Scan(&h.Id, &h.Key, &h.Salt, &h.UnitType, &h.Range.Start, &h.Range.End); err != nil {
				return err
			}
			snap.Holdouts = append(snap.Holdouts, h)
			return nil
		})
	return snap, err
}

func forRows(ctx context.Context, q querier, sql string, arg []int64, fn func(pgx.Rows) error) error {
	var rows pgx.Rows
	var err error
	if arg == nil && !strings.Contains(sql, "$1") {
		rows, err = q.Query(ctx, sql)
	} else {
		rows, err = q.Query(ctx, sql, arg)
	}
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// LatestSnapshot returns the newest published snapshot, or nil if none exists.
func (s *Store) LatestSnapshot(ctx context.Context) (*abv1.ConfigSnapshot, error) {
	return latestSnapshot(ctx, s.pool)
}

func latestSnapshot(ctx context.Context, q querier) (*abv1.ConfigSnapshot, error) {
	var b []byte
	err := q.QueryRow(ctx, `SELECT snapshot FROM config_versions ORDER BY version DESC LIMIT 1`).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	snap := &abv1.ConfigSnapshot{}
	if err := proto.Unmarshal(b, snap); err != nil {
		return nil, fmt.Errorf("decode stored snapshot: %w", err)
	}
	return snap, nil
}

// ---------------------------------------------------------------- audit

func audit(ctx context.Context, tx pgx.Tx, actor, action, entityType string, entityID int64,
	before, after any, version *int64) error {
	return auditWithReason(ctx, tx, actor, action, entityType, entityID, before, after, version, nil)
}

// auditWithReason also records a structured reason (nil for none).
func auditWithReason(ctx context.Context, tx pgx.Tx, actor, action, entityType string, entityID int64,
	before, after any, version *int64, reason json.RawMessage) error {
	enc := func(v any) (*string, error) {
		if v == nil {
			return nil, nil
		}
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		s := string(b)
		return &s, nil
	}
	b, err := enc(before)
	if err != nil {
		return err
	}
	a, err := enc(after)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO audit_log (actor, action, entity_type, entity_id, before, after, config_version, reason)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7, $8::jsonb)`,
		actor, action, entityType, entityID, b, a, version, nullJSON(reason))
	return err
}

// ListAudit returns the newest audit entries, optionally for one entity.
func (s *Store) ListAudit(ctx context.Context, entityType string, entityID int64, limit int) ([]AuditEntry, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, ts, actor, action, entity_type, entity_id, before::text, after::text, config_version, reason::text
		FROM audit_log
		WHERE ($1 = '' OR entity_type = $1) AND ($2 = 0 OR entity_id = $2)
		ORDER BY id DESC LIMIT $3`, entityType, entityID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (AuditEntry, error) {
		var e AuditEntry
		var before, after, reason *string
		err := r.Scan(&e.ID, &e.TS, &e.Actor, &e.Action, &e.EntityType, &e.EntityID, &before, &after, &e.ConfigVersion, &reason)
		if reason != nil {
			e.Reason = json.RawMessage(*reason)
		}
		if before != nil {
			e.Before = json.RawMessage(*before)
		}
		if after != nil {
			e.After = json.RawMessage(*after)
		}
		return e, err
	})
}

// metricsCover checks that the primary metric and the guardrails are among
// the analysed metrics, when the experiment lists them: the analysis computes
// only those (analysis/spec.py). Called after defaults and merges.
func metricsCover(primary string, guardrails, metrics []string) error {
	if metrics == nil {
		return nil
	}
	for _, m := range append([]string{primary}, guardrails...) {
		if m != "" && !slices.Contains(metrics, m) {
			return invalid("metrics: %q (primary metric or guardrail) is not in the list", m)
		}
	}
	return nil
}

// guardrailsOr returns g, or def when g was omitted (nil). An empty list is
// kept: an experiment may have no guardrails.
func guardrailsOr(g, def []string) []string {
	if g == nil {
		return slices.Clone(def)
	}
	return g
}

func nullJSON(b json.RawMessage) *string {
	if len(b) == 0 {
		return nil
	}
	s := string(b)
	return &s
}
