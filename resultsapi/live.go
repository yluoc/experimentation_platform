package resultsapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

// LiveWindow is one closed 1-minute window of one variant (guardrail_windows).
type LiveWindow struct {
	WindowStart  time.Time `json:"window_start"`
	Variant      string    `json:"variant"`
	NewUnits     int64     `json:"new_units"`
	Requests     int64     `json:"requests"`
	Errors       int64     `json:"errors"`
	Crashes      int64     `json:"crashes"`
	ErrorRate    Num       `json:"error_rate"`
	LatencyP99MS Num       `json:"latency_p99_ms"`
}

// LiveCheck is the newest guardrail_status row of one check.
type LiveCheck struct {
	Check       string          `json:"check"`
	Status      string          `json:"status"`
	Value       Num             `json:"value"`
	PValue      Num             `json:"p_value"`
	WindowStart time.Time       `json:"window_start"`
	UpdatedAt   time.Time       `json:"updated_at"`
	Detail      json.RawMessage `json:"detail"`
}

// LiveEvent is one entry of the kill-history timeline: guardrail bot actions
// and the experiment's lifecycle changes from audit_log.
type LiveEvent struct {
	TS            time.Time       `json:"ts"`
	Source        string          `json:"source"` // "guardrails" or "audit"
	Kind          string          `json:"kind"`   // e.g. kill, alert, experiment.stop
	Actor         string          `json:"actor,omitempty"`
	Check         string          `json:"check,omitempty"`
	ConfigVersion *int64          `json:"config_version,omitempty"`
	Detail        json.RawMessage `json:"detail,omitempty"`
}

// LiveResponse is GET /api/experiments/{id}/live.
type LiveResponse struct {
	ExperimentID    int64        `json:"experiment_id"`
	Status          string       `json:"status"`
	AutoKillEnabled bool         `json:"auto_kill_enabled"`
	DryRun          bool         `json:"dry_run"`
	Minutes         int          `json:"minutes"`
	Windows         []LiveWindow `json:"windows"`
	Checks          []LiveCheck  `json:"checks"`
	Timeline        []LiveEvent  `json:"timeline"`
}

// live serves the real-time guardrail panel: the last `minutes` (default 60)
// event-time minutes of closed windows ending at the newest one, the newest
// status of every check, and the timeline.
func (a *api) live(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	minutes := 60
	if m, err := strconv.Atoi(r.URL.Query().Get("minutes")); err == nil && m > 0 && m <= 24*60 {
		minutes = m
	}
	ctx := r.Context()
	out := LiveResponse{ExperimentID: id, Minutes: minutes, Windows: []LiveWindow{}, Checks: []LiveCheck{}, Timeline: []LiveEvent{}}
	err := a.c.Pool.QueryRow(ctx, `SELECT status, auto_kill_enabled, dry_run FROM experiments WHERE id = $1`, id).
		Scan(&out.Status, &out.AutoKillEnabled, &out.DryRun)
	if errors.Is(err, pgx.ErrNoRows) {
		a.respond(w, r, nil, errNotFound)
		return
	}
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	rows, err := a.c.Pool.Query(ctx, `
		SELECT window_start, variant, new_units, requests, errors, crashes, latency_p99_ms
		FROM guardrail_windows
		WHERE experiment_id = $1 AND window_start > (
			SELECT max(window_start) FROM guardrail_windows WHERE experiment_id = $1) - make_interval(mins => $2)
		ORDER BY window_start, variant`, id, minutes)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	out.Windows, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (LiveWindow, error) {
		var lw LiveWindow
		var p99 *float64
		err := r.Scan(&lw.WindowStart, &lw.Variant, &lw.NewUnits, &lw.Requests, &lw.Errors, &lw.Crashes, &p99)
		lw.WindowStart, lw.LatencyP99MS = lw.WindowStart.UTC(), num(p99)
		if lw.Requests > 0 {
			lw.ErrorRate = Num{V: float64(lw.Errors) / float64(lw.Requests), Valid: true}
		}
		return lw, err
	})
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	rows, err = a.c.Pool.Query(ctx, `
		SELECT DISTINCT ON (check_name) check_name, status, value, p_value, window_start, updated_at, detail::text
		FROM guardrail_status WHERE experiment_id = $1
		ORDER BY check_name, window_start DESC`, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	out.Checks, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (LiveCheck, error) {
		var c LiveCheck
		var v, p *float64
		var d string
		err := r.Scan(&c.Check, &c.Status, &v, &p, &c.WindowStart, &c.UpdatedAt, &d)
		c.Value, c.PValue, c.Detail = num(v), num(p), json.RawMessage(d)
		c.WindowStart, c.UpdatedAt = c.WindowStart.UTC(), c.UpdatedAt.UTC()
		return c, err
	})
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	rows, err = a.c.Pool.Query(ctx, `
		SELECT ts, source, kind, actor, check_name, config_version, detail FROM (
			SELECT detected_at AS ts, 'guardrails' AS source, action AS kind, 'guardrail-bot' AS actor,
			       check_name, config_version, detail::text AS detail
			FROM guardrail_actions WHERE experiment_id = $1
			UNION ALL
			SELECT ts, 'audit', action, actor, NULL, config_version, reason::text
			FROM audit_log WHERE entity_type = 'experiment' AND entity_id = $1
			  AND action IN ('experiment.start', 'experiment.stop', 'experiment.guardrail_settings', 'experiment.ramp')
		) t ORDER BY ts DESC LIMIT 100`, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	out.Timeline, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (LiveEvent, error) {
		var e LiveEvent
		var check, detail *string
		err := r.Scan(&e.TS, &e.Source, &e.Kind, &e.Actor, &check, &e.ConfigVersion, &detail)
		e.TS = e.TS.UTC()
		if check != nil {
			e.Check = *check
		}
		if detail != nil {
			e.Detail = json.RawMessage(*detail)
		}
		return e, err
	})
	a.respond(w, r, out, err)
}
