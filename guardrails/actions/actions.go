// Package actions turns triggered guardrail results into alerts and
// auto-kills, behind safety rails (docs/DESIGN.md §16, DECISIONS.md D56):
//
//   - auto_kill_enabled = false (the default) turns a kill into an alert;
//     dry_run records and alerts what would have happened, and stops nothing.
//   - Idempotent: a kill is claimed in guardrail_actions (unique per
//     experiment) before the stop call, so repeated triggers, replays after a
//     restart, or a second bot produce one stop and one audit entry.
//   - Global circuit breaker: if more than N distinct experiments trigger
//     kills within M minutes, auto-kill is suspended and one "possible
//     platform incident, human needed" alert is sent.
//   - Incident guard: a result marked as an incident (control degrading too)
//     is never a kill; one platform-incident alert per cooldown is sent.
//   - Cooldown: an (experiment, check) alert is not repeated within the
//     cooldown, and after a kill the experiment gets no further actions.
//   - Kills only stop: Stopper has no other method, and the admin API's stop
//     neither deletes the experiment nor changes its allocation history.
package actions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/yluoc/experimentation_platform/guardrails/engine"
)

// Action kinds recorded in guardrail_actions.action.
const (
	ActAlert          = "alert"
	ActKill           = "kill"
	ActWouldKill      = "would_kill"
	ActKillSuppressed = "kill_suppressed"
	ActIncidentAlert  = "incident_alert"
	ActCircuitOpen    = "circuit_open"
)

// ErrAlreadyStopped is returned by a Stopper when the experiment is not
// running any more (someone else stopped it): the kill is complete.
var ErrAlreadyStopped = errors.New("experiment already stopped")

// Stopper stops an experiment. It is the only write the bot can do.
type Stopper interface {
	Stop(ctx context.Context, experimentID int64, reason []byte) (configVersion int64, err error)
}

// Alerter delivers an alert (the webhook).
type Alerter interface {
	Alert(ctx context.Context, payload map[string]any) error
}

// Record is one guardrail_actions row.
type Record struct {
	ExpID     int64
	Check     string
	Action    string
	EventTime time.Time
	Detail    map[string]any
}

// Store persists actions.
type Store interface {
	// ClaimKill inserts the kill row for the experiment if there is none.
	// done reports that a previous kill already completed (nothing to do);
	// otherwise id is the row to finish (new, or a pending/failed retry).
	ClaimKill(ctx context.Context, r Record) (id int64, done bool, err error)
	FinishKill(ctx context.Context, id int64, configVersion int64, stopErr error) error
	Insert(ctx context.Context, r Record) error
	// KilledExperiments lists experiments with a completed kill (restart).
	KilledExperiments(ctx context.Context) ([]int64, error)
}

// Options configures the rails.
type Options struct {
	CircuitN         int           // 3: more than this many experiments ...
	CircuitWindow    time.Duration // 10m: ... triggering kills within this window opens the breaker
	Cooldown         time.Duration // 15m between repeated alerts of one (experiment, check)
	IncidentCooldown time.Duration // 30m between platform-incident alerts
	DashboardURL     string        // e.g. http://localhost:8091
	Now              func() time.Time
	Log              *slog.Logger
}

func (o *Options) defaults() {
	if o.CircuitN <= 0 {
		o.CircuitN = 3
	}
	if o.CircuitWindow <= 0 {
		o.CircuitWindow = 10 * time.Minute
	}
	if o.Cooldown <= 0 {
		o.Cooldown = 15 * time.Minute
	}
	if o.IncidentCooldown <= 0 {
		o.IncidentCooldown = 30 * time.Minute
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
}

type trigger struct {
	exp int64
	at  time.Time
}

// Actuator is safe for concurrent use (calls are serialized).
type Actuator struct {
	opts  Options
	stop  Stopper
	alert Alerter
	store Store

	mu             sync.Mutex
	killed         map[int64]bool
	triggers       []trigger
	circuitUntil   time.Time
	circuitAlerted bool
	lastAlert      map[string]time.Time
	lastIncident   time.Time
	counts         map[string]int64
}

// New returns an Actuator; call Init before Handle.
func New(stop Stopper, alert Alerter, store Store, opts Options) *Actuator {
	opts.defaults()
	return &Actuator{opts: opts, stop: stop, alert: alert, store: store,
		killed: map[int64]bool{}, lastAlert: map[string]time.Time{}, counts: map[string]int64{}}
}

// Init loads completed kills, so a restarted bot does not act on them again.
func (a *Actuator) Init(ctx context.Context) error {
	ids, err := a.store.KilledExperiments(ctx)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, id := range ids {
		a.killed[id] = true
	}
	return nil
}

// Counts returns how many of each action were taken (for /metrics).
func (a *Actuator) Counts() map[string]int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[string]int64, len(a.counts))
	for k, v := range a.counts {
		out[k] = v
	}
	return out
}

// CircuitOpen reports whether auto-kill is currently suspended.
func (a *Actuator) CircuitOpen() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.opts.Now().Before(a.circuitUntil)
}

// Handle acts on one result. Results that did not trigger are ignored.
func (a *Actuator) Handle(ctx context.Context, r engine.Result) {
	if !r.Triggered() {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.opts.Now()
	if a.killed[r.ExpID] {
		return // stopped by us; post-kill cooldown: nothing more for this experiment
	}
	key := fmt.Sprintf("%d|%s", r.ExpID, r.Check.Name)
	wantsKill := r.Check.Action == "auto_kill" && r.AutoKillEnabled

	if r.Status == engine.StatusIncident {
		if a.due(key, now) {
			if wantsKill {
				a.record(ctx, r, ActKillSuppressed, map[string]any{"why": "platform incident: control is degrading too"})
			}
		}
		if now.Sub(a.lastIncident) >= a.opts.IncidentCooldown {
			a.lastIncident = now
			a.record(ctx, r, ActIncidentAlert, nil)
			a.send(ctx, "platform_incident", r, "Control is degrading together with treatment: likely a platform incident, not this experiment. No experiment is being stopped; a human is needed.")
		}
		return
	}

	if !wantsKill {
		if a.due(key, now) {
			a.record(ctx, r, ActAlert, nil)
			msg := "Guardrail triggered."
			if r.Check.Action == "auto_kill" {
				msg = "Guardrail triggered; auto-kill is disabled for this experiment, not stopping."
			}
			a.send(ctx, "guardrail_alert", r, msg)
		}
		return
	}
	if r.DryRun {
		if a.due(key, now) {
			a.record(ctx, r, ActWouldKill, nil)
			a.send(ctx, "dry_run_would_kill", r, "[dry run] The guardrail bot would stop this experiment now. Nothing was changed.")
		}
		return
	}

	// Circuit breaker over distinct experiments triggering kills.
	cut := now.Add(-a.opts.CircuitWindow)
	kept := a.triggers[:0]
	for _, t := range a.triggers {
		if t.at.After(cut) && t.exp != r.ExpID {
			kept = append(kept, t)
		}
	}
	a.triggers = append(kept, trigger{r.ExpID, now})
	if now.After(a.circuitUntil) {
		a.circuitAlerted = false
	}
	if len(a.triggers) > a.opts.CircuitN || now.Before(a.circuitUntil) {
		a.circuitUntil = now.Add(a.opts.CircuitWindow)
		if !a.circuitAlerted {
			a.circuitAlerted = true
			a.record(ctx, r, ActCircuitOpen, map[string]any{"experiments_triggering": len(a.triggers),
				"limit": a.opts.CircuitN, "window_s": a.opts.CircuitWindow.Seconds()})
			a.send(ctx, "circuit_open", r, fmt.Sprintf(
				"%d experiments triggered auto-kill within %s: possible platform incident, human needed. Auto-kill is suspended.",
				len(a.triggers), a.opts.CircuitWindow))
		}
		if a.due(key, now) {
			a.record(ctx, r, ActKillSuppressed, map[string]any{"why": "circuit breaker open"})
		}
		return
	}

	rec := a.rec(r, ActKill, nil)
	id, done, err := a.store.ClaimKill(ctx, rec)
	if err != nil {
		a.opts.Log.Error("claim kill", "experiment", r.ExpID, "err", err)
		return
	}
	if done {
		a.killed[r.ExpID] = true
		return
	}
	reason, _ := json.Marshal(reasonOf(r))
	version, err := a.stop.Stop(ctx, r.ExpID, reason)
	if errors.Is(err, ErrAlreadyStopped) {
		err = nil
	}
	if ferr := a.store.FinishKill(ctx, id, version, err); ferr != nil {
		a.opts.Log.Error("finish kill", "experiment", r.ExpID, "err", ferr)
	}
	if err != nil {
		a.counts["kill_failed"]++
		a.opts.Log.Error("auto-kill stop call failed; will retry on the next trigger", "experiment", r.ExpID, "err", err)
		return
	}
	a.killed[r.ExpID] = true
	a.counts[ActKill]++
	a.opts.Log.Warn("auto-killed experiment", "experiment", r.ExpKey, "check", r.Check.Name, "config_version", version)
	a.send(ctx, "auto_kill", r, fmt.Sprintf("Stopped by guardrail-bot (config version %d); all units now get control.", version))
}

// due reports whether an alert for key may be sent now (cooldown), and if so
// marks it sent.
func (a *Actuator) due(key string, now time.Time) bool {
	if t, ok := a.lastAlert[key]; ok && now.Sub(t) < a.opts.Cooldown {
		return false
	}
	a.lastAlert[key] = now
	return true
}

func (a *Actuator) rec(r engine.Result, action string, extra map[string]any) Record {
	d := reasonOf(r)
	for k, v := range extra {
		d[k] = v
	}
	return Record{ExpID: r.ExpID, Check: r.Check.Name, Action: action, EventTime: r.Minute, Detail: d}
}

func (a *Actuator) record(ctx context.Context, r engine.Result, action string, extra map[string]any) {
	a.counts[action]++
	if err := a.store.Insert(ctx, a.rec(r, action, extra)); err != nil {
		a.opts.Log.Error("record guardrail action", "action", action, "err", err)
	}
}

func (a *Actuator) send(ctx context.Context, kind string, r engine.Result, msg string) {
	p := map[string]any{
		"source": "guardrails", "kind": kind, "message": msg,
		"experiment_id": r.ExpID, "experiment": r.ExpKey, "check": r.Check.Name, "status": r.Status,
		"variant": r.Variant, "numbers": clean(r.Detail), "event_minute": r.Minute.Format(time.RFC3339),
		"dashboard": fmt.Sprintf("%s/#/experiments/%d/live", a.opts.DashboardURL, r.ExpID),
	}
	if err := a.alert.Alert(ctx, p); err != nil {
		a.opts.Log.Warn("alert delivery failed", "kind", kind, "err", err)
	}
}

func reasonOf(r engine.Result) map[string]any {
	return map[string]any{
		"check": r.Check.Name, "type": r.Check.Type, "metric": r.Check.Metric, "threshold": r.Check.Threshold,
		"alpha": r.Check.Alpha, "status": r.Status, "variant": r.Variant, "value": num(r.Value), "p_value": num(r.P),
		"numbers": clean(r.Detail), "event_minute": r.Minute.Format(time.RFC3339),
	}
}

// clean makes a detail map JSON-safe (NaN/Inf become null).
func clean(m map[string]float64) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = num(v)
	}
	return out
}

func num(v float64) any {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return v
}
