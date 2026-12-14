package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/yluoc/experimentation_platform/assignment/ramp"
)

// Experiment statuses.
const (
	StatusDraft   = "draft"
	StatusRunning = "running"
	StatusStopped = "stopped"
)

// DefaultGuardrails is the column default of experiments.guardrails
// (migration 0003) and the analysis default.
var DefaultGuardrails = []string{"latency_per_session"}

// Layer is a hash space; see docs/DESIGN.md §4.
type Layer struct {
	ID          int64     `json:"id"`
	Key         string    `json:"key"`
	Salt        string    `json:"salt"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
}

// Variant of an experiment. Split is a range of the experiment hash space.
type Variant struct {
	ID        int64           `json:"id,omitempty"`
	Key       string          `json:"key"`
	IsControl bool            `json:"is_control"`
	Split     ramp.Range      `json:"split"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

// ExperimentInput is the client-supplied part of an experiment.
type ExperimentInput struct {
	Key           string `json:"key"`
	LayerID       int64  `json:"layer_id"`
	UnitType      string `json:"unit_type"`
	Owner         string `json:"owner"`
	Description   string `json:"description"`
	Hypothesis    string `json:"hypothesis"`
	PrimaryMetric string `json:"primary_metric"`
	// Guardrails are the guardrail metrics the analysis reports
	// (analysis/spec.py). Omitted (null): DefaultGuardrails on create, kept
	// unchanged on update. Pre-registered: frozen once the experiment runs.
	Guardrails []string `json:"guardrails"`
	// Metrics are the analysis metrics to compute (experiments.metrics,
	// migration 0005). Omitted (null): the analysis default set on create,
	// kept unchanged on update. Pre-registered like Guardrails.
	Metrics    []string        `json:"metrics"`
	Variants   []Variant       `json:"variants"`
	Allocation []ramp.Range    `json:"allocation"`
	Targeting  json.RawMessage `json:"targeting,omitempty"` // protojson TargetingGroup
	HoldoutIDs []int64         `json:"holdout_ids"`
}

// Experiment is the full stored experiment.
type Experiment struct {
	ExperimentInput
	ID        int64      `json:"id"`
	Salt      string     `json:"salt"`
	Status    string     `json:"status"`
	StartedAt *time.Time `json:"started_at"`
	StoppedAt *time.Time `json:"stopped_at"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
	// Guardrail safety switches (migration 0004); set with SetGuardrailSettings.
	AutoKillEnabled bool `json:"auto_kill_enabled"`
	DryRun          bool `json:"dry_run"`
	// Source is "native", or "imported" for a real dataset registered by
	// `datasets register` (migration 0005): read-only.
	Source string `json:"source"`
}

// SourceImported marks experiments whose data comes from an imported dataset.
const SourceImported = "imported"

func refuseImported(e Experiment) error {
	if e.Source == SourceImported {
		return conflict("experiment %q is an imported dataset and is read-only", e.Key)
	}
	return nil
}

// Holdout is a hash slice of units that gets the default for every
// experiment it covers.
type Holdout struct {
	ID          int64      `json:"id"`
	Key         string     `json:"key"`
	Salt        string     `json:"salt"`
	UnitType    string     `json:"unit_type"`
	Buckets     ramp.Range `json:"buckets"`
	Description string     `json:"description"`
	Active      bool       `json:"active"`
	CreatedAt   time.Time  `json:"created_at"`
}

// AuditEntry is one row of audit_log.
type AuditEntry struct {
	ID            int64           `json:"id"`
	TS            time.Time       `json:"ts"`
	Actor         string          `json:"actor"`
	Action        string          `json:"action"`
	EntityType    string          `json:"entity_type"`
	EntityID      *int64          `json:"entity_id"`
	Before        json.RawMessage `json:"before"`
	After         json.RawMessage `json:"after"`
	ConfigVersion *int64          `json:"config_version"`
	// Reason is a structured reason, e.g. the guardrail that stopped an experiment.
	Reason json.RawMessage `json:"reason,omitempty"`
}

// Published is the result of a mutation that published a new config version.
type Published struct {
	ConfigVersion int64 `json:"config_version"`
}

// ErrNotFound is returned when an entity does not exist.
var ErrNotFound = errors.New("not found")

// ValidationError means the request itself is invalid (HTTP 400).
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

// ConflictError means the request conflicts with current state (HTTP 409).
type ConflictError struct{ Msg string }

func (e *ConflictError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

func conflict(format string, args ...any) error {
	return &ConflictError{Msg: fmt.Sprintf(format, args...)}
}
