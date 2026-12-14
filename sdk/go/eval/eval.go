// Package eval is the pure flag evaluator: it compiles a ConfigSnapshot once
// and then assigns units to variants with no I/O and no heap allocations on
// the hot path. The bucketing rules are specified in docs/DESIGN.md §4.
package eval

import (
	"fmt"
	"sort"

	"github.com/cespare/xxhash/v2"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// NumBuckets is the size of every hash space (layer, experiment, holdout).
const NumBuckets = 10000

// UnitContext describes the unit being evaluated.
type UnitContext struct {
	// IDs maps a unit type (e.g. "user_id") to the unit's identifier.
	IDs map[string]string
	// Attrs are the attributes targeting rules are evaluated against.
	Attrs map[string]string
}

// Assignment is the result of placing a unit in an experiment.
// All strings point into the compiled snapshot, so returning one does not allocate.
type Assignment struct {
	ExperimentID  int64
	ExperimentKey string
	LayerID       int64
	VariantID     int64
	Variant       string
	// Payload is the variant's opaque JSON flag parameters.
	Payload       string
	UnitType      string
	UnitID        string
	ConfigVersion int64
}

// Snapshot is a compiled, immutable ConfigSnapshot. It is safe for
// concurrent use.
type Snapshot struct {
	version int64
	layers  []*layer
	byKey   map[string]*experiment
}

// Version returns the config version the snapshot was compiled from.
func (s *Snapshot) Version() int64 { return s.version }

// HasExperiment reports whether the experiment is running in this snapshot.
func (s *Snapshot) HasExperiment(key string) bool {
	if s == nil {
		return false
	}
	_, ok := s.byKey[key]
	return ok
}

type layer struct {
	id       int64
	key      string
	prefix   string // salt + ":"
	unitType string // shared by every experiment in the layer
	owner    [NumBuckets]int16
	exps     []*experiment
}

type experiment struct {
	id        int64
	key       string
	prefix    string // salt + ":"
	unitType  string
	layer     *layer
	idx       int16 // index in layer.exps
	variants  []variant
	targeting *group // nil means everyone is eligible
	holdouts  []*holdout
}

type variant struct {
	id      int64
	key     string
	payload string
	start   int
	end     int
}

type holdout struct {
	prefix   string
	unitType string
	start    int
	end      int
}

// Bucket returns xxhash64(salt + ":" + unitID) % NumBuckets. It is the
// reference definition of bucketing and matches testdata/bucketing_vectors.json.
func Bucket(salt, unitID string) int {
	return bucket(salt+":", unitID)
}

// bucket hashes prefix+unitID without allocating for typical ID lengths.
func bucket(prefix, unitID string) int {
	var buf [256]byte
	var b []byte
	if n := len(prefix) + len(unitID); n <= len(buf) {
		b = buf[:0]
	} else {
		b = make([]byte, 0, n)
	}
	b = append(b, prefix...)
	b = append(b, unitID...)
	return int(xxhash.Sum64(b) % NumBuckets)
}

// GetVariant evaluates one experiment by key. inExperiment is false when the
// experiment is unknown (not running), the unit lacks the experiment's unit
// ID, its layer bucket belongs to another experiment or none, it is held out,
// or it fails targeting. In all those cases the caller serves its default.
func (s *Snapshot) GetVariant(key string, u UnitContext) (a Assignment, inExperiment bool) {
	if s == nil {
		return Assignment{}, false
	}
	e, ok := s.byKey[key]
	if !ok {
		return Assignment{}, false
	}
	id, ok := u.IDs[e.unitType]
	if !ok || id == "" {
		return Assignment{}, false
	}
	if e.layer.owner[bucket(e.layer.prefix, id)] != e.idx {
		return Assignment{}, false
	}
	return s.place(e, id, u)
}

// Evaluate returns every experiment the unit is in, one per layer at most.
func (s *Snapshot) Evaluate(u UnitContext) []Assignment {
	return s.EvaluateInto(nil, u)
}

// EvaluateInto appends the unit's assignments to dst, so callers can reuse a buffer.
func (s *Snapshot) EvaluateInto(dst []Assignment, u UnitContext) []Assignment {
	if s == nil {
		return dst
	}
	for _, l := range s.layers {
		id, ok := u.IDs[l.unitType]
		if !ok || id == "" {
			continue
		}
		idx := l.owner[bucket(l.prefix, id)]
		if idx < 0 {
			continue
		}
		if a, in := s.place(l.exps[idx], id, u); in {
			dst = append(dst, a)
		}
	}
	return dst
}

// place applies holdouts, targeting and the variant split for a unit whose
// layer bucket is owned by e. A unit that fails here does not fall through
// to another experiment in the layer (DECISIONS.md D7).
func (s *Snapshot) place(e *experiment, id string, u UnitContext) (Assignment, bool) {
	for _, h := range e.holdouts {
		if h.contains(u) {
			return Assignment{}, false
		}
	}
	if e.targeting != nil && !e.targeting.match(u.Attrs) {
		return Assignment{}, false
	}
	eb := bucket(e.prefix, id)
	for i := range e.variants {
		v := &e.variants[i]
		if eb >= v.start && eb < v.end {
			return Assignment{
				ExperimentID:  e.id,
				ExperimentKey: e.key,
				LayerID:       e.layer.id,
				VariantID:     v.id,
				Variant:       v.key,
				Payload:       v.payload,
				UnitType:      e.unitType,
				UnitID:        id,
				ConfigVersion: s.version,
			}, true
		}
	}
	// Unreachable for a compiled snapshot: splits cover [0, NumBuckets).
	return Assignment{}, false
}

func (h *holdout) contains(u UnitContext) bool {
	id, ok := u.IDs[h.unitType]
	if !ok || id == "" {
		return false
	}
	b := bucket(h.prefix, id)
	return b >= h.start && b < h.end
}

// Compile validates a snapshot and precomputes lookup tables. It rejects any
// snapshot the evaluator could not apply exactly as specified, so the SDK can
// keep its last-known-good snapshot instead.
func Compile(pb *abv1.ConfigSnapshot) (*Snapshot, error) {
	if pb == nil {
		return nil, fmt.Errorf("nil snapshot")
	}
	s := &Snapshot{version: pb.GetVersion(), byKey: map[string]*experiment{}}

	holdouts := map[int64]*holdout{}
	for _, h := range pb.GetHoldouts() {
		if h.GetSalt() == "" || h.GetUnitType() == "" {
			return nil, fmt.Errorf("holdout %d: salt and unit_type are required", h.GetId())
		}
		start, end, err := rangeOf(h.GetRange())
		if err != nil {
			return nil, fmt.Errorf("holdout %d: %w", h.GetId(), err)
		}
		if _, dup := holdouts[h.GetId()]; dup {
			return nil, fmt.Errorf("duplicate holdout id %d", h.GetId())
		}
		holdouts[h.GetId()] = &holdout{prefix: h.GetSalt() + ":", unitType: h.GetUnitType(), start: start, end: end}
	}

	for _, pl := range pb.GetLayers() {
		if pl.GetSalt() == "" {
			return nil, fmt.Errorf("layer %q: empty salt", pl.GetKey())
		}
		if len(pl.GetExperiments()) > 32767 {
			return nil, fmt.Errorf("layer %q: too many experiments", pl.GetKey())
		}
		l := &layer{id: pl.GetId(), key: pl.GetKey(), prefix: pl.GetSalt() + ":"}
		for i := range l.owner {
			l.owner[i] = -1
		}
		for _, pe := range pl.GetExperiments() {
			e, err := compileExperiment(pe, l, holdouts)
			if err != nil {
				return nil, fmt.Errorf("layer %q: experiment %q: %w", pl.GetKey(), pe.GetKey(), err)
			}
			if l.unitType == "" {
				l.unitType = e.unitType
			} else if l.unitType != e.unitType {
				// Mutual exclusion needs one hash input per layer (DECISIONS.md D13).
				return nil, fmt.Errorf("layer %q: experiment %q has unit_type %q but the layer uses %q",
					pl.GetKey(), e.key, e.unitType, l.unitType)
			}
			if _, dup := s.byKey[e.key]; dup {
				return nil, fmt.Errorf("duplicate experiment key %q", e.key)
			}
			e.idx = int16(len(l.exps)) //nolint:gosec // bounded by the check above
			for _, r := range pe.GetAllocation() {
				start, end, err := rangeOf(r)
				if err != nil {
					return nil, fmt.Errorf("experiment %q allocation: %w", e.key, err)
				}
				for b := start; b < end; b++ {
					if l.owner[b] >= 0 {
						return nil, fmt.Errorf("layer %q: bucket %d allocated to both %q and %q",
							pl.GetKey(), b, l.exps[l.owner[b]].key, e.key)
					}
					l.owner[b] = e.idx
				}
			}
			l.exps = append(l.exps, e)
			s.byKey[e.key] = e
		}
		s.layers = append(s.layers, l)
	}
	return s, nil
}

func compileExperiment(pe *abv1.Experiment, l *layer, holdouts map[int64]*holdout) (*experiment, error) {
	if pe.GetKey() == "" || pe.GetSalt() == "" || pe.GetUnitType() == "" {
		return nil, fmt.Errorf("key, salt and unit_type are required")
	}
	e := &experiment{
		id: pe.GetId(), key: pe.GetKey(), prefix: pe.GetSalt() + ":",
		unitType: pe.GetUnitType(), layer: l,
	}
	controls := 0
	for _, pv := range pe.GetVariants() {
		start, end, err := rangeOf(pv.GetSplit())
		if err != nil {
			return nil, fmt.Errorf("variant %q split: %w", pv.GetKey(), err)
		}
		if pv.GetKey() == "" {
			return nil, fmt.Errorf("variant with empty key")
		}
		if pv.GetIsControl() {
			controls++
		}
		e.variants = append(e.variants, variant{
			id: pv.GetId(), key: pv.GetKey(), payload: pv.GetPayloadJson(), start: start, end: end,
		})
	}
	if controls != 1 {
		return nil, fmt.Errorf("need exactly one control variant, have %d", controls)
	}
	if err := checkCoverage(e.variants); err != nil {
		return nil, err
	}
	if t := pe.GetTargeting(); t != nil {
		g, err := compileGroup(t)
		if err != nil {
			return nil, fmt.Errorf("targeting: %w", err)
		}
		e.targeting = g
	}
	for _, hid := range pe.GetHoldoutIds() {
		h, ok := holdouts[hid]
		if !ok {
			return nil, fmt.Errorf("unknown holdout id %d", hid)
		}
		e.holdouts = append(e.holdouts, h)
	}
	return e, nil
}

// checkCoverage requires variant splits to be disjoint and cover [0, NumBuckets).
func checkCoverage(vs []variant) error {
	if len(vs) == 0 {
		return fmt.Errorf("no variants")
	}
	sorted := append([]variant(nil), vs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].start < sorted[j].start })
	next := 0
	for _, v := range sorted {
		if v.start != next {
			return fmt.Errorf("variant splits must be disjoint and cover [0,%d): gap or overlap at %d (variant %q)",
				NumBuckets, next, v.key)
		}
		next = v.end
	}
	if next != NumBuckets {
		return fmt.Errorf("variant splits must cover [0,%d): end at %d", NumBuckets, next)
	}
	return nil
}

func rangeOf(r *abv1.BucketRange) (start, end int, err error) {
	if r == nil {
		return 0, 0, fmt.Errorf("missing bucket range")
	}
	start, end = int(r.GetStart()), int(r.GetEnd())
	if start < 0 || end > NumBuckets || start >= end {
		return 0, 0, fmt.Errorf("invalid bucket range [%d,%d)", start, end)
	}
	return start, end, nil
}
