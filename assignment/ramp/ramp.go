// Package ramp decides whether a change to a running experiment is safe.
//
// The rule (docs/DESIGN.md §4): while an experiment runs, the only allowed
// change to assignment is adding layer buckets. Anything that could move a
// unit that is already in the experiment (removing buckets, changing splits,
// variants, payloads, targeting, holdouts or unit type) is rejected; it needs
// a new experiment with a new salt.
package ramp

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// NumBuckets is the size of the layer hash space.
const NumBuckets = 10000

// Range is a half-open bucket range [Start, End).
type Range struct {
	Start int `json:"start"`
	End   int `json:"end"`
}

// Variant is the part of a variant that affects what a unit experiences.
type Variant struct {
	Key       string
	IsControl bool
	Split     Range
	Payload   string // canonical JSON
}

// Spec is the assignment-relevant state of one experiment.
type Spec struct {
	UnitType   string
	Allocation []Range
	Variants   []Variant
	Targeting  string // canonical JSON; "" for none
	HoldoutIDs []int64
}

// UnsafeChangeError explains why a change was rejected. The admin API maps
// it to HTTP 409.
type UnsafeChangeError struct{ Reason string }

func (e *UnsafeChangeError) Error() string {
	return "unsafe change to a running experiment: " + e.Reason +
		"; stop this experiment and create a new one (new salt) instead"
}

func unsafe(format string, args ...any) error {
	return &UnsafeChangeError{Reason: fmt.Sprintf(format, args...)}
}

// ValidateRunningChange returns nil if moving a running experiment from old
// to next keeps every already-assigned unit in its variant.
func ValidateRunningChange(old, next Spec) error {
	if err := ValidateRanges(next.Allocation); err != nil {
		return err
	}
	if old.UnitType != next.UnitType {
		return unsafe("unit_type changed from %q to %q", old.UnitType, next.UnitType)
	}
	oldSet, newSet := ToSet(old.Allocation), ToSet(next.Allocation)
	for b := 0; b < NumBuckets; b++ {
		if oldSet[b] && !newSet[b] {
			return unsafe("bucket %d would be removed from the allocation (ramp-down)", b)
		}
	}
	if err := sameVariants(old.Variants, next.Variants); err != nil {
		return err
	}
	if old.Targeting != next.Targeting {
		return unsafe("targeting rules changed")
	}
	if !sameIDs(old.HoldoutIDs, next.HoldoutIDs) {
		return unsafe("holdouts changed from %v to %v", old.HoldoutIDs, next.HoldoutIDs)
	}
	return nil
}

func sameVariants(a, b []Variant) error {
	if len(a) != len(b) {
		return unsafe("number of variants changed from %d to %d", len(a), len(b))
	}
	byKey := func(vs []Variant) []Variant {
		out := slices.Clone(vs)
		sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
		return out
	}
	x, y := byKey(a), byKey(b)
	for i := range x {
		switch {
		case x[i].Key != y[i].Key:
			return unsafe("variant %q removed or renamed", x[i].Key)
		case x[i].Split != y[i].Split:
			return unsafe("variant %q split changed from [%d,%d) to [%d,%d)",
				x[i].Key, x[i].Split.Start, x[i].Split.End, y[i].Split.Start, y[i].Split.End)
		case x[i].IsControl != y[i].IsControl:
			return unsafe("variant %q control flag changed", x[i].Key)
		case x[i].Payload != y[i].Payload:
			return unsafe("variant %q payload changed (that changes the treatment mid-experiment)", x[i].Key)
		}
	}
	return nil
}

func sameIDs(a, b []int64) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// ValidateRanges checks every range is non-empty and inside [0, NumBuckets),
// and that ranges do not overlap each other.
func ValidateRanges(rs []Range) error {
	seen := make([]bool, NumBuckets)
	for _, r := range rs {
		if r.Start < 0 || r.End > NumBuckets || r.Start >= r.End {
			return fmt.Errorf("invalid bucket range [%d,%d): need 0 <= start < end <= %d", r.Start, r.End, NumBuckets)
		}
		for b := r.Start; b < r.End; b++ {
			if seen[b] {
				return fmt.Errorf("bucket ranges overlap at %d", b)
			}
			seen[b] = true
		}
	}
	return nil
}

// ToSet marks every bucket covered by rs.
func ToSet(rs []Range) []bool {
	s := make([]bool, NumBuckets)
	for _, r := range rs {
		for b := max(r.Start, 0); b < min(r.End, NumBuckets); b++ {
			s[b] = true
		}
	}
	return s
}

// FromSet returns the minimal sorted list of ranges covering the set.
func FromSet(s []bool) []Range {
	var out []Range
	for b := 0; b < len(s); {
		if !s[b] {
			b++
			continue
		}
		start := b
		for b < len(s) && s[b] {
			b++
		}
		out = append(out, Range{start, b})
	}
	return out
}

// Added returns the buckets in next that are not in old, as ranges.
func Added(old, next []Range) []Range {
	o, n := ToSet(old), ToSet(next)
	for b := range n {
		n[b] = n[b] && !o[b]
	}
	return FromSet(n)
}

// Count returns the number of buckets covered by rs.
func Count(rs []Range) int {
	n := 0
	for _, v := range ToSet(rs) {
		if v {
			n++
		}
	}
	return n
}

// Format renders ranges for error messages, e.g. "[0,100) [500,600)".
func Format(rs []Range) string {
	parts := make([]string, len(rs))
	for i, r := range rs {
		parts[i] = fmt.Sprintf("[%d,%d)", r.Start, r.End)
	}
	return strings.Join(parts, " ")
}
