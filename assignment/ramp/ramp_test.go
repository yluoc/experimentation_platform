package ramp

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

func base() Spec {
	return Spec{
		UnitType:   "user_id",
		Allocation: []Range{{0, 1000}},
		Variants: []Variant{
			{Key: "control", IsControl: true, Split: Range{0, 5000}, Payload: `{}`},
			{Key: "treatment", Split: Range{5000, NumBuckets}, Payload: `{"on":true}`},
		},
		Targeting:  `{"op":"OP_AND"}`,
		HoldoutIDs: []int64{1, 2},
	}
}

func TestValidateRunningChange(t *testing.T) {
	ok := map[string]func(*Spec){
		"no change":                func(*Spec) {},
		"add adjacent buckets":     func(s *Spec) { s.Allocation = []Range{{0, 2000}} },
		"add disjoint range":       func(s *Spec) { s.Allocation = append(s.Allocation, Range{5000, 5100}) },
		"same buckets re-split":    func(s *Spec) { s.Allocation = []Range{{0, 400}, {400, 1000}} },
		"variants reordered":       func(s *Spec) { s.Variants[0], s.Variants[1] = s.Variants[1], s.Variants[0] },
		"holdout order irrelevant": func(s *Spec) { s.HoldoutIDs = []int64{2, 1} },
	}
	for name, f := range ok {
		t.Run("ok/"+name, func(t *testing.T) {
			next := base()
			f(&next)
			if err := ValidateRunningChange(base(), next); err != nil {
				t.Fatalf("rejected a safe change: %v", err)
			}
		})
	}
	bad := map[string]func(*Spec){
		"remove all buckets":   func(s *Spec) { s.Allocation = nil },
		"shrink":               func(s *Spec) { s.Allocation = []Range{{0, 999}} },
		"move range":           func(s *Spec) { s.Allocation = []Range{{1, 1001}} },
		"split changed":        func(s *Spec) { s.Variants[0].Split = Range{0, 4000}; s.Variants[1].Split = Range{4000, NumBuckets} },
		"variant added":        func(s *Spec) { s.Variants = append(s.Variants, Variant{Key: "t2", Split: Range{9000, NumBuckets}}) },
		"variant renamed":      func(s *Spec) { s.Variants[1].Key = "treatment2" },
		"payload changed":      func(s *Spec) { s.Variants[1].Payload = `{"on":false}` },
		"control flag changed": func(s *Spec) { s.Variants[0].IsControl = false; s.Variants[1].IsControl = true },
		"targeting changed":    func(s *Spec) { s.Targeting = `{"op":"OP_OR"}` },
		"targeting removed":    func(s *Spec) { s.Targeting = "" },
		"holdout added":        func(s *Spec) { s.HoldoutIDs = []int64{1, 2, 3} },
		"unit type changed":    func(s *Spec) { s.UnitType = "device_id" },
	}
	for name, f := range bad {
		t.Run("unsafe/"+name, func(t *testing.T) {
			next := base()
			f(&next)
			err := ValidateRunningChange(base(), next)
			var u *UnsafeChangeError
			if !errors.As(err, &u) {
				t.Fatalf("want UnsafeChangeError, got %v", err)
			}
		})
	}
	// Malformed ranges are a plain validation error, not an unsafe change.
	next := base()
	next.Allocation = []Range{{0, 1000}, {900, 1100}}
	if err := ValidateRunningChange(base(), next); err == nil {
		t.Fatal("overlapping ranges accepted")
	}
}

func TestSetHelpers(t *testing.T) {
	rs := []Range{{10, 20}, {20, 30}, {50, 60}}
	got := FromSet(ToSet(rs))
	if fmt.Sprint(got) != "[{10 30} {50 60}]" {
		t.Fatalf("normalize: %v", got)
	}
	if Count(rs) != 30 {
		t.Fatalf("count: %d", Count(rs))
	}
	if a := Added([]Range{{0, 10}}, []Range{{0, 20}, {30, 40}}); fmt.Sprint(a) != "[{10 20} {30 40}]" {
		t.Fatalf("added: %v", a)
	}
}

// TestRampStickinessProperty: for random sequences of proposed changes, apply
// only those ValidateRunningChange accepts, and check with the real evaluator
// that no unit ever changes variant or leaves the experiment. It also checks
// the validator against an independent oracle: a change is accepted iff it
// removes no bucket and leaves the variants alone.
func TestRampStickinessProperty(t *testing.T) {
	const (
		sequences = 200
		steps     = 25
		units     = 5000
	)
	r := rand.New(rand.NewPCG(1, 2)) // fixed seed
	unitCtx := make([]eval.UnitContext, units)
	for i := range unitCtx {
		unitCtx[i] = eval.UnitContext{IDs: map[string]string{"user_id": fmt.Sprintf("u-%d", i)}}
	}
	accepted, rejected := 0, 0
	for seq := 0; seq < sequences; seq++ {
		cur := base()
		cur.Targeting, cur.HoldoutIDs = "", nil
		cur.Allocation = []Range{{r.IntN(5000), 0}}
		cur.Allocation[0].End = cur.Allocation[0].Start + 1 + r.IntN(500)
		salt := fmt.Sprintf("exp-salt-%d", seq)
		assigned := map[int]string{} // unit -> variant, once in

		check := func(s Spec) {
			snap := compile(t, salt, s)
			for i, u := range unitCtx {
				a, in := snap.GetVariant("e", u)
				prev, was := assigned[i]
				switch {
				case was && !in:
					t.Fatalf("seq %d: unit %d left the experiment (was %s)", seq, i, prev)
				case was && a.Variant != prev:
					t.Fatalf("seq %d: unit %d moved %s -> %s", seq, i, prev, a.Variant)
				case in:
					assigned[i] = a.Variant
				}
			}
		}
		check(cur)
		for step := 0; step < steps; step++ {
			next := propose(r, cur)
			oracle := !removesBuckets(cur.Allocation, next.Allocation) &&
				fmt.Sprint(cur.Variants) == fmt.Sprint(next.Variants)
			err := ValidateRunningChange(cur, next)
			if (err == nil) != oracle {
				t.Fatalf("seq %d step %d: validator=%v oracle accepts=%v\nold=%v\nnew=%v",
					seq, step, err, oracle, cur.Allocation, next.Allocation)
			}
			if err != nil {
				rejected++
				continue
			}
			accepted++
			cur = next
			check(cur)
		}
	}
	t.Logf("%d sequences: %d changes accepted, %d rejected; no unit moved", sequences, accepted, rejected)
	if accepted < 500 || rejected < 500 {
		t.Fatalf("generator is unbalanced (accepted=%d rejected=%d)", accepted, rejected)
	}
}

// propose returns a random change: a ramp-up, an arbitrary re-allocation that
// may remove buckets, or a split change.
func propose(r *rand.Rand, cur Spec) Spec {
	next := cur
	next.Variants = append([]Variant(nil), cur.Variants...)
	switch r.IntN(4) {
	case 0, 1: // ramp up: add a random free range
		set := ToSet(cur.Allocation)
		s := r.IntN(NumBuckets)
		e := min(NumBuckets, s+1+r.IntN(300))
		for b := s; b < e; b++ {
			set[b] = true
		}
		next.Allocation = FromSet(set)
	case 2: // remove a random bucket range (may be a no-op if it hits nothing)
		set := ToSet(cur.Allocation)
		s := r.IntN(NumBuckets)
		e := min(NumBuckets, s+1+r.IntN(3000))
		for b := s; b < e; b++ {
			set[b] = false
		}
		next.Allocation = FromSet(set)
	default: // move the split point
		at := 1 + r.IntN(NumBuckets-1)
		next.Variants[0].Split = Range{0, at}
		next.Variants[1].Split = Range{at, NumBuckets}
	}
	return next
}

func removesBuckets(old, next []Range) bool {
	o, n := ToSet(old), ToSet(next)
	for b := range o {
		if o[b] && !n[b] {
			return true
		}
	}
	return false
}

func compile(t *testing.T, salt string, s Spec) *eval.Snapshot {
	t.Helper()
	e := &abv1.Experiment{Id: 1, Key: "e", Salt: salt, UnitType: s.UnitType}
	for _, a := range s.Allocation {
		e.Allocation = append(e.Allocation, &abv1.BucketRange{Start: int32(a.Start), End: int32(a.End)}) //nolint:gosec
	}
	for _, v := range s.Variants {
		e.Variants = append(e.Variants, &abv1.Variant{
			Key: v.Key, IsControl: v.IsControl,
			Split: &abv1.BucketRange{Start: int32(v.Split.Start), End: int32(v.Split.End)}, //nolint:gosec
		})
	}
	snap, err := eval.Compile(&abv1.ConfigSnapshot{Layers: []*abv1.Layer{{Id: 1, Key: "l", Salt: "layer-" + salt, Experiments: []*abv1.Experiment{e}}}})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}
