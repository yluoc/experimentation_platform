package eval

import (
	"fmt"
	"testing"

	"github.com/yluoc/experimentation_platform/sdk/go/internal/stattest"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Statistical property tests. Unit IDs are deterministic ("user-0" ...), so
// these tests are seeded by construction and give the same result every run.
// Each uses alpha = 0.001: a correct hash fails one of them by chance with
// probability ~0.1% for a given fixed ID set, and the ID set never changes.
const alpha = 0.001

func ids(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("user-%d", i)
	}
	return out
}

func TestBucketUniformity(t *testing.T) {
	const n = 1_000_000
	counts := make([]int, NumBuckets)
	for _, id := range ids(n) {
		counts[Bucket("uniformity-salt", id)]++
	}
	expected := make([]float64, NumBuckets)
	for i := range expected {
		expected[i] = float64(n) / NumBuckets
	}
	stat, p := stattest.ChiSquareGOF(counts, expected)
	t.Logf("uniformity over %d ids, %d buckets: chi2=%.1f df=%d p=%.4f", n, NumBuckets, stat, NumBuckets-1, p)
	if p < alpha {
		t.Fatalf("bucket distribution not uniform: p=%g", p)
	}
}

func TestVariantSplitWithinTolerance(t *testing.T) {
	const n = 1_000_000
	// Three variants 20/30/50 over a full allocation.
	snap := mustCompile(&abv1.ConfigSnapshot{Layers: []*abv1.Layer{{
		Id: 1, Key: "l", Salt: "layer-split",
		Experiments: []*abv1.Experiment{exp(1, "split", []*abv1.BucketRange{rng(0, NumBuckets)}, []*abv1.Variant{
			{Id: 1, Key: "a", IsControl: true, Split: rng(0, 2000)},
			{Id: 2, Key: "b", Split: rng(2000, 5000)},
			{Id: 3, Key: "c", Split: rng(5000, NumBuckets)},
		})},
	}}})
	idx := map[string]int{"a": 0, "b": 1, "c": 2}
	counts := make([]int, 3)
	for _, id := range ids(n) {
		a, in := snap.GetVariant("split", UnitContext{IDs: map[string]string{"user_id": id}})
		if !in {
			t.Fatal("unit with full allocation not in experiment")
		}
		counts[idx[a.Variant]]++
	}
	expected := []float64{0.2 * n, 0.3 * n, 0.5 * n}
	stat, p := stattest.ChiSquareGOF(counts, expected)
	t.Logf("split counts %v expected %v chi2=%.2f p=%.4f", counts, expected, stat, p)
	if p < alpha {
		t.Fatalf("variant split deviates from 20/30/50: p=%g", p)
	}
}

func TestIndependenceAcrossLayers(t *testing.T) {
	const n = 1_000_000
	snap := mustCompile(&abv1.ConfigSnapshot{Layers: []*abv1.Layer{
		{Id: 1, Key: "a", Salt: "layer-a", Experiments: []*abv1.Experiment{
			exp(1, "ea", []*abv1.BucketRange{rng(0, NumBuckets)}, twoVariants(5000)),
		}},
		{Id: 2, Key: "b", Salt: "layer-b", Experiments: []*abv1.Experiment{
			exp(2, "eb", []*abv1.BucketRange{rng(0, NumBuckets)}, twoVariants(3000)),
		}},
	}})
	var tab [2][2]int
	for _, id := range ids(n) {
		u := UnitContext{IDs: map[string]string{"user_id": id}}
		a, _ := snap.GetVariant("ea", u)
		b, _ := snap.GetVariant("eb", u)
		i, j := 0, 0
		if a.Variant == "treatment" {
			i = 1
		}
		if b.Variant == "treatment" {
			j = 1
		}
		tab[i][j]++
	}
	stat, p := stattest.ChiSquareIndependence2x2(tab)
	t.Logf("2x2 table %v chi2=%.3f p=%.4f", tab, stat, p)
	if p < alpha {
		t.Fatalf("assignment in layer a depends on layer b: p=%g", p)
	}
}

func TestMutualExclusionWithinLayer(t *testing.T) {
	const n = 200_000
	snap := mustCompile(&abv1.ConfigSnapshot{Layers: []*abv1.Layer{{
		Id: 1, Key: "l", Salt: "layer-excl", Experiments: []*abv1.Experiment{
			exp(1, "e1", []*abv1.BucketRange{rng(0, 3000), rng(6000, 7000)}, twoVariants(5000)),
			exp(2, "e2", []*abv1.BucketRange{rng(3000, 6000)}, twoVariants(5000)),
			exp(3, "e3", []*abv1.BucketRange{rng(7000, NumBuckets)}, twoVariants(5000)),
		},
	}}})
	inAny := 0
	for _, id := range ids(n) {
		u := UnitContext{IDs: map[string]string{"user_id": id}}
		got := snap.Evaluate(u)
		if len(got) > 1 {
			t.Fatalf("unit %s in %d experiments of one layer: %+v", id, len(got), got)
		}
		k := 0
		for _, key := range []string{"e1", "e2", "e3"} {
			if _, in := snap.GetVariant(key, u); in {
				k++
			}
		}
		if k > 1 {
			t.Fatalf("unit %s: GetVariant true for %d experiments in one layer", id, k)
		}
		inAny += k
	}
	if inAny != n {
		t.Fatalf("full layer allocation: %d of %d units placed", inAny, n)
	}
}

func TestHoldoutGetsDefault(t *testing.T) {
	const n = 100_000
	pb := &abv1.ConfigSnapshot{
		Holdouts: []*abv1.Holdout{{Id: 9, Key: "h", Salt: "hold", UnitType: "user_id", Range: rng(0, 1000)}},
		Layers: []*abv1.Layer{{Id: 1, Key: "l", Salt: "layer-h", Experiments: []*abv1.Experiment{
			exp(1, "covered", []*abv1.BucketRange{rng(0, NumBuckets)}, twoVariants(5000)),
		}}, {Id: 2, Key: "l2", Salt: "layer-h2", Experiments: []*abv1.Experiment{
			exp(2, "uncovered", []*abv1.BucketRange{rng(0, NumBuckets)}, twoVariants(5000)),
		}}},
	}
	pb.Layers[0].Experiments[0].HoldoutIds = []int64{9}
	snap := mustCompile(pb)
	held := 0
	for _, id := range ids(n) {
		u := UnitContext{IDs: map[string]string{"user_id": id}}
		isHeld := Bucket("hold", id) < 1000
		_, in := snap.GetVariant("covered", u)
		if in == isHeld {
			t.Fatalf("unit %s: held=%v but inExperiment=%v", id, isHeld, in)
		}
		if _, in2 := snap.GetVariant("uncovered", u); !in2 {
			t.Fatalf("holdout leaked into an experiment it does not cover (unit %s)", id)
		}
		if isHeld {
			held++
		}
	}
	t.Logf("held out %d of %d (configured 10%%)", held, n)
}
