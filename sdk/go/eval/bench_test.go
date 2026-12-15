package eval

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// benchSnapshot builds n running experiments spread over layers of at most 10
// experiments each (1000 buckets per experiment, 2 variants). Every third
// experiment has a targeting rule (country IN [...] AND app_version >= 2.0.0),
// so the benchmark includes rule evaluation.
func benchSnapshot(n int) *Snapshot {
	pb := &abv1.ConfigSnapshot{Version: 1}
	for i := 0; i < n; i++ {
		li := i / 10
		if li == len(pb.Layers) {
			pb.Layers = append(pb.Layers, &abv1.Layer{Id: int64(li + 1), Key: fmt.Sprintf("layer-%d", li), Salt: fmt.Sprintf("layer-salt-%d", li)})
		}
		slot := int32(i % 10)
		e := exp(int64(i+1), fmt.Sprintf("exp-%d", i), []*abv1.BucketRange{rng(slot*1000, slot*1000+1000)}, twoVariants(5000))
		if i%3 == 0 {
			e.Targeting = &abv1.TargetingGroup{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{
				c("country", abv1.TargetingCondition_OPERATOR_IN, "US", "CA", "GB"),
				c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_GTE, "2.0.0"),
			}}
		}
		pb.Layers[li].Experiments = append(pb.Layers[li].Experiments, e)
	}
	return mustCompile(pb)
}

func benchUnits(n int) []UnitContext {
	us := make([]UnitContext, n)
	for i := range us {
		us[i] = UnitContext{
			IDs:   map[string]string{"user_id": fmt.Sprintf("user-%08d", i)},
			Attrs: map[string]string{"country": "US", "app_version": "2.3.1"},
		}
	}
	return us
}

// BenchmarkGetVariant measures one GetVariant call (hash layer bucket, look up
// owner, holdouts, targeting, hash experiment bucket) with N experiments live.
func BenchmarkGetVariant(b *testing.B) {
	units := benchUnits(4096)
	for _, n := range []int{1, 10, 100} {
		snap := benchSnapshot(n)
		keys := make([]string, n)
		for i := range keys {
			keys[i] = fmt.Sprintf("exp-%d", i)
		}
		b.Run(fmt.Sprintf("experiments=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				snap.GetVariant(keys[i%n], units[i&4095])
				i++
			}
		})
	}
}

// BenchmarkEvaluateAll evaluates every layer for a unit (one bucket lookup per layer).
func BenchmarkEvaluateAll(b *testing.B) {
	units := benchUnits(4096)
	for _, n := range []int{1, 10, 100} {
		snap := benchSnapshot(n)
		b.Run(fmt.Sprintf("experiments=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			buf := make([]Assignment, 0, 16)
			i := 0
			for b.Loop() {
				buf = snap.EvaluateInto(buf[:0], units[i&4095])
				i++
			}
		})
	}
}

// BenchmarkGetVariantParallel runs GetVariant on all GOMAXPROCS goroutines and
// reports evaluations per second per core (total evals / wall time / GOMAXPROCS).
func BenchmarkGetVariantParallel(b *testing.B) {
	const n = 100
	snap := benchSnapshot(n)
	units := benchUnits(4096)
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("exp-%d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			snap.GetVariant(keys[i%n], units[i&4095])
			i++
		}
	})
	elapsed := time.Since(start)
	b.ReportMetric(float64(b.N)/elapsed.Seconds()/float64(runtime.GOMAXPROCS(0)), "evals/s/core")
}

// TestGetVariantZeroAlloc pins the "no allocations on the hot path" property.
func TestGetVariantZeroAlloc(t *testing.T) {
	snap := benchSnapshot(100)
	units := benchUnits(64)
	i := 0
	allocs := testing.AllocsPerRun(1000, func() {
		snap.GetVariant("exp-42", units[i&63])
		i++
	})
	if allocs != 0 {
		t.Fatalf("GetVariant allocates %.1f times per call", allocs)
	}
}
