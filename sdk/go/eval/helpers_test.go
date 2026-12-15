package eval

import (
	"fmt"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

func rng(start, end int32) *abv1.BucketRange { return &abv1.BucketRange{Start: start, End: end} }

// twoVariants returns a control/treatment split at `at` (out of 10000).
func twoVariants(at int32) []*abv1.Variant {
	return []*abv1.Variant{
		{Id: 1, Key: "control", IsControl: true, Split: rng(0, at)},
		{Id: 2, Key: "treatment", Split: rng(at, NumBuckets)},
	}
}

func exp(id int64, key string, alloc []*abv1.BucketRange, vs []*abv1.Variant) *abv1.Experiment {
	return &abv1.Experiment{
		Id: id, Key: key, Salt: "salt-" + key, UnitType: "user_id",
		Allocation: alloc, Variants: vs,
	}
}

func mustCompile(pb *abv1.ConfigSnapshot) *Snapshot {
	s, err := Compile(pb)
	if err != nil {
		panic(err)
	}
	return s
}

func user(i int) UnitContext {
	return UnitContext{IDs: map[string]string{"user_id": fmt.Sprintf("user-%d", i)}}
}
