package eval

import (
	"strings"
	"testing"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

type op = abv1.TargetingCondition_Operator

func c(attr string, o op, vals ...string) *abv1.TargetingCondition {
	return &abv1.TargetingCondition{Attribute: attr, Operator: o, Values: vals}
}

func TestConditionOperators(t *testing.T) {
	A := abv1.TargetingCondition_OPERATOR_EQ
	tests := []struct {
		name  string
		cond  *abv1.TargetingCondition
		attrs map[string]string
		want  bool
	}{
		{"eq match", c("country", A, "US"), map[string]string{"country": "US"}, true},
		{"eq case-sensitive", c("country", A, "US"), map[string]string{"country": "us"}, false},
		{"eq missing attr", c("country", A, "US"), map[string]string{}, false},
		{"neq", c("country", abv1.TargetingCondition_OPERATOR_NEQ, "US"), map[string]string{"country": "DE"}, true},
		{"neq equal", c("country", abv1.TargetingCondition_OPERATOR_NEQ, "US"), map[string]string{"country": "US"}, false},
		{"neq missing attr is false", c("country", abv1.TargetingCondition_OPERATOR_NEQ, "US"), nil, false},
		{"in", c("country", abv1.TargetingCondition_OPERATOR_IN, "US", "CA"), map[string]string{"country": "CA"}, true},
		{"in miss", c("country", abv1.TargetingCondition_OPERATOR_IN, "US", "CA"), map[string]string{"country": "MX"}, false},
		{"not in", c("country", abv1.TargetingCondition_OPERATOR_NOT_IN, "US", "CA"), map[string]string{"country": "MX"}, true},
		{"not in hit", c("country", abv1.TargetingCondition_OPERATOR_NOT_IN, "US"), map[string]string{"country": "US"}, false},
		{"not in missing attr is false", c("country", abv1.TargetingCondition_OPERATOR_NOT_IN, "US"), nil, false},
		{"num gt", c("age", abv1.TargetingCondition_OPERATOR_NUM_GT, "18"), map[string]string{"age": "18.5"}, true},
		{"num gt equal", c("age", abv1.TargetingCondition_OPERATOR_NUM_GT, "18"), map[string]string{"age": "18"}, false},
		{"num gte equal", c("age", abv1.TargetingCondition_OPERATOR_NUM_GTE, "18"), map[string]string{"age": "18.0"}, true},
		{"num lt", c("age", abv1.TargetingCondition_OPERATOR_NUM_LT, "18"), map[string]string{"age": "-3"}, true},
		{"num lte", c("age", abv1.TargetingCondition_OPERATOR_NUM_LTE, "18"), map[string]string{"age": "18"}, true},
		{"num not a number", c("age", abv1.TargetingCondition_OPERATOR_NUM_GTE, "18"), map[string]string{"age": "old"}, false},
		{"num NaN", c("age", abv1.TargetingCondition_OPERATOR_NUM_LT, "18"), map[string]string{"age": "NaN"}, false},
		{"semver gte equal", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_GTE, "2.1.0"), map[string]string{"app_version": "2.1.0"}, true},
		{"semver numeric not lexical", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_GT, "2.9.0"), map[string]string{"app_version": "2.10.0"}, true},
		{"semver lt", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_LT, "2.1.0"), map[string]string{"app_version": "2.0.9"}, true},
		{"semver prerelease below release", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_LT, "2.1.0"), map[string]string{"app_version": "2.1.0-beta.2"}, true},
		{"semver v prefix and short", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_EQ, "2"), map[string]string{"app_version": "v2.0.0"}, true},
		{"semver build ignored", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_EQ, "1.2.3"), map[string]string{"app_version": "1.2.3+abc"}, true},
		{"semver lte", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_LTE, "1.2.3"), map[string]string{"app_version": "1.2.4"}, false},
		{"semver invalid attr", c("app_version", abv1.TargetingCondition_OPERATOR_SEMVER_GTE, "1.0.0"), map[string]string{"app_version": "latest"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g, err := compileGroup(&abv1.TargetingGroup{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{tt.cond}})
			if err != nil {
				t.Fatal(err)
			}
			if got := g.match(tt.attrs); got != tt.want {
				t.Fatalf("match(%v) = %v, want %v", tt.attrs, got, tt.want)
			}
		})
	}
}

func TestGroups(t *testing.T) {
	// (country IN [US, CA]) OR (platform == ios AND age >= 18)
	rule := &abv1.TargetingGroup{
		Op:         abv1.TargetingGroup_OP_OR,
		Conditions: []*abv1.TargetingCondition{c("country", abv1.TargetingCondition_OPERATOR_IN, "US", "CA")},
		Groups: []*abv1.TargetingGroup{{
			Op: abv1.TargetingGroup_OP_AND,
			Conditions: []*abv1.TargetingCondition{
				c("platform", abv1.TargetingCondition_OPERATOR_EQ, "ios"),
				c("age", abv1.TargetingCondition_OPERATOR_NUM_GTE, "18"),
			},
		}},
	}
	g, err := compileGroup(rule)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		attrs map[string]string
		want  bool
	}{
		{map[string]string{"country": "US"}, true},
		{map[string]string{"country": "DE", "platform": "ios", "age": "30"}, true},
		{map[string]string{"country": "DE", "platform": "ios", "age": "17"}, false},
		{map[string]string{"platform": "ios"}, false},
		{map[string]string{}, false},
	}
	for _, tt := range tests {
		if got := g.match(tt.attrs); got != tt.want {
			t.Errorf("match(%v) = %v, want %v", tt.attrs, got, tt.want)
		}
	}
	// Empty AND is true, empty OR is false.
	and, _ := compileGroup(&abv1.TargetingGroup{Op: abv1.TargetingGroup_OP_AND})
	or, _ := compileGroup(&abv1.TargetingGroup{Op: abv1.TargetingGroup_OP_OR})
	if !and.match(nil) || or.match(nil) {
		t.Error("empty AND must match and empty OR must not")
	}
	// A completely empty group means "no targeting".
	if g, err := compileGroup(&abv1.TargetingGroup{}); g != nil || err != nil {
		t.Errorf("empty group: got %v, %v; want nil, nil", g, err)
	}
}

func TestCompileRejectsBadRules(t *testing.T) {
	bad := []*abv1.TargetingGroup{
		{Op: abv1.TargetingGroup_OP_UNSPECIFIED, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_EQ, "x")}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("", abv1.TargetingCondition_OPERATOR_EQ, "x")}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_EQ)}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_EQ, "x", "y")}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_IN)}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_NUM_GT, "ten")}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_SEMVER_GT, "1.x")}},
		{Op: abv1.TargetingGroup_OP_AND, Conditions: []*abv1.TargetingCondition{c("a", abv1.TargetingCondition_OPERATOR_UNSPECIFIED, "x")}},
	}
	for i, r := range bad {
		if _, err := compileGroup(r); err == nil {
			t.Errorf("rule %d: expected error", i)
		}
	}
}

func TestParseSemver(t *testing.T) {
	valid := map[string]semver{
		"1.2.3":          {1, 2, 3, ""},
		"v1.2.3":         {1, 2, 3, ""},
		"1.2":            {1, 2, 0, ""},
		"7":              {7, 0, 0, ""},
		"1.0.0-rc.1+b42": {1, 0, 0, "rc.1"},
	}
	for s, want := range valid {
		got, ok := parseSemver(s)
		if !ok || got != want {
			t.Errorf("parseSemver(%q) = %+v,%v want %+v", s, got, ok, want)
		}
	}
	for _, s := range []string{"", "v", "1.", "1..2", "1.2.3.4", "a.b.c", "1.2.3-", "-1.0.0", "+1.0.0"} {
		if _, ok := parseSemver(s); ok {
			t.Errorf("parseSemver(%q) accepted", s)
		}
	}
}

func TestSemverPrecedence(t *testing.T) {
	// The ordering example from semver.org §11.
	order := []string{"1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta",
		"1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0", "1.0.1", "1.1.0", "2.0.0"}
	for i := 0; i+1 < len(order); i++ {
		a, _ := parseSemver(order[i])
		b, _ := parseSemver(order[i+1])
		if compareSemver(a, b) != -1 || compareSemver(b, a) != 1 {
			t.Errorf("expected %s < %s", order[i], order[i+1])
		}
	}
}

func TestCompileRejectsBadSnapshots(t *testing.T) {
	valid := func() *abv1.ConfigSnapshot {
		return &abv1.ConfigSnapshot{Layers: []*abv1.Layer{{Id: 1, Key: "l", Salt: "s", Experiments: []*abv1.Experiment{
			exp(1, "e1", []*abv1.BucketRange{rng(0, 100)}, twoVariants(5000)),
		}}}}
	}
	if _, err := Compile(valid()); err != nil {
		t.Fatalf("valid snapshot rejected: %v", err)
	}
	cases := map[string]func(*abv1.ConfigSnapshot){
		"overlapping allocations": func(s *abv1.ConfigSnapshot) {
			s.Layers[0].Experiments = append(s.Layers[0].Experiments,
				exp(2, "e2", []*abv1.BucketRange{rng(50, 150)}, twoVariants(5000)))
		},
		"split gap":      func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Variants[1].Split = rng(5001, NumBuckets) },
		"split overlap":  func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Variants[1].Split = rng(4999, NumBuckets) },
		"split short":    func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Variants[1].Split = rng(5000, 9999) },
		"no control":     func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Variants[0].IsControl = false },
		"two controls":   func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Variants[1].IsControl = true },
		"range too high": func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Allocation[0] = rng(9990, 10001) },
		"empty range":    func(s *abv1.ConfigSnapshot) { s.Layers[0].Experiments[0].Allocation[0] = rng(5, 5) },
		"empty salt":     func(s *abv1.ConfigSnapshot) { s.Layers[0].Salt = "" },
		"unknown holdout": func(s *abv1.ConfigSnapshot) {
			s.Layers[0].Experiments[0].HoldoutIds = []int64{42}
		},
		"duplicate key": func(s *abv1.ConfigSnapshot) {
			s.Layers = append(s.Layers, &abv1.Layer{Id: 2, Key: "l2", Salt: "s2", Experiments: []*abv1.Experiment{
				exp(3, "e1", []*abv1.BucketRange{rng(0, 10)}, twoVariants(5000))}})
		},
		"mixed unit types in layer": func(s *abv1.ConfigSnapshot) {
			e := exp(2, "e2", []*abv1.BucketRange{rng(200, 300)}, twoVariants(5000))
			e.UnitType = "device_id"
			s.Layers[0].Experiments = append(s.Layers[0].Experiments, e)
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := valid()
			mutate(s)
			if _, err := Compile(s); err == nil {
				t.Fatal("expected error")
			} else if strings.TrimSpace(err.Error()) == "" {
				t.Fatal("empty error message")
			}
		})
	}
}

func TestMissingUnitIDAndUnknownKey(t *testing.T) {
	snap := mustCompile(&abv1.ConfigSnapshot{Layers: []*abv1.Layer{{Id: 1, Key: "l", Salt: "s", Experiments: []*abv1.Experiment{
		exp(1, "e1", []*abv1.BucketRange{rng(0, NumBuckets)}, twoVariants(5000)),
	}}}})
	if _, in := snap.GetVariant("e1", UnitContext{IDs: map[string]string{"device_id": "d"}}); in {
		t.Error("unit without user_id placed in a user_id experiment")
	}
	if _, in := snap.GetVariant("nope", user(1)); in {
		t.Error("unknown experiment key returned inExperiment")
	}
	var nilSnap *Snapshot
	if _, in := nilSnap.GetVariant("e1", user(1)); in {
		t.Error("nil snapshot (cold start) returned inExperiment")
	}
}
