package eval

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// group is a compiled TargetingGroup. A condition on an attribute the unit
// does not have is false for every operator, including NEQ and NOT_IN, so
// missing data never widens an audience (DECISIONS.md D12).
type group struct {
	and    bool
	conds  []cond
	groups []*group
}

type cond struct {
	attr string
	op   abv1.TargetingCondition_Operator
	str  string
	set  map[string]struct{}
	num  float64
	ver  semver
}

func (g *group) match(attrs map[string]string) bool {
	if g.and {
		for i := range g.conds {
			if !g.conds[i].match(attrs) {
				return false
			}
		}
		for _, sub := range g.groups {
			if !sub.match(attrs) {
				return false
			}
		}
		return true
	}
	for i := range g.conds {
		if g.conds[i].match(attrs) {
			return true
		}
	}
	for _, sub := range g.groups {
		if sub.match(attrs) {
			return true
		}
	}
	return false
}

func (c *cond) match(attrs map[string]string) bool {
	v, ok := attrs[c.attr]
	if !ok {
		return false
	}
	switch c.op {
	case abv1.TargetingCondition_OPERATOR_EQ:
		return v == c.str
	case abv1.TargetingCondition_OPERATOR_NEQ:
		return v != c.str
	case abv1.TargetingCondition_OPERATOR_IN:
		_, in := c.set[v]
		return in
	case abv1.TargetingCondition_OPERATOR_NOT_IN:
		_, in := c.set[v]
		return !in
	case abv1.TargetingCondition_OPERATOR_NUM_GT, abv1.TargetingCondition_OPERATOR_NUM_GTE,
		abv1.TargetingCondition_OPERATOR_NUM_LT, abv1.TargetingCondition_OPERATOR_NUM_LTE:
		x, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(x) {
			return false
		}
		switch c.op {
		case abv1.TargetingCondition_OPERATOR_NUM_GT:
			return x > c.num
		case abv1.TargetingCondition_OPERATOR_NUM_GTE:
			return x >= c.num
		case abv1.TargetingCondition_OPERATOR_NUM_LT:
			return x < c.num
		default:
			return x <= c.num
		}
	default: // semver operators (validated at compile time)
		x, ok := parseSemver(v)
		if !ok {
			return false
		}
		cmp := compareSemver(x, c.ver)
		switch c.op {
		case abv1.TargetingCondition_OPERATOR_SEMVER_EQ:
			return cmp == 0
		case abv1.TargetingCondition_OPERATOR_SEMVER_GT:
			return cmp > 0
		case abv1.TargetingCondition_OPERATOR_SEMVER_GTE:
			return cmp >= 0
		case abv1.TargetingCondition_OPERATOR_SEMVER_LT:
			return cmp < 0
		default:
			return cmp <= 0
		}
	}
}

// compileGroup validates and precompiles a rule tree. An empty group with no
// operator is treated as "match everyone" (same as no targeting).
func compileGroup(t *abv1.TargetingGroup) (*group, error) {
	if t.GetOp() == abv1.TargetingGroup_OP_UNSPECIFIED && len(t.GetConditions()) == 0 && len(t.GetGroups()) == 0 {
		return nil, nil
	}
	return compileGroupRec(t, 0)
}

func compileGroupRec(t *abv1.TargetingGroup, depth int) (*group, error) {
	if depth > 16 {
		return nil, fmt.Errorf("rule tree deeper than 16 levels")
	}
	g := &group{}
	switch t.GetOp() {
	case abv1.TargetingGroup_OP_AND:
		g.and = true
	case abv1.TargetingGroup_OP_OR:
	default:
		return nil, fmt.Errorf("group op must be AND or OR")
	}
	for _, pc := range t.GetConditions() {
		c, err := compileCond(pc)
		if err != nil {
			return nil, err
		}
		g.conds = append(g.conds, c)
	}
	for _, sub := range t.GetGroups() {
		sg, err := compileGroupRec(sub, depth+1)
		if err != nil {
			return nil, err
		}
		g.groups = append(g.groups, sg)
	}
	return g, nil
}

func compileCond(pc *abv1.TargetingCondition) (cond, error) {
	c := cond{attr: pc.GetAttribute(), op: pc.GetOperator()}
	if c.attr == "" {
		return c, fmt.Errorf("condition with empty attribute")
	}
	vals := pc.GetValues()
	one := func() (string, error) {
		if len(vals) != 1 {
			return "", fmt.Errorf("attribute %q: operator %s needs exactly one value, got %d", c.attr, c.op, len(vals))
		}
		return vals[0], nil
	}
	switch c.op {
	case abv1.TargetingCondition_OPERATOR_EQ, abv1.TargetingCondition_OPERATOR_NEQ:
		v, err := one()
		if err != nil {
			return c, err
		}
		c.str = v
	case abv1.TargetingCondition_OPERATOR_IN, abv1.TargetingCondition_OPERATOR_NOT_IN:
		if len(vals) == 0 {
			return c, fmt.Errorf("attribute %q: %s needs at least one value", c.attr, c.op)
		}
		c.set = make(map[string]struct{}, len(vals))
		for _, v := range vals {
			c.set[v] = struct{}{}
		}
	case abv1.TargetingCondition_OPERATOR_NUM_GT, abv1.TargetingCondition_OPERATOR_NUM_GTE,
		abv1.TargetingCondition_OPERATOR_NUM_LT, abv1.TargetingCondition_OPERATOR_NUM_LTE:
		v, err := one()
		if err != nil {
			return c, err
		}
		x, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(x) {
			return c, fmt.Errorf("attribute %q: %q is not a number", c.attr, v)
		}
		c.num = x
	case abv1.TargetingCondition_OPERATOR_SEMVER_EQ, abv1.TargetingCondition_OPERATOR_SEMVER_GT,
		abv1.TargetingCondition_OPERATOR_SEMVER_GTE, abv1.TargetingCondition_OPERATOR_SEMVER_LT,
		abv1.TargetingCondition_OPERATOR_SEMVER_LTE:
		v, err := one()
		if err != nil {
			return c, err
		}
		ver, ok := parseSemver(v)
		if !ok {
			return c, fmt.Errorf("attribute %q: %q is not a semantic version", c.attr, v)
		}
		c.ver = ver
	default:
		return c, fmt.Errorf("attribute %q: unsupported operator %s", c.attr, c.op)
	}
	return c, nil
}

// semver is MAJOR.MINOR.PATCH[-PRERELEASE][+BUILD] (semver.org 2.0.0).
// A leading "v" is accepted and MINOR/PATCH default to 0 ("2" == "2.0.0"),
// because app versions in the wild are often written that way.
type semver struct {
	major, minor, patch uint64
	pre                 string // empty for a release
}

func parseSemver(s string) (semver, bool) {
	var v semver
	s = strings.TrimPrefix(s, "v")
	if i := strings.IndexByte(s, '+'); i >= 0 {
		s = s[:i] // build metadata is ignored for precedence
	}
	core := s
	if i := strings.IndexByte(s, '-'); i >= 0 {
		core, v.pre = s[:i], s[i+1:]
		if v.pre == "" {
			return v, false
		}
	}
	if strings.Count(core, ".") > 2 {
		return v, false
	}
	nums := [3]*uint64{&v.major, &v.minor, &v.patch}
	rest := core
	for i := 0; i < 3; i++ {
		part, after, found := strings.Cut(rest, ".")
		n, err := strconv.ParseUint(part, 10, 64) // rejects "", signs, letters
		if err != nil {
			return v, false
		}
		*nums[i] = n
		if !found {
			break
		}
		rest = after
	}
	return v, true
}

func compareSemver(a, b semver) int {
	for _, p := range [3][2]uint64{{a.major, b.major}, {a.minor, b.minor}, {a.patch, b.patch}} {
		if p[0] != p[1] {
			if p[0] < p[1] {
				return -1
			}
			return 1
		}
	}
	switch {
	case a.pre == b.pre:
		return 0
	case a.pre == "":
		return 1 // a release ranks above any pre-release
	case b.pre == "":
		return -1
	}
	return comparePrerelease(a.pre, b.pre)
}

// comparePrerelease compares dot-separated identifiers: numeric identifiers
// numerically, numeric < alphanumeric, otherwise ASCII order; a shorter list
// ranks lower when all shared identifiers are equal.
func comparePrerelease(a, b string) int {
	for a != "" && b != "" {
		var x, y string
		x, a, _ = strings.Cut(a, ".")
		y, b, _ = strings.Cut(b, ".")
		xn, xerr := strconv.ParseUint(x, 10, 64)
		yn, yerr := strconv.ParseUint(y, 10, 64)
		switch {
		case xerr == nil && yerr == nil:
			if xn != yn {
				if xn < yn {
					return -1
				}
				return 1
			}
		case xerr == nil:
			return -1
		case yerr == nil:
			return 1
		default:
			if c := strings.Compare(x, y); c != 0 {
				return c
			}
		}
	}
	switch {
	case a == "" && b == "":
		return 0
	case a == "":
		return -1
	default:
		return 1
	}
}
