package sdk_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// The SDK as an outside service would use it (phase 17): a throwaway module,
// outside the repo's go.work, that imports the public module path and calls
// GetVariant. A replace directive points at this checkout instead of a tag.
// It must agree with the same evaluation done in-module.
const outsideMain = `package main

import (
	"context"
	"fmt"
	"time"

	"github.com/yluoc/experimentation_platform/sdk/go/client"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

func main() {
	// Local evaluation from a compiled snapshot, as the client does after the
	// config stream delivers one.
	snap, err := eval.Compile(` + snapshotLiteral + `)
	if err != nil {
		panic(err)
	}
	for _, id := range []string{"rider-1", "rider-2", "rider-3", "rider-4", "rider-5"} {
		a, in := snap.GetVariant("surge_rule_v1", eval.UnitContext{IDs: map[string]string{"rider_id": id}})
		fmt.Printf("%s %v %s\n", id, in, a.Variant)
	}
	// The client before any config: not in the experiment, so the caller serves
	// its default (no network call per check).
	c, err := client.New(client.Options{Target: "127.0.0.1:1"})
	if err != nil {
		panic(err)
	}
	_, in := c.GetVariant(context.Background(), "surge_rule_v1",
		eval.UnitContext{IDs: map[string]string{"rider_id": "rider-1"}})
	fmt.Printf("cold-start %v\n", in)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = c.Close(ctx)
}
`

const snapshotLiteral = `&abv1.ConfigSnapshot{Version: 1, Layers: []*abv1.Layer{{
		Id: 1, Key: "pricing", Salt: "pricing-layer",
		Experiments: []*abv1.Experiment{{
			Id: 7, Key: "surge_rule_v1", Salt: "surge", UnitType: "rider_id",
			Allocation: []*abv1.BucketRange{{Start: 0, End: 10000}},
			Variants: []*abv1.Variant{
				{Id: 1, Key: "control", IsControl: true, Split: &abv1.BucketRange{Start: 0, End: 5000}},
				{Id: 2, Key: "treatment", Split: &abv1.BucketRange{Start: 5000, End: 10000}},
			},
		}},
	}}}`

func TestOutsideModuleImport(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a separate module")
	}
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not on PATH")
	}
	_, here, _, _ := runtime.Caller(0)
	sdkDir := filepath.Dir(here)
	protoDir := filepath.Join(sdkDir, "..", "..", "proto")

	dir := t.TempDir()
	gomod := fmt.Sprintf(`module example.com/outside

go 1.26.0

require (
	github.com/yluoc/experimentation_platform/proto v0.0.0
	github.com/yluoc/experimentation_platform/sdk/go v0.0.0
)

replace (
	github.com/yluoc/experimentation_platform/proto => %s
	github.com/yluoc/experimentation_platform/sdk/go => %s
)
`, protoDir, sdkDir)
	write := func(name, s string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", gomod)
	write("main.go", outsideMain)
	// The SDK's go.sum covers every dependency the program needs.
	sum, err := os.ReadFile(filepath.Join(sdkDir, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	write("go.sum", string(sum))

	run := func(args ...string) string {
		cmd := exec.Command(gobin, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	got := run("run", ".")

	// The same evaluation in-module.
	snap, err := eval.Compile(&abv1.ConfigSnapshot{Version: 1, Layers: []*abv1.Layer{{
		Id: 1, Key: "pricing", Salt: "pricing-layer",
		Experiments: []*abv1.Experiment{{
			Id: 7, Key: "surge_rule_v1", Salt: "surge", UnitType: "rider_id",
			Allocation: []*abv1.BucketRange{{Start: 0, End: 10000}},
			Variants: []*abv1.Variant{
				{Id: 1, Key: "control", IsControl: true, Split: &abv1.BucketRange{Start: 0, End: 5000}},
				{Id: 2, Key: "treatment", Split: &abv1.BucketRange{Start: 5000, End: 10000}},
			},
		}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	for _, id := range []string{"rider-1", "rider-2", "rider-3", "rider-4", "rider-5"} {
		a, in := snap.GetVariant("surge_rule_v1", eval.UnitContext{IDs: map[string]string{"rider_id": id}})
		fmt.Fprintf(&want, "%s %v %s\n", id, in, a.Variant)
	}
	want.WriteString("cold-start false\n")
	if got != want.String() {
		t.Errorf("outside module printed\n%s\nwant\n%s", got, want.String())
	}
}
