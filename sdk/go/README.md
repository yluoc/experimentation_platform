# abplatform Go SDK

Local feature-flag and experiment evaluation for services. The client keeps a compiled config snapshot, streamed from the assignment service over gRPC (`WatchConfig`). `GetVariant` is a hash and a few comparisons in memory, with no network call per check. Exposures and metric events go to Kafka in batches, off the request path.

## Install

```
go get github.com/yluoc/experimentation_platform/sdk/go@latest
```

```go
import (
	"github.com/yluoc/experimentation_platform/sdk/go/client"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"
	"github.com/yluoc/experimentation_platform/sdk/go/kafkasink"
)
```

The SDK depends on the generated Protobuf types in the sibling module `github.com/yluoc/experimentation_platform/proto`, which `go get` fetches with it.

## Use

```go
exp, _ := kafkasink.New([]string{"localhost:19092"}, "")         // exposures.v1
met, _ := kafkasink.NewMetrics([]string{"localhost:19092"}, "")  // metrics.v1
c, err := client.New(client.Options{
	Target:        "localhost:9090",  // assignment service gRPC
	ExposureSink:  exp,
	MetricSink:    met,
	TrackUnitType: "rider_id",        // the unit ID Track puts on events
})
if err != nil { ... }
defer c.Close(ctx)
_ = c.WaitForConfig(ctx)             // optional: block until the first snapshot

u := eval.UnitContext{IDs: map[string]string{"rider_id": riderID}, Attrs: map[string]string{"city": "sf"}}
if a, in := c.GetVariant(ctx, "surge_rule_v1", u); in {
	// a.Variant, a.Payload (the variant's payload_json); an exposure was logged
} else {
	// not in the experiment, no config yet, or targeting excluded the unit:
	// serve the default and log nothing
}
c.Track(ctx, u, "booking", 1)        // a metric event, tagged with the unit's assignments
```

- **Before the first snapshot** (cold start, assignment service unreachable), `GetVariant` returns `in == false`, so callers serve their default. After that, the last good snapshot is kept until a new one compiles.
- **`Track`** never blocks. It returns false if the event was dropped (no sink, no unit ID, or a full queue), and `MetricStats()` counts the drops.
- **Metrics:** pass `Registerer` to export the `abp_sdk_*` metrics: config version, stream connected, and the exposure and metric loggers' counters.

See [`docs/INTEGRATION_PRICING.md`](../../docs/INTEGRATION_PRICING.md) for a full integration (an external fare service A/B testing two surge rules), and `examples/pricing-sim/` for runnable code.

## Versions and tags

The SDK is its own Go module in a subdirectory of a multi-module repository, so its releases are tags with the directory as prefix:

```
sdk/go/v0.1.0      →  go get github.com/yluoc/experimentation_platform/sdk/go@v0.1.0
proto/v0.1.0       →  the generated types the SDK requires
```

- A release tags `proto/vX.Y.Z` first, then sets the SDK's `go.mod` to require that version (the `replace ../../proto` line only applies inside this repo), then tags `sdk/go/vX.Y.Z` on that commit.
- Until a tag exists, `go get …@<commit>` resolves to a pseudo-version.
- Semantic import versioning applies: a v2 would live at `…/sdk/go/v2`.
- Breaking changes to the wire format are caught by `make proto-breaking` (buf) in CI.

The repository has no tags yet. Inside the repo, `go.work` links the modules. An outside module can point at a checkout with `replace`, as `TestOutsideModuleImport` (`outside_test.go`) does.
