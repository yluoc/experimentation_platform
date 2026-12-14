module github.com/yluoc/experimentation_platform/examples/pricing-sim

go 1.26.0

require (
	github.com/yluoc/experimentation_platform/proto v0.0.0
	github.com/yluoc/experimentation_platform/sdk/go v0.0.0
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/twmb/franz-go v1.22.4 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.2 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
	google.golang.org/grpc v1.85.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// An outside service would require tagged versions (sdk/go/README.md); this
// example builds against the checkout. Build with GOWORK=off: it is not in
// go.work, on purpose, so it resolves the SDK the way a consumer does.
replace (
	github.com/yluoc/experimentation_platform/proto => ../../proto
	github.com/yluoc/experimentation_platform/sdk/go => ../../sdk/go
)
