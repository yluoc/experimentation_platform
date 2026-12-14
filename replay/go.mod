module github.com/yluoc/experimentation_platform/replay

go 1.26.0

replace (
	github.com/yluoc/experimentation_platform/proto => ../proto
	github.com/yluoc/experimentation_platform/sink => ../sink
)

require (
	github.com/yluoc/experimentation_platform/proto v0.0.0
	github.com/yluoc/experimentation_platform/sink v0.0.0
	github.com/twmb/franz-go v1.22.4
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/parquet-go/bitpack v1.1.1 // indirect
	github.com/parquet-go/jsonlite v1.5.7 // indirect
	github.com/parquet-go/parquet-go v0.33.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.2 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
	google.golang.org/grpc v1.85.0 // indirect
)
