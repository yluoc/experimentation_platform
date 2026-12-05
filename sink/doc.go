// Package sink consumes exposure and metric events from Kafka and writes
// hourly Parquet files partitioned by event time (docs/DESIGN.md §8).
//
//   - batch: row schemas, event-time placement, per-partition buffers, atomic file writes
//   - consumer: the consumer-group loop, commit-after-rename, crash recovery, metrics
//   - datacheck: scans a data tree (used by tests and cmd/pqcheck)
//   - cmd/sink: the sink binary; cmd/emit: simulator output (Kafka or direct Parquet);
//     cmd/pqcheck: verify a tree against simulator ground truth; cmd/pipebench: benchmarks
package sink
