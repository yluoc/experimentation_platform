# SinkDeadLetters

**Meaning.** In the last 10 minutes the sink sent at least one record to `deadletter.v1` instead of Parquet (`abp_sink_dead_lettered_total` increased). A record is dead-lettered when it can't be decoded as the topic's Protobuf message (`batch.ErrDecode`); `abp_sink_decode_errors_total` counts the same records.

**Impact.** Those events are missing from the analysis. A few malformed records are usually a single bad producer. A steady rate usually means a schema change was deployed without the sink, or a producer writes to the wrong topic.

## Check

1. Rate per topic in Grafana: "Dead letters, decode errors, late events". The topic tells you which producer to look at.
2. Look at the records:
   ```
   kubectl -n abplatform exec statefulset/abp-redpanda -- rpk topic consume deadletter.v1 -n 5 -o -5
   ```
   The headers carry `source_topic`, `source_partition`, `source_offset` and `error`.
3. Sink logs around the time the alert started:
   ```
   kubectl -n abplatform logs deploy/abp-sink --since 30m | grep -i dead
   ```

## Fix

- Schema mismatch: deploy the sink built from the same `proto/` version as the producer (`make proto-check` guards this in CI; `make proto-breaking` catches breaking changes).
- Bad producer: fix the producer. Dead-lettered records keep their original bytes, so once the cause is fixed they can be replayed into the source topic.

The alert resolves 10 minutes after the last dead-lettered record.
