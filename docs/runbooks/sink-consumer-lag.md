# SinkConsumerLagGrowing

**Meaning.** The sink's consumer group (`abp-sink`) is more than 10,000 records behind the high watermark of `exposures.v1` + `metrics.v1`, and the lag hasn't shrunk in the last 10 minutes, for at least 5 minutes. Events are reaching Kafka but not Parquet. The next daily run will analyse an incomplete day. Its freshness check may block it, which then fires `PipelineRunFailed`.

**Impact.** Results are delayed, not wrong: once the sink catches up, the late-data DAG (`abplatform_late_data`) sees the input fingerprint change and re-runs the affected days.

## Check

1. Is the sink running?
   ```
   kubectl -n abplatform get pods -l app.kubernetes.io/name=sink
   kubectl -n abplatform logs deploy/abp-sink --tail 100
   ```
   Look for restarts (OOMKilled), Kafka connection errors, or write errors on `/data/events`.
2. Lag per partition, as the broker sees it:
   ```
   kubectl -n abplatform exec statefulset/abp-redpanda -- rpk group describe abp-sink
   ```
   If one partition lags and the rest don't, look for a stuck flush (`abp_sink_flush_duration_seconds` in Grafana).
3. Is the data volume full?
   ```
   kubectl -n abplatform exec deploy/abp-sink -- df -h /data
   ```
4. Has the input rate jumped (a replay or backfill)? Check the "Kafka records/s by topic" panel. A burst that drains on its own needs no action: the alert resolves once the lag shrinks.

## Fix

- Crash loop or OOM: raise `sink.resources.limits.memory` in the chart values and `helm upgrade`. The sink resumes from its committed offsets, and files are written atomically (tmp + rename), so a restart loses nothing.
- Volume full: grow `data.storage`, or delete old run directories under `/data/pipeline`.
- Broker unreachable: check `kubectl -n abplatform get pods -l app.kubernetes.io/name=redpanda` and the Redpanda logs.

The alert resolves on its own once the lag drops below 10,000.
