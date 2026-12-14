-- Stage 1: read the sink's Parquet and remove duplicate events.
--
-- In:  $exposure_files, $metric_files: the *.parquet files under
--      <data>/exposures/date=*/hour=*/ and <data>/metrics/date=*/hour=*/
--      (never <data>/late/, never *.tmp), listed by the runner;
--      $lo, $hi: the date= partitions to read (inclusive), see
--      analysis.sqlengine.read_range.
-- Out: exposures, metrics (one row per event_id), read_counts.
--
-- Columns are matched by name (union_by_name): a file that lacks a column
-- reads as NULL in it, as with an explicit schema. Timestamps are
-- TIMESTAMP(MICROS, UTC) in the files and become UTC TIMESTAMPs here.
-- A statement that reads a file list is skipped by the runner when the list
-- is empty (read_parquet needs at least one file); the tables stay empty.

CREATE OR REPLACE TABLE exposures_raw (
    event_id VARCHAR, ts TIMESTAMP, unit_id VARCHAR, unit_type VARCHAR,
    experiment_id BIGINT, variant VARCHAR,
    ingest_ts TIMESTAMP, kafka_partition INTEGER, kafka_offset BIGINT, date DATE
);

CREATE OR REPLACE TABLE metrics_raw (
    event_id VARCHAR, ts TIMESTAMP, unit_id VARCHAR, unit_type VARCHAR,
    metric_name VARCHAR, value DOUBLE,
    ingest_ts TIMESTAMP, kafka_partition INTEGER, kafka_offset BIGINT, date DATE
);

INSERT INTO exposures_raw
SELECT event_id, timezone('UTC', ts), unit_id, unit_type, experiment_id, variant,
       timezone('UTC', ingest_ts), kafka_partition, kafka_offset, date
FROM read_parquet($exposure_files, hive_partitioning = true, union_by_name = true)
WHERE date BETWEEN $lo AND $hi;

INSERT INTO metrics_raw
SELECT event_id, timezone('UTC', ts), unit_id, unit_type, metric_name, value,
       timezone('UTC', ingest_ts), kafka_partition, kafka_offset, date
FROM read_parquet($metric_files, hive_partitioning = true, union_by_name = true)
WHERE date BETWEEN $lo AND $hi;

-- Dedupe (D24): the sink keeps producer retries, so one event_id can appear
-- more than once. Keep the copy with the earliest
-- (ingest_ts, kafka_partition, kafka_offset); the choice is deterministic.
CREATE OR REPLACE TABLE exposures AS
SELECT * FROM exposures_raw
QUALIFY row_number() OVER (
    PARTITION BY event_id
    ORDER BY ingest_ts NULLS FIRST, kafka_partition NULLS FIRST, kafka_offset NULLS FIRST
) = 1;

CREATE OR REPLACE TABLE metrics AS
SELECT * FROM metrics_raw
QUALIFY row_number() OVER (
    PARTITION BY event_id
    ORDER BY ingest_ts NULLS FIRST, kafka_partition NULLS FIRST, kafka_offset NULLS FIRST
) = 1;

CREATE OR REPLACE TABLE read_counts AS
SELECT 'exposures' AS topic,
       (SELECT count(*) FROM exposures_raw) AS rows_read,
       (SELECT count(*) FROM exposures_raw) - (SELECT count(*) FROM exposures) AS duplicates_removed
UNION ALL
SELECT 'metrics',
       (SELECT count(*) FROM metrics_raw),
       (SELECT count(*) FROM metrics_raw) - (SELECT count(*) FROM metrics);
