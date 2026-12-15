// Package batch turns Kafka records into hourly Parquet files. It holds
// everything the sink and the simulator's direct-Parquet mode share: row
// schemas, event-time placement, per-partition buffers and atomic file
// writes. Sharing it is what guarantees both paths write the same schema and
// layout (docs/DESIGN.md §8).
package batch

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// ExposureRow is one ExposureEvent in Parquet. Timestamps are microseconds
// since the Unix epoch, UTC (Parquet TIMESTAMP(MICROS, isAdjustedToUTC)).
type ExposureRow struct {
	EventID        string `parquet:"event_id"`
	TS             int64  `parquet:"ts,timestamp(microsecond)"`
	UnitID         string `parquet:"unit_id"`
	UnitType       string `parquet:"unit_type,dict"`
	ExperimentID   int64  `parquet:"experiment_id"`
	LayerID        int64  `parquet:"layer_id"`
	Variant        string `parquet:"variant,dict"`
	ConfigVersion  int64  `parquet:"config_version"`
	IngestTS       int64  `parquet:"ingest_ts,timestamp(microsecond)"`
	KafkaPartition int32  `parquet:"kafka_partition"`
	KafkaOffset    int64  `parquet:"kafka_offset"`
}

// MetricRow is one MetricEvent in Parquet.
type MetricRow struct {
	EventID        string  `parquet:"event_id"`
	TS             int64   `parquet:"ts,timestamp(microsecond)"`
	UnitID         string  `parquet:"unit_id"`
	UnitType       string  `parquet:"unit_type,dict"`
	MetricName     string  `parquet:"metric_name,dict"`
	Value          float64 `parquet:"value"`
	IngestTS       int64   `parquet:"ingest_ts,timestamp(microsecond)"`
	KafkaPartition int32   `parquet:"kafka_partition"`
	KafkaOffset    int64   `parquet:"kafka_offset"`
}

// Record is the subset of a Kafka record the sink needs. Timestamp is the
// record timestamp (producer CreateTime), stored as ingest_ts.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
}

// ErrDecode marks a record that cannot be turned into a row. Such records go
// to the dead-letter topic; they never stop the sink.
var ErrDecode = errors.New("undecodable record")

// Decoder turns a record into a row and returns the row's event time.
type Decoder[R any] func(rec *Record) (row R, eventTime time.Time, err error)

func validTS(ts interface {
	IsValid() bool
	CheckValid() error
}) error {
	if ts == nil || !ts.IsValid() {
		return fmt.Errorf("%w: missing or invalid ts", ErrDecode)
	}
	return nil
}

// DecodeExposure decodes an abplatform.v1.ExposureEvent.
func DecodeExposure(rec *Record) (ExposureRow, time.Time, error) {
	var ev abv1.ExposureEvent
	if err := proto.Unmarshal(rec.Value, &ev); err != nil {
		return ExposureRow{}, time.Time{}, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	if err := validTS(ev.GetTs()); err != nil {
		return ExposureRow{}, time.Time{}, err
	}
	if ev.GetEventId() == "" || ev.GetUnitId() == "" || ev.GetExperimentId() == 0 || ev.GetVariant() == "" {
		return ExposureRow{}, time.Time{}, fmt.Errorf("%w: exposure missing required field", ErrDecode)
	}
	ts := ev.GetTs().AsTime()
	return ExposureRow{
		EventID:        ev.GetEventId(),
		TS:             ts.UnixMicro(),
		UnitID:         ev.GetUnitId(),
		UnitType:       ev.GetUnitType(),
		ExperimentID:   ev.GetExperimentId(),
		LayerID:        ev.GetLayerId(),
		Variant:        ev.GetVariant(),
		ConfigVersion:  ev.GetConfigVersion(),
		IngestTS:       rec.Timestamp.UnixMicro(),
		KafkaPartition: rec.Partition,
		KafkaOffset:    rec.Offset,
	}, ts, nil
}

// DecodeMetric decodes an abplatform.v1.MetricEvent.
func DecodeMetric(rec *Record) (MetricRow, time.Time, error) {
	var ev abv1.MetricEvent
	if err := proto.Unmarshal(rec.Value, &ev); err != nil {
		return MetricRow{}, time.Time{}, fmt.Errorf("%w: %v", ErrDecode, err)
	}
	if err := validTS(ev.GetTs()); err != nil {
		return MetricRow{}, time.Time{}, err
	}
	if ev.GetEventId() == "" || ev.GetUnitId() == "" || ev.GetMetricName() == "" {
		return MetricRow{}, time.Time{}, fmt.Errorf("%w: metric missing required field", ErrDecode)
	}
	ts := ev.GetTs().AsTime()
	return MetricRow{
		EventID:        ev.GetEventId(),
		TS:             ts.UnixMicro(),
		UnitID:         ev.GetUnitId(),
		UnitType:       ev.GetUnitType(),
		MetricName:     ev.GetMetricName(),
		Value:          ev.GetValue(),
		IngestTS:       rec.Timestamp.UnixMicro(),
		KafkaPartition: rec.Partition,
		KafkaOffset:    rec.Offset,
	}, ts, nil
}
