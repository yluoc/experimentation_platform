// Package eventline is the text form of the platform's events used by the
// simulator (`emit`) and by dataset replay (`replay`): one tab-separated line
// per event, encoded to the real Protobuf events, written to Kafka or to the
// sink's Parquet layout (DECISIONS.md D22, D61).
//
//	E <event_id> <ts> <arrival> <unit_id> <unit_type> <experiment_id> <layer_id> <variant> <config_version>
//	M <event_id> <ts> <arrival> <unit_id> <unit_type> <metric_name> <value>
//
// Timestamps are integer microseconds since the Unix epoch. <arrival> becomes
// the Kafka record timestamp (ingest time).
package eventline

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Event is one parsed line.
type Event struct {
	Topic   string
	Key     string // the unit id (Kafka record key)
	Arrival time.Time
	Msg     proto.Message
}

// Topics.
const (
	ExposureTopic = "exposures.v1"
	MetricTopic   = "metrics.v1"
)

func parseMicros(s string) (time.Time, error) {
	us, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMicro(us).UTC(), nil
}

// ParseLine parses one line (without the newline).
func ParseLine(line string) (*Event, error) {
	f := strings.Split(line, "\t")
	if len(f) < 4 {
		return nil, fmt.Errorf("too few fields (%d)", len(f))
	}
	ts, err := parseMicros(f[2])
	if err != nil {
		return nil, fmt.Errorf("ts: %w", err)
	}
	arrival, err := parseMicros(f[3])
	if err != nil {
		return nil, fmt.Errorf("arrival: %w", err)
	}
	switch f[0] {
	case "E":
		if len(f) != 10 {
			return nil, fmt.Errorf("exposure line has %d fields, want 10", len(f))
		}
		var nums [3]int64
		for i, idx := range []int{6, 7, 9} {
			if nums[i], err = strconv.ParseInt(f[idx], 10, 64); err != nil {
				return nil, fmt.Errorf("field %d: %w", idx, err)
			}
		}
		return &Event{Topic: ExposureTopic, Key: f[4], Arrival: arrival, Msg: &abv1.ExposureEvent{
			EventId: f[1], Ts: timestamppb.New(ts), UnitId: f[4], UnitType: f[5],
			ExperimentId: nums[0], LayerId: nums[1], Variant: f[8], ConfigVersion: nums[2],
		}}, nil
	case "M":
		if len(f) != 8 {
			return nil, fmt.Errorf("metric line has %d fields, want 8", len(f))
		}
		v, err := strconv.ParseFloat(f[7], 64)
		if err != nil {
			return nil, fmt.Errorf("value: %w", err)
		}
		return &Event{Topic: MetricTopic, Key: f[4], Arrival: arrival, Msg: &abv1.MetricEvent{
			EventId: f[1], Ts: timestamppb.New(ts), UnitId: f[4], UnitType: f[5], MetricName: f[6], Value: v,
		}}, nil
	default:
		return nil, fmt.Errorf("unknown record type %q", f[0])
	}
}

// Read calls fn for every line of in with its 1-based line number.
func Read(in *bufio.Reader, fn func(n int, e *Event) error) error {
	n := 0
	for {
		line, err := in.ReadSlice('\n')
		if len(line) > 0 {
			n++
			e, perr := ParseLine(strings.TrimRight(string(line), "\r\n"))
			if perr != nil {
				return fmt.Errorf("line %d: %w", n, perr)
			}
			if err := fn(n, e); err != nil {
				return err
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
