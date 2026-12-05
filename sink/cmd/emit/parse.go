package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "abplatform/proto/gen/go/abplatform/v1"
)

type event struct {
	topic   string
	key     string
	arrival time.Time
	msg     proto.Message
}

const (
	exposureTopic = "exposures.v1"
	metricTopic   = "metrics.v1"
)

func parseMicros(s string) (time.Time, error) {
	us, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMicro(us).UTC(), nil
}

func parseLine(line string) (*event, error) {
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
		return &event{topic: exposureTopic, key: f[4], arrival: arrival, msg: &abv1.ExposureEvent{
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
		return &event{topic: metricTopic, key: f[4], arrival: arrival, msg: &abv1.MetricEvent{
			EventId: f[1], Ts: timestamppb.New(ts), UnitId: f[4], UnitType: f[5], MetricName: f[6], Value: v,
		}}, nil
	default:
		return nil, fmt.Errorf("unknown record type %q", f[0])
	}
}
