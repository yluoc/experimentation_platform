// Command emit is the simulator's output stage. It reads simulated events as
// tab-separated lines on stdin, encodes them as the real Protobuf events, and
// either produces them to Kafka (end-to-end mode) or writes Parquet directly
// through the sink's own batch package (fast mode). Both modes therefore
// write the same schema and layout (DECISIONS.md D22).
//
// Input lines are package eventline's format. <arrival> becomes the Kafka
// record timestamp (ingest time); it is later than <ts> for events the
// simulator delivers late.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yluoc/experimentation_platform/sink/batch"
	"github.com/yluoc/experimentation_platform/sink/eventline"
)

type summary struct {
	Mode       string           `json:"mode"`
	Events     map[string]int64 `json:"events"`
	Seconds    float64          `json:"seconds"`
	PerSecond  float64          `json:"events_per_second"`
	Files      int              `json:"files,omitempty"`
	Partitions int              `json:"partitions"`
}

func main() {
	var (
		mode       = flag.String("mode", "parquet", "kafka | parquet")
		brokers    = flag.String("brokers", "localhost:19092", "Kafka brokers (kafka mode)")
		out        = flag.String("out", "data", "data root (parquet mode)")
		partitions = flag.Int("partitions", 6, "partitions per topic (parquet mode; must match the topics in kafka mode)")
		maxRows    = flag.Int("max-rows", 200_000, "rows per partition per flush (parquet mode)")
		lateness   = flag.Duration("lateness", 48*time.Hour, "lateness window (parquet mode; must match the sink)")
		maxSkew    = flag.Duration("max-skew", time.Hour, "max clock skew (parquet mode; must match the sink)")
		fsync      = flag.Bool("fsync", false, "fsync files (parquet mode; off because the output is regenerable)")
		firstOff   = flag.Int64("first-offset", 0, "offset of the first record in every partition (parquet mode); a second pass into the same tree uses a higher one, like records Kafka receives later")
	)
	flag.Parse()
	in := bufio.NewReaderSize(os.Stdin, 1<<20)
	var (
		s   summary
		err error
	)
	start := time.Now()
	switch *mode {
	case "kafka":
		s, err = toKafka(in, strings.Split(*brokers, ","))
	case "parquet":
		s, err = toParquet(in, batch.Options{Root: *out, Lateness: *lateness, MaxSkew: *maxSkew, NoSync: !*fsync}, *partitions, *maxRows, *firstOff)
	default:
		err = fmt.Errorf("unknown -mode %q", *mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "emit:", err)
		os.Exit(1)
	}
	s.Mode = *mode
	s.Partitions = *partitions
	s.Seconds = time.Since(start).Seconds()
	var total int64
	for _, n := range s.Events {
		total += n
	}
	if s.Seconds > 0 {
		s.PerSecond = float64(total) / s.Seconds
	}
	b, _ := json.Marshal(s)
	fmt.Println(string(b))
}

type event = eventline.Event

const (
	exposureTopic = eventline.ExposureTopic
	metricTopic   = eventline.MetricTopic
)

func parseLine(line string) (*event, error) { return eventline.ParseLine(line) }

// readEvents calls fn for every input line.
func readEvents(in *bufio.Reader, fn func(e *event) error) error {
	return eventline.Read(in, func(_ int, e *event) error { return fn(e) })
}

func toKafka(in *bufio.Reader, brokers []string) (summary, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerLinger(20*time.Millisecond),
		kgo.ProducerBatchMaxBytes(1<<20),
		kgo.MaxBufferedRecords(500_000),
	)
	if err != nil {
		return summary{}, err
	}
	defer cl.Close()
	ctx := context.Background()
	var failed atomic.Int64
	var firstErr atomic.Value
	s := summary{Events: map[string]int64{}}
	err = readEvents(in, func(e *event) error {
		r, err := e.Record()
		if err != nil {
			return err
		}
		s.Events[e.Topic]++
		cl.Produce(ctx, r, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
				firstErr.CompareAndSwap(nil, err)
			}
		})
		return nil
	})
	if err != nil {
		return s, err
	}
	if err := cl.Flush(ctx); err != nil {
		return s, err
	}
	if n := failed.Load(); n > 0 {
		return s, fmt.Errorf("%d records failed to produce, first: %v", n, firstErr.Load())
	}
	return s, nil
}

func toParquet(in *bufio.Reader, o batch.Options, partitions, maxRows int, firstOffset int64) (summary, error) {
	w := eventline.NewParquetWriter(o, partitions, maxRows, firstOffset)
	if err := readEvents(in, w.Add); err != nil {
		return summary{Events: w.Events, Files: w.Files}, err
	}
	err := w.Close()
	return summary{Events: w.Events, Files: w.Files}, err
}
