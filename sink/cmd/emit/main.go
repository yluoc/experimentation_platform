// Command emit is the simulator's output stage. It reads simulated events as
// tab-separated lines on stdin, encodes them as the real Protobuf events, and
// either produces them to Kafka (end-to-end mode) or writes Parquet directly
// through the sink's own batch package (fast mode). Both modes therefore
// write the same schema and layout (DECISIONS.md D22).
//
// Input lines (timestamps are integer microseconds since the Unix epoch):
//
//	E <event_id> <ts> <arrival> <unit_id> <unit_type> <experiment_id> <layer_id> <variant> <config_version>
//	M <event_id> <ts> <arrival> <unit_id> <unit_type> <metric_name> <value>
//
// <arrival> becomes the Kafka record timestamp (ingest time). It is later
// than <ts> for events the simulator delivers late.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"abplatform/sink/batch"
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

// readEvents calls fn for every input line.
func readEvents(in *bufio.Reader, fn func(e *event) error) error {
	n := 0
	for {
		line, err := in.ReadSlice('\n')
		if len(line) > 0 {
			n++
			e, perr := parseLine(strings.TrimRight(string(line), "\r\n"))
			if perr != nil {
				return fmt.Errorf("line %d: %w", n, perr)
			}
			if err := fn(e); err != nil {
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

func encode(e *event) (*kgo.Record, error) {
	v, err := proto.Marshal(e.msg)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: e.topic, Key: []byte(e.key), Value: v, Timestamp: e.arrival}, nil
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
		r, err := encode(e)
		if err != nil {
			return err
		}
		s.Events[e.topic]++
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

type partKey struct {
	topic string
	p     int32
}

func toParquet(in *bufio.Reader, o batch.Options, partitions, maxRows int, firstOffset int64) (summary, error) {
	type part struct {
		buf  batch.Buffer
		next int64
	}
	parts := map[partKey]*part{}
	partitioners := map[string]kgo.TopicPartitioner{}
	s := summary{Events: map[string]int64{}}
	flush := func(p *part) error {
		files, err := p.buf.Flush()
		s.Files += len(files)
		return err
	}
	err := readEvents(in, func(e *event) error {
		r, err := encode(e)
		if err != nil {
			return err
		}
		tpart := partitioners[e.topic]
		if tpart == nil {
			// The same partitioner franz-go uses when producing (Kafka's
			// murmur2 of the key), so files land in the same partitions as
			// in kafka mode.
			tpart = kgo.StickyKeyPartitioner(nil).ForTopic(e.topic)
			partitioners[e.topic] = tpart
		}
		k := partKey{e.topic, int32(tpart.Partition(r, partitions))} //nolint:gosec // < partitions
		p := parts[k]
		if p == nil {
			buf, err := batch.NewBuffer(e.topic, k.p, o)
			if err != nil {
				return err
			}
			p = &part{buf: buf, next: firstOffset}
			parts[k] = p
		}
		if _, err := p.buf.Add(&batch.Record{Topic: e.topic, Partition: k.p, Offset: p.next,
			Timestamp: e.arrival, Key: r.Key, Value: r.Value}); err != nil {
			return err
		}
		p.next++
		s.Events[e.topic]++
		if p.buf.Rows() >= maxRows {
			return flush(p)
		}
		return nil
	})
	if err != nil {
		return s, err
	}
	for _, p := range parts {
		if err := flush(p); err != nil {
			return s, err
		}
	}
	return s, nil
}
