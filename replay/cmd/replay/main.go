// Command replay plays an adapted dataset (`python -m datasets adapt`) into
// Kafka or straight into Parquet (docs/DESIGN.md §17):
//
//	replay -in data/datasets/hillstrom/events.tsv -mode kafka -speedup 2016
//	replay -in data/datasets/hillstrom/events.tsv -mode parquet -out data/runs/hillstrom/data
//
// Kafka mode keys records by unit_id, keeps event-time order, paces by
// -rate (events/s) and/or -speedup (event time / wall time), and resumes from
// <in>.ckpt after a crash. It prints a JSON summary.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yluoc/experimentation_platform/replay"
	"github.com/yluoc/experimentation_platform/sink/batch"
	"github.com/yluoc/experimentation_platform/sink/eventline"
)

func main() {
	var (
		in         = flag.String("in", "", "events.tsv from `python -m datasets adapt` (required)")
		mode       = flag.String("mode", "kafka", "kafka | parquet")
		brokers    = flag.String("brokers", "localhost:19092", "Kafka brokers")
		rate       = flag.Float64("rate", 0, "max events per second (0: unlimited)")
		speedup    = flag.Float64("speedup", 0, "replay event time this many times faster than real time (0: off)")
		ckpt       = flag.String("checkpoint", "", "checkpoint file (default <in>.ckpt)")
		ckptEvery  = flag.Int("checkpoint-every", 50_000, "lines between checkpoints")
		restart    = flag.Bool("restart", false, "ignore an existing checkpoint")
		out        = flag.String("out", "data", "data root (parquet mode)")
		partitions = flag.Int("partitions", 6, "partitions per topic (parquet mode)")
		maxRows    = flag.Int("max-rows", 200_000, "rows per partition per flush (parquet mode)")
		lateness   = flag.Duration("lateness", 48*time.Hour, "lateness window (parquet mode; must match the sink)")
		maxSkew    = flag.Duration("max-skew", time.Hour, "max clock skew (parquet mode; must match the sink)")
	)
	flag.Parse()
	if *in == "" {
		fmt.Fprintln(os.Stderr, "replay: -in is required")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var (
		s   replay.Summary
		err error
	)
	switch *mode {
	case "kafka":
		var cl *kgo.Client
		cl, err = kgo.NewClient(
			kgo.SeedBrokers(strings.Split(*brokers, ",")...),
			kgo.RequiredAcks(kgo.AllISRAcks()),
			kgo.ProducerBatchCompression(kgo.Lz4Compression()),
			kgo.ProducerLinger(20*time.Millisecond),
			kgo.ProducerBatchMaxBytes(1<<20),
			kgo.MaxBufferedRecords(500_000),
		)
		if err == nil {
			s, err = replay.Kafka(ctx, cl, replay.Options{Input: *in, CheckpointPath: *ckpt,
				CheckpointEvery: *ckptEvery, Pace: replay.Pace{Rate: *rate, Speedup: *speedup}, Restart: *restart})
			cl.Close()
		}
	case "parquet":
		w := eventline.NewParquetWriter(batch.Options{Root: *out, Lateness: *lateness, MaxSkew: *maxSkew, NoSync: true},
			*partitions, *maxRows, 0)
		s, err = replay.Parquet(*in, w)
	default:
		err = fmt.Errorf("unknown -mode %q", *mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
	b, _ := json.Marshal(s)
	fmt.Println(string(b))
}
