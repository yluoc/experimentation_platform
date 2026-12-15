// Command pipebench measures the sink against a running Redpanda
// (`make bench-pipeline` writes its output to docs/results/phase2-pipeline.txt).
//
// Throughput: N events are produced to fresh topics first, then a fresh sink
// consumes them; events/s = rows written / (last file visible - first row
// buffered). The window excludes the consumer group join.
//
// Latency: a sink runs while events are produced at a steady rate with
// record timestamp = produce time; latency of a row = time its file became
// visible (renamed) - its ingest_ts. It is dominated by -max-age by design.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
	"github.com/yluoc/experimentation_platform/sink/batch"
	"github.com/yluoc/experimentation_platform/sink/consumer"
)

func main() {
	var (
		brokers    = flag.String("brokers", "localhost:19092", "Kafka brokers")
		events     = flag.Int("events", 2_000_000, "events per throughput run")
		runs       = flag.Int("runs", 3, "throughput runs")
		partitions = flag.Int("partitions", 6, "partitions per topic")
		rate       = flag.Int("latency-rate", 20_000, "events/s during the latency run")
		dur        = flag.Duration("latency-duration", 30*time.Second, "latency run length")
		maxAge     = flag.Duration("max-age", time.Second, "sink -max-age during the latency run")
		seed       = flag.Uint64("seed", 1, "seed for synthetic events")
	)
	flag.Parse()
	b := &bench{brokers: strings.Split(*brokers, ","), partitions: int32(*partitions), rng: rand.New(rand.NewPCG(*seed, 2))} //nolint:gosec // small
	ctx := context.Background()
	fmt.Printf("# sink: 6-partition topics, -max-rows 200000 -max-bytes 32MiB, zstd Parquet, fsync file+dir, commit after rename\n")
	for i := range *runs {
		if err := b.throughput(ctx, i+1, *events); err != nil {
			fail(err)
		}
	}
	if err := b.latency(ctx, *rate, *dur, *maxAge); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "pipebench:", err)
	os.Exit(1)
}

type bench struct {
	brokers    []string
	partitions int32
	rng        *rand.Rand
}

type topics struct{ exp, met, dlq, group string }

func (b *bench) topics(ctx context.Context) (topics, func(), error) {
	id := fmt.Sprintf("bench%d", time.Now().UnixNano())
	t := topics{"exposures." + id, "metrics." + id, "deadletter." + id, "pipebench-" + id}
	cl, err := kgo.NewClient(kgo.SeedBrokers(b.brokers...))
	if err != nil {
		return t, nil, err
	}
	adm := kadm.NewClient(cl)
	for _, x := range []struct {
		name string
		n    int32
	}{{t.exp, b.partitions}, {t.met, b.partitions}, {t.dlq, 1}} {
		if _, err := adm.CreateTopic(ctx, x.n, 1, nil, x.name); err != nil {
			cl.Close()
			return t, nil, err
		}
	}
	cleanup := func() {
		_, _ = adm.DeleteTopics(context.Background(), t.exp, t.met, t.dlq)
		_, _ = adm.DeleteGroup(context.Background(), t.group)
		cl.Close()
	}
	return t, cleanup, nil
}

// record makes one synthetic event: 1 in 20 is an exposure.
func (b *bench) record(t topics, i int, eventTime, ingest time.Time) *kgo.Record {
	unit := fmt.Sprintf("u%07d", b.rng.IntN(200_000))
	id := fmt.Sprintf("%016x%016x", b.rng.Uint64(), b.rng.Uint64())
	if i%20 == 0 {
		v, _ := proto.Marshal(&abv1.ExposureEvent{EventId: id, Ts: timestamppb.New(eventTime), UnitId: unit,
			UnitType: "user_id", ExperimentId: 100, LayerId: 1, Variant: "treatment", ConfigVersion: 1})
		return &kgo.Record{Topic: t.exp, Key: []byte(unit), Value: v, Timestamp: ingest}
	}
	names := [...]string{"sessions", "impressions", "clicks", "latency_ms"}
	v, _ := proto.Marshal(&abv1.MetricEvent{EventId: id, Ts: timestamppb.New(eventTime), UnitId: unit,
		UnitType: "user_id", MetricName: names[i%4], Value: float64(b.rng.IntN(500))})
	return &kgo.Record{Topic: t.met, Key: []byte(unit), Value: v, Timestamp: ingest}
}

func producer(brokers []string) (*kgo.Client, error) {
	return kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()), kgo.ProducerLinger(5*time.Millisecond),
		kgo.MaxBufferedRecords(500_000))
}

func (b *bench) throughput(ctx context.Context, run, n int) error {
	t, cleanup, err := b.topics(ctx)
	if err != nil {
		return err
	}
	defer cleanup()
	pc, err := producer(b.brokers)
	if err != nil {
		return err
	}
	// Event times spread over one hour, ingest 1s later: steady-state
	// streaming, where each partition flush covers one or two hour buckets.
	base := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	start := time.Now()
	var perr error
	var mu sync.Mutex
	for i := range n {
		et := base.Add(time.Duration(b.rng.Int64N(int64(time.Hour))))
		pc.Produce(ctx, b.record(t, i, et, et.Add(time.Second)), func(_ *kgo.Record, err error) {
			if err != nil {
				mu.Lock()
				perr = err
				mu.Unlock()
			}
		})
	}
	if err := pc.Flush(ctx); err != nil {
		return err
	}
	pc.Close()
	if perr != nil {
		return perr
	}
	prodSecs := time.Since(start).Seconds()

	root, err := os.MkdirTemp("", "pipebench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(root) }()
	var tr consumer.Tracker
	err = consumer.Run(ctx, consumer.Config{
		Brokers: b.brokers, Group: t.group, Topics: []string{t.exp, t.met}, DLQTopic: t.dlq, Root: root,
		IdleExit: 3 * time.Second, OnFlush: tr.OnFlush, Logger: quietLogger(),
		KgoOpts: []kgo.Opt{kgo.FetchMaxBytes(64 << 20)},
	})
	if err != nil {
		return err
	}
	sum := tr.Summary()
	if sum.Rows != int64(n) {
		return fmt.Errorf("run %d: wrote %d rows, produced %d", run, sum.Rows, n)
	}
	rows, files, flushes, secs := sum.Rows, sum.Files, sum.Flushes, sum.ActiveSeconds
	fmt.Printf("throughput run %d: produced %d events in %.2fs (%.0f events/s producer); sink wrote %d rows in %d files (%d flushes) in %.2fs = %.0f events/s\n",
		run, n, prodSecs, float64(n)/prodSecs, rows, files, flushes, secs, float64(rows)/secs)
	return nil
}

func (b *bench) latency(ctx context.Context, rate int, dur, maxAge time.Duration) error {
	t, cleanup, err := b.topics(ctx)
	if err != nil {
		return err
	}
	defer cleanup()
	root, err := os.MkdirTemp("", "pipebench-lat-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(root) }()

	type visible struct {
		path string
		at   time.Time
	}
	var (
		mu  sync.Mutex
		vis []visible
	)
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(cctx, consumer.Config{
			Brokers: b.brokers, Group: t.group, Topics: []string{t.exp, t.met}, DLQTopic: t.dlq, Root: root,
			MaxAge: maxAge, Logger: quietLogger(),
			OnFlush: func(fi consumer.FlushInfo) {
				mu.Lock()
				defer mu.Unlock()
				for _, f := range fi.Files {
					vis = append(vis, visible{f.Path, fi.Visible})
				}
			},
		})
	}()
	time.Sleep(6 * time.Second) // group join (Redpanda's initial rebalance delay is 3s)

	pc, err := producer(b.brokers)
	if err != nil {
		cancel()
		return err
	}
	const tick = 10 * time.Millisecond
	perTick := rate / int(time.Second/tick)
	ticker := time.NewTicker(tick)
	end := time.Now().Add(dur)
	i := 0
	for now := range ticker.C {
		if now.After(end) {
			break
		}
		for range perTick {
			ts := time.Now()
			pc.Produce(ctx, b.record(t, i, ts, ts), nil)
			i++
		}
	}
	ticker.Stop()
	if err := pc.Flush(ctx); err != nil {
		cancel()
		return err
	}
	pc.Close()
	time.Sleep(maxAge + 3*time.Second)
	cancel()
	if err := <-done; err != nil {
		return err
	}

	var lat []float64
	for _, v := range vis {
		switch batch.TopicDir(strings.Split(filepath.Base(v.path), "-")[0]) {
		case "exposures":
			rows, err := batch.ReadFile[batch.ExposureRow](v.path)
			if err != nil {
				return err
			}
			for _, r := range rows {
				lat = append(lat, float64(v.at.UnixMicro()-r.IngestTS)/1000)
			}
		default:
			rows, err := batch.ReadFile[batch.MetricRow](v.path)
			if err != nil {
				return err
			}
			for _, r := range rows {
				lat = append(lat, float64(v.at.UnixMicro()-r.IngestTS)/1000)
			}
		}
	}
	if len(lat) != i {
		return fmt.Errorf("latency run: %d rows visible, %d produced", len(lat), i)
	}
	slices.Sort(lat)
	q := func(p float64) float64 { return lat[int(p*float64(len(lat)-1))] }
	fmt.Printf("latency: %d events at %d/s for %s, sink -max-age %s: produce->visible p50 %.0f ms, p90 %.0f ms, p99 %.0f ms, max %.0f ms (%d files)\n",
		i, rate, dur, maxAge, q(0.5), q(0.9), q(0.99), lat[len(lat)-1], len(vis))
	return nil
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
}
