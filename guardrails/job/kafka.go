package job

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Kafka reads exposures.v1 and metrics.v1 from explicit offsets (no consumer
// group): the offsets live in the checkpoint with the state they produced,
// so Kafka's own committed offsets are never used (D53).
type Kafka struct {
	Brokers []string
	Topics  []string
	// FromEnd: partitions missing from the checkpoint start at the end
	// (only new traffic) instead of the beginning.
	FromEnd bool
	cl      *kgo.Client
}

// Start begins consuming at the given next offsets ("topic/partition" -> offset).
func (k *Kafka) Start(ctx context.Context, offsets map[string]int64) error {
	adm, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		return err
	}
	td, err := kadm.NewClient(adm).ListTopics(ctx, k.Topics...)
	adm.Close()
	if err != nil {
		return err
	}
	parts := map[string]map[int32]kgo.Offset{}
	for _, t := range k.Topics {
		d, ok := td[t]
		if !ok || d.Err != nil {
			return fmt.Errorf("topic %s: not found (run make topics): %v", t, d.Err)
		}
		parts[t] = map[int32]kgo.Offset{}
		for p := range d.Partitions {
			if o, ok := offsets[TP(t, p)]; ok {
				parts[t][p] = kgo.NewOffset().At(o)
			} else if k.FromEnd {
				parts[t][p] = kgo.NewOffset().AtEnd()
			} else {
				parts[t][p] = kgo.NewOffset().AtStart()
			}
		}
	}
	k.cl, err = kgo.NewClient(kgo.SeedBrokers(k.Brokers...), kgo.ConsumePartitions(parts),
		kgo.FetchMaxWait(100_000_000)) // 100 ms: the fast path wants small batches quickly
	return err
}

// Poll returns the next batch of records (possibly empty).
func (k *Kafka) Poll(ctx context.Context) ([]Record, error) {
	fs := k.cl.PollFetches(ctx)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errs := fs.Errors(); len(errs) > 0 {
		return nil, fmt.Errorf("fetch %s/%d: %w", errs[0].Topic, errs[0].Partition, errs[0].Err)
	}
	var out []Record
	fs.EachRecord(func(r *kgo.Record) {
		out = append(out, Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Value: r.Value})
	})
	return out, nil
}

// Close closes the client.
func (k *Kafka) Close() {
	if k.cl != nil {
		k.cl.Close()
	}
}

// TP is the checkpoint key of a topic-partition.
func TP(topic string, p int32) string { return topic + "/" + strconv.Itoa(int(p)) }

// ParseTP splits a checkpoint key.
func ParseTP(s string) (string, int32, error) {
	i := strings.LastIndexByte(s, '/')
	if i < 0 {
		return "", 0, fmt.Errorf("bad topic-partition %q", s)
	}
	p, err := strconv.ParseInt(s[i+1:], 10, 32)
	return s[:i], int32(p), err
}
