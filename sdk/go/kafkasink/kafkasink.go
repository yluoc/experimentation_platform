// Package kafkasink is the production exposure.Sink: it produces
// ExposureEvents to Kafka (Redpanda) with franz-go, keyed by unit_id.
package kafkasink

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	abv1 "abplatform/proto/gen/go/abplatform/v1"
)

// DefaultTopic is the exposure topic from docs/DESIGN.md §7.
const DefaultTopic = "exposures.v1"

// Sink produces exposure batches synchronously (the exposure.Logger already
// batches and runs off the request path).
type Sink struct {
	client *kgo.Client
	topic  string
}

// New connects to brokers. Extra kgo options (TLS, SASL, ...) may be passed.
func New(brokers []string, topic string, opts ...kgo.Opt) (*Sink, error) {
	if topic == "" {
		topic = DefaultTopic
	}
	opts = append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
	}, opts...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &Sink{client: cl, topic: topic}, nil
}

// Send produces every event and returns the first error.
func (s *Sink) Send(ctx context.Context, events []*abv1.ExposureEvent) error {
	recs := make([]*kgo.Record, 0, len(events))
	for _, ev := range events {
		b, err := proto.Marshal(ev)
		if err != nil {
			return fmt.Errorf("marshal exposure: %w", err)
		}
		recs = append(recs, &kgo.Record{Key: []byte(ev.GetUnitId()), Value: b})
	}
	return s.client.ProduceSync(ctx, recs...).FirstErr()
}

// Close flushes and closes the client.
func (s *Sink) Close() { s.client.Close() }
