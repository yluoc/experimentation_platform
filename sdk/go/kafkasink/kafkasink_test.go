package kafkasink

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Integration test against Redpanda; skipped unless ABP_TEST_KAFKA_BROKERS is
// set (`make test-integration` sets it to localhost:19092).
func TestProduceRoundTrip(t *testing.T) {
	brokers := os.Getenv("ABP_TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("ABP_TEST_KAFKA_BROKERS not set")
	}
	seeds := strings.Split(brokers, ",")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	b := make([]byte, 4)
	_, _ = rand.Read(b)
	topic := "test.exposures." + hex.EncodeToString(b)
	adm, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	admin := kadm.NewClient(adm)
	if _, err := admin.CreateTopic(ctx, 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.DeleteTopics(context.Background(), topic) }()

	sink, err := New(seeds, topic)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	in := []*abv1.ExposureEvent{
		{EventId: "e1", Ts: timestamppb.Now(), UnitId: "u1", UnitType: "user_id", ExperimentId: 1, LayerId: 1, Variant: "control", ConfigVersion: 2},
		{EventId: "e2", Ts: timestamppb.Now(), UnitId: "u2", UnitType: "user_id", ExperimentId: 1, LayerId: 1, Variant: "treatment", ConfigVersion: 2},
	}
	if err := sink.Send(ctx, in); err != nil {
		t.Fatal(err)
	}

	cons, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	var got []*abv1.ExposureEvent
	for len(got) < len(in) {
		fs := cons.PollFetches(ctx)
		if err := fs.Err0(); err != nil {
			t.Fatal(err)
		}
		fs.EachRecord(func(r *kgo.Record) {
			ev := &abv1.ExposureEvent{}
			if err := proto.Unmarshal(r.Value, ev); err != nil {
				t.Fatal(err)
			}
			if string(r.Key) != ev.GetUnitId() {
				t.Errorf("record key %q != unit_id %q", r.Key, ev.GetUnitId())
			}
			got = append(got, ev)
		})
	}
	for i := range in {
		if !proto.Equal(in[i], got[i]) {
			t.Fatalf("event %d: sent %v, got %v", i, in[i], got[i])
		}
	}
}
