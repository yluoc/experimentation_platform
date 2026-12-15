// Package sinktest holds the Redpanda fixture shared by the sink's
// integration tests: unique topics, a known set of produced records, and a
// check that the data tree holds each of them exactly once.
package sinktest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
	"github.com/yluoc/experimentation_platform/sink/datacheck"
)

// Brokers returns ABP_TEST_KAFKA_BROKERS or skips the test.
func Brokers(t *testing.T) []string {
	t.Helper()
	b := os.Getenv("ABP_TEST_KAFKA_BROKERS")
	if b == "" {
		t.Skip("ABP_TEST_KAFKA_BROKERS not set (run `make up` and `make test-integration`)")
	}
	return strings.Split(b, ",")
}

// Fixture is a set of fresh topics, a consumer group name, an output root,
// and the records produced so far.
type Fixture struct {
	Brokers              []string
	Exp, Met, DLQ, Group string
	Root                 string
	// expected[topic][partition] = set of offsets that must appear exactly once.
	Expected map[string]map[int32]map[int64]bool
	Late     map[string]int
	Bad      int
}

// NewFixture creates uniquely named topics (deleted on cleanup).
func NewFixture(t *testing.T, partitions int32) *Fixture {
	t.Helper()
	brokers := Brokers(t)
	id := fmt.Sprintf("t%d", rand.Uint32()) //nolint:gosec // unique name, not security
	f := &Fixture{
		Brokers: brokers,
		Exp:     "exposures." + id, Met: "metrics." + id, DLQ: "deadletter." + id, Group: "sink-" + id,
		Root:     t.TempDir(),
		Expected: map[string]map[int32]map[int64]bool{},
		Late:     map[string]int{},
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, tp := range []struct {
		name string
		n    int32
	}{{f.Exp, partitions}, {f.Met, partitions}, {f.DLQ, 1}} {
		if _, err := adm.CreateTopic(ctx, tp.n, 1, nil, tp.name); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = adm.DeleteTopics(ctx, f.Exp, f.Met, f.DLQ)
		_, _ = adm.DeleteGroup(ctx, f.Group)
	})
	return f
}

var base = time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)

// Produce writes n exposures and n metrics spread over six event-time hours.
// Every lateEvery-th event arrives 72h after its event time (late), and
// every badEvery-th metric record is garbage (dead-lettered).
func (f *Fixture) Produce(t *testing.T, n, lateEvery, badEvery int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(f.Brokers...), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var recs []*kgo.Record
	lateRec := map[*kgo.Record]bool{}
	badRec := map[*kgo.Record]bool{}
	for i := range n {
		ts := base.Add(time.Duration(i) * 6 * time.Hour / time.Duration(n))
		ingest := ts.Add(time.Second)
		late := lateEvery > 0 && i%lateEvery == 0
		if late {
			ingest = ts.Add(72 * time.Hour)
		}
		unit := fmt.Sprintf("u%d", i%997)
		e, _ := proto.Marshal(&abv1.ExposureEvent{EventId: fmt.Sprintf("e%d", i), Ts: timestamppb.New(ts),
			UnitId: unit, UnitType: "user_id", ExperimentId: 10, LayerId: 1, Variant: "control", ConfigVersion: 1})
		m, _ := proto.Marshal(&abv1.MetricEvent{EventId: fmt.Sprintf("m%d", i), Ts: timestamppb.New(ts),
			UnitId: unit, UnitType: "user_id", MetricName: "sessions", Value: 1})
		if badEvery > 0 && i%badEvery == 1 {
			m = []byte{0xff, 0x01, 0x02}
		}
		re := &kgo.Record{Topic: f.Exp, Key: []byte(unit), Value: e, Timestamp: ingest}
		rm := &kgo.Record{Topic: f.Met, Key: []byte(unit), Value: m, Timestamp: ingest}
		recs = append(recs, re, rm)
		if late {
			lateRec[re], lateRec[rm] = true, true
		}
		if badEvery > 0 && i%badEvery == 1 {
			badRec[rm] = true
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if badRec[r] {
			f.Bad++
			continue
		}
		if lateRec[r] {
			f.Late[r.Topic]++
		}
		if f.Expected[r.Topic] == nil {
			f.Expected[r.Topic] = map[int32]map[int64]bool{}
		}
		if f.Expected[r.Topic][r.Partition] == nil {
			f.Expected[r.Topic][r.Partition] = map[int64]bool{}
		}
		f.Expected[r.Topic][r.Partition][r.Offset] = true
	}
}

// Verify checks that every expected offset appears exactly once and nothing
// else is on disk.
func (f *Fixture) Verify(t *testing.T) *datacheck.Report {
	t.Helper()
	rep, err := datacheck.Scan(f.Root, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.TmpFiles) > 0 {
		t.Errorf("leftover temp files: %v", rep.TmpFiles)
	}
	for _, topic := range []string{f.Exp, f.Met} {
		tr := rep.Topics[topic]
		if tr == nil {
			t.Fatalf("no files for %s", topic)
		}
		if tr.DuplicateOffsets != 0 || tr.DuplicateEventIDs != 0 || tr.MisplacedRows != 0 {
			t.Errorf("%s: dup offsets %d, dup ids %d, misplaced %d", topic, tr.DuplicateOffsets, tr.DuplicateEventIDs, tr.MisplacedRows)
		}
		if tr.LateRows != int64(f.Late[topic]) {
			t.Errorf("%s: late rows %d, want %d", topic, tr.LateRows, f.Late[topic])
		}
		want := f.Expected[topic]
		var total int
		for p, offs := range want {
			got := tr.Partitions[p]
			total += len(got)
			if len(got) != len(offs) {
				t.Errorf("%s/%d: %d rows, want %d", topic, p, len(got), len(offs))
				continue
			}
			for _, o := range got {
				if !offs[o] {
					t.Errorf("%s/%d: unexpected offset %d", topic, p, o)
					break
				}
			}
		}
		if int64(total) != tr.OnTimeRows+tr.LateRows {
			t.Errorf("%s: rows in unexpected partitions", topic)
		}
	}
	return rep
}

// DLQCount reads the dead-letter topic until it has f.Bad records (or 10s).
func (f *Fixture) DLQCount(t *testing.T) int {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(f.Brokers...), kgo.ConsumeTopics(f.DLQ),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	n := 0
	deadline := time.Now().Add(10 * time.Second)
	for n < f.Bad && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		fs := cl.PollFetches(ctx)
		cancel()
		fs.EachRecord(func(r *kgo.Record) {
			hdr := map[string]string{}
			for _, h := range r.Headers {
				hdr[h.Key] = string(h.Value)
			}
			if hdr["source_topic"] != f.Met || hdr["error"] == "" || hdr["source_offset"] == "" {
				t.Errorf("dead-letter headers %v", hdr)
			}
			n++
		})
	}
	return n
}
