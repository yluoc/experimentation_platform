// Package consumer is the Kafka -> Parquet sink loop (docs/DESIGN.md §8).
//
// Delivery: at-least-once with idempotent files (DECISIONS.md D20).
//   - Each topic-partition is buffered by (late, event date, event hour).
//   - When the partition hits a row, byte or age limit, every bucket of that
//     partition is written to <topic>-<partition>-<start>-<end>.parquet
//     (temp file, fsync, rename), and only then is offset end+1 committed.
//   - After a restart, the first record of a partition reveals the committed
//     offset C. Files of that partition with start >= C were renamed but never
//     committed. The sink replays up to the largest end offset among them and
//     flushes exactly there, which rewrites the same files with the same
//     names and contents (placement depends only on the record). No
//     duplicate files, no lost rows.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yluoc/experimentation_platform/sink/batch"
)

// Config configures the sink.
type Config struct {
	Brokers  []string
	Group    string   // consumer group, default "abp-sink"
	Topics   []string // default exposures.v1, metrics.v1
	Root     string   // data root, default "data"
	DLQTopic string   // dead-letter topic, default "deadletter.v1"

	MaxRows  int           // per partition buffer, default 200,000
	MaxBytes int           // per partition buffer (approx.), default 32 MiB
	MaxAge   time.Duration // oldest buffered row, default 30s
	Lateness time.Duration // default 48h
	MaxSkew  time.Duration // default 1h

	// IdleExit, if > 0, makes Run return (after a final flush and commit)
	// once no record has arrived for this long after the first one. Used by
	// batch runs (make validate-kafka, make datasets-kafka) and tests.
	IdleExit time.Duration
	// PollTimeout bounds one poll so age-based flushes run on idle
	// partitions. Default 250ms.
	PollTimeout time.Duration

	Registerer prometheus.Registerer // nil: metrics not registered
	Logger     *slog.Logger

	// Failpoint, if set, is called at "before-rename", "after-rename" (all
	// files of a flush renamed, offsets not yet committed) and
	// "after-commit". A non-nil error aborts Run immediately without
	// committing, like a crash. Tests only.
	Failpoint func(stage string) error

	// OnFlush, if set, is called after a flush's files are renamed (visible
	// to readers) and before its offsets are committed. Benchmarks use it.
	OnFlush func(FlushInfo)

	// Extra kgo options (tests use them to tune fetch sizes).
	KgoOpts []kgo.Opt
}

// FlushInfo describes one partition flush.
type FlushInfo struct {
	Topic     string
	Partition int32
	Files     []batch.WrittenFile
	FirstAdd  time.Time // when the oldest row of this flush was buffered
	LastAdd   time.Time // when the newest row of this flush was buffered
	Visible   time.Time // when the last file was renamed
	Duration  time.Duration
}

func (c *Config) defaults() {
	if c.Group == "" {
		c.Group = "abp-sink"
	}
	if len(c.Topics) == 0 {
		c.Topics = []string{"exposures.v1", "metrics.v1"}
	}
	if c.Root == "" {
		c.Root = "data"
	}
	if c.DLQTopic == "" {
		c.DLQTopic = "deadletter.v1"
	}
	if c.MaxRows <= 0 {
		c.MaxRows = 200_000
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = 32 << 20
	}
	if c.MaxAge <= 0 {
		c.MaxAge = 30 * time.Second
	}
	if c.Lateness <= 0 {
		c.Lateness = 48 * time.Hour
	}
	if c.MaxSkew <= 0 {
		c.MaxSkew = time.Hour
	}
	if c.PollTimeout <= 0 {
		c.PollTimeout = 250 * time.Millisecond
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

type tp struct {
	topic     string
	partition int32
}

type partState struct {
	buf  batch.Buffer
	last *kgo.Record // last record consumed (buffered or dead-lettered)
	// recovered is false until the first record after assignment has been
	// seen and the partition's uncommitted tail files examined.
	recovered bool
	// forcedCut >= 0 means: flush exactly after offset forcedCut to
	// regenerate uncommitted files from a previous run. No other flush may
	// happen for this partition until then.
	forcedCut int64
	tail      map[string]bool // paths of uncommitted files awaiting rewrite
	// dirty means records were consumed since the last commit.
	dirty bool
}

// Sink is one running consumer.
type Sink struct {
	cfg Config
	m   *metrics
	cl  *kgo.Client

	mu    sync.Mutex
	parts map[tp]*partState
	// fatal is set by a rebalance callback that failed to flush or commit;
	// the poll loop returns it.
	fatal error
	// crashed disables rebalance callbacks after a failpoint, so leaving
	// the group does not flush or commit anything.
	crashed bool
}

// errCrash marks a failpoint abort.
var errCrash = errors.New("failpoint crash")

// Run consumes until ctx is canceled (then flushes and commits everything
// it can) or a fatal error occurs.
func Run(ctx context.Context, cfg Config) error {
	cfg.defaults()
	s := &Sink{cfg: cfg, m: newMetrics(cfg.Registerer), parts: map[tp]*partState{}}
	s.m.initTopics(cfg.Topics)
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(200 * time.Millisecond),
		kgo.OnPartitionsRevoked(s.onRevoked),
		kgo.OnPartitionsLost(s.onLost),
		kgo.RequiredAcks(kgo.AllISRAcks()), // dead-letter produces
	}, cfg.KgoOpts...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	s.cl = cl
	err = s.loop(ctx)
	if errors.Is(err, errCrash) {
		// Simulated crash: leave the group without committing anything.
		cl.CloseAllowingRebalance()
		return err
	}
	cl.Close()
	return err
}

func (s *Sink) loop(ctx context.Context) error {
	var sawAny bool
	lastRecord := time.Now()
	for {
		if ctx.Err() != nil {
			return s.shutdown()
		}
		pctx, cancel := context.WithTimeout(ctx, s.cfg.PollTimeout)
		fetches := s.cl.PollFetches(pctx)
		cancel()
		if fetches.IsClientClosed() {
			return errors.New("client closed")
		}
		var fetchErr error
		fetches.EachError(func(topic string, p int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return
			}
			s.cfg.Logger.Warn("fetch error", "topic", topic, "partition", p, "err", err)
			fetchErr = err
		})
		s.mu.Lock()
		if s.fatal != nil {
			err := s.fatal
			s.mu.Unlock()
			return err
		}
		err := s.processFetches(fetches)
		if err == nil {
			err = s.flushAged()
		}
		s.mu.Unlock()
		s.cl.AllowRebalance()
		if err != nil {
			return err
		}
		if !fetches.Empty() {
			sawAny = true
			lastRecord = time.Now()
		}
		if fetchErr != nil && !fetches.Empty() {
			continue
		}
		if s.cfg.IdleExit > 0 && sawAny && time.Since(lastRecord) > s.cfg.IdleExit {
			s.cfg.Logger.Info("idle, exiting", "idle", s.cfg.IdleExit)
			return s.shutdown()
		}
	}
}

// processFetches must be called with s.mu held.
func (s *Sink) processFetches(fetches kgo.Fetches) error {
	var err error
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if err != nil || len(p.Records) == 0 {
			return
		}
		for _, r := range p.Records {
			if err = s.process(r); err != nil {
				return
			}
		}
		last := p.Records[len(p.Records)-1]
		s.m.lag.WithLabelValues(p.Topic, strconv.Itoa(int(p.Partition))).Set(float64(p.HighWatermark - last.Offset - 1))
	})
	return err
}

func (s *Sink) state(r *kgo.Record) (*partState, error) {
	k := tp{r.Topic, r.Partition}
	st := s.parts[k]
	if st != nil {
		return st, nil
	}
	buf, err := batch.NewBuffer(r.Topic, r.Partition, batch.Options{
		Root: s.cfg.Root, Lateness: s.cfg.Lateness, MaxSkew: s.cfg.MaxSkew,
		BeforeRename: func(string, string) error { return s.failpoint("before-rename") },
	})
	if err != nil {
		return nil, err
	}
	st = &partState{buf: buf, forcedCut: -1}
	s.parts[k] = st
	return st, nil
}

func (s *Sink) failpoint(stage string) error {
	if s.cfg.Failpoint == nil {
		return nil
	}
	if err := s.cfg.Failpoint(stage); err != nil {
		// Called with s.mu held: from here on no callback may flush.
		s.crashed = true
		return fmt.Errorf("%w at %s: %v", errCrash, stage, err)
	}
	return nil
}

// recover inspects files left by a previous owner of the partition. first is
// the first offset consumed now, i.e. the committed offset.
func (s *Sink) recover(r *kgo.Record, st *partState) error {
	files, tmps, err := batch.ScanPartition(s.cfg.Root, r.Topic, r.Partition)
	if err != nil {
		return err
	}
	for _, t := range tmps {
		if err := os.Remove(t); err != nil && !os.IsNotExist(err) {
			return err
		}
		s.m.tmpRemoved.Inc()
	}
	st.forcedCut = -1
	for _, f := range files {
		if f.Start < r.Offset {
			continue // committed
		}
		if st.tail == nil {
			st.tail = map[string]bool{}
		}
		st.tail[f.Path] = true
		st.forcedCut = max(st.forcedCut, f.End)
	}
	if st.forcedCut >= 0 {
		s.cfg.Logger.Info("replaying uncommitted files", "topic", r.Topic, "partition", r.Partition,
			"committed", r.Offset, "cut", st.forcedCut, "files", len(st.tail))
	}
	st.recovered = true
	return nil
}

func (s *Sink) process(r *kgo.Record) error {
	st, err := s.state(r)
	if err != nil {
		return err
	}
	if !st.recovered {
		if err := s.recover(r, st); err != nil {
			return err
		}
	}
	// A cut offset that no longer exists (e.g. a gap) is passed without
	// being seen: cut before this record.
	if st.forcedCut >= 0 && r.Offset > st.forcedCut {
		if err := s.flush(r.Topic, st); err != nil {
			return err
		}
	}
	res, err := st.buf.Add(&batch.Record{
		Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
		Timestamp: r.Timestamp, Key: r.Key, Value: r.Value,
	})
	switch {
	case errors.Is(err, batch.ErrDecode):
		s.m.decodeErrors.WithLabelValues(r.Topic).Inc()
		if err := s.deadLetter(r, err); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		if res.Late {
			s.m.late.WithLabelValues(r.Topic).Inc()
		}
		if res.Skewed {
			s.m.skewed.WithLabelValues(r.Topic).Inc()
		}
	}
	st.last = r
	st.dirty = true
	switch {
	case st.forcedCut >= 0:
		if r.Offset == st.forcedCut {
			return s.flush(r.Topic, st)
		}
	case st.buf.Rows() >= s.cfg.MaxRows || st.buf.Bytes() >= s.cfg.MaxBytes:
		return s.flush(r.Topic, st)
	}
	return nil
}

// deadLetter produces the raw record to the DLQ synchronously, so it is
// durable before the offset can be committed.
func (s *Sink) deadLetter(r *kgo.Record, cause error) error {
	dl := &kgo.Record{
		Topic: s.cfg.DLQTopic, Key: r.Key, Value: r.Value,
		Headers: []kgo.RecordHeader{
			{Key: "source_topic", Value: []byte(r.Topic)},
			{Key: "source_partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
			{Key: "source_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
			{Key: "error", Value: []byte(cause.Error())},
		},
	}
	if err := s.cl.ProduceSync(context.Background(), dl).FirstErr(); err != nil {
		return fmt.Errorf("dead-letter %s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	s.m.deadLettered.WithLabelValues(r.Topic).Inc()
	return nil
}

// flush writes the partition's buckets, then commits. Must hold s.mu.
func (s *Sink) flush(topic string, st *partState) error {
	if !st.dirty {
		return nil
	}
	start := time.Now()
	firstAdd, lastAdd := st.buf.FirstAdd(), st.buf.LastAdd()
	files, err := st.buf.Flush()
	if err != nil {
		return fmt.Errorf("flush %s/%d: %w", topic, st.last.Partition, err)
	}
	for _, f := range files {
		kind := "on_time"
		if f.Late {
			kind = "late"
		}
		s.m.rows.WithLabelValues(topic, kind).Add(float64(f.Rows))
		s.m.files.WithLabelValues(topic, kind).Inc()
		delete(st.tail, f.Path)
	}
	if st.forcedCut >= 0 {
		// Every uncommitted file should have been regenerated with the same
		// name. Anything left over would duplicate rows: remove it.
		for p := range st.tail {
			s.cfg.Logger.Warn("removing uncommitted file that replay did not regenerate", "path", p)
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		st.tail = nil
		st.forcedCut = -1
		s.m.replays.Inc()
	}
	if s.cfg.OnFlush != nil {
		s.cfg.OnFlush(FlushInfo{Topic: topic, Partition: st.last.Partition, Files: files,
			FirstAdd: firstAdd, LastAdd: lastAdd, Visible: time.Now(), Duration: time.Since(start)})
	}
	if err := s.failpoint("after-rename"); err != nil {
		return err
	}
	if err := s.cl.CommitRecords(context.Background(), st.last); err != nil {
		return fmt.Errorf("commit %s/%d@%d: %w", topic, st.last.Partition, st.last.Offset+1, err)
	}
	st.dirty = false
	s.m.flushSeconds.Observe(time.Since(start).Seconds())
	return s.failpoint("after-commit")
}

// flushAged flushes partitions whose oldest row exceeds MaxAge. Must hold
// s.mu. (Offsets of dead-lettered records are committed with the next flush.)
func (s *Sink) flushAged() error {
	for k, st := range s.parts {
		if st.forcedCut >= 0 || st.buf.Rows() == 0 {
			continue
		}
		if time.Since(st.buf.FirstAdd()) >= s.cfg.MaxAge {
			if err := s.flush(k.topic, st); err != nil {
				return err
			}
		}
	}
	return nil
}

// flushAll flushes every partition that can be cut safely. Must hold s.mu.
// A partition still replaying toward a forced cut is left uncommitted: the
// next owner redoes the replay.
func (s *Sink) flushAll(only map[string][]int32) error {
	var firstErr error
	for k, st := range s.parts {
		if only != nil && !contains(only[k.topic], k.partition) {
			continue
		}
		if st.forcedCut >= 0 || !st.dirty {
			continue
		}
		if err := s.flush(k.topic, st); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func contains(ps []int32, p int32) bool {
	for _, x := range ps {
		if x == p {
			return true
		}
	}
	return false
}

func (s *Sink) shutdown() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushAll(nil)
}

func (s *Sink) onRevoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.crashed {
		return
	}
	if err := s.flushAll(revoked); err != nil && s.fatal == nil {
		s.fatal = err
	}
	s.drop(revoked)
}

func (s *Sink) onLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drop(lost)
}

func (s *Sink) drop(ps map[string][]int32) {
	for topic, parts := range ps {
		for _, p := range parts {
			delete(s.parts, tp{topic, p})
			s.m.lag.DeleteLabelValues(topic, strconv.Itoa(int(p)))
		}
	}
}
