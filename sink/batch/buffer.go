package batch

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/parquet-go/parquet-go"
)

// Options configure a partition buffer.
type Options struct {
	Root     string        // data root, e.g. "data"
	Lateness time.Duration // older than this (vs ingest time) goes to late/
	MaxSkew  time.Duration // event time this far ahead of ingest time is placed by ingest time
	// BeforeRename, if set, runs after a temp file is fsynced and before it
	// is renamed. Tests use it to inject crashes.
	BeforeRename func(tmpPath, finalPath string) error
	// NoSync skips fsync of files and directories. Only for output that can
	// be regenerated deterministically (the simulator's direct mode); the
	// sink always syncs before committing offsets.
	NoSync bool
}

// AddResult reports how an added record was placed.
type AddResult struct {
	Late   bool
	Skewed bool
}

// WrittenFile describes one renamed Parquet file.
type WrittenFile struct {
	Path string
	Rows int
	Late bool
}

// Buffer is the non-generic view of a partitionBuffer.
type Buffer interface {
	// Add decodes and buffers a record. A decode error wraps ErrDecode and
	// leaves the buffer unchanged.
	Add(rec *Record) (AddResult, error)
	// Rows and Bytes are what is currently buffered.
	Rows() int
	Bytes() int
	// FirstAdd and LastAdd are when (wall clock) the oldest and newest
	// buffered rows were added.
	FirstAdd() time.Time
	LastAdd() time.Time
	// Flush writes one file per (late, date, hour) bucket and empties the
	// buffer. On error some files may already be renamed; the caller must
	// not commit and should treat the partition as crashed.
	Flush() ([]WrittenFile, error)
}

// NewBuffer returns a buffer for one topic-partition. The topic's data
// directory ("exposures" or "metrics") selects the row type.
func NewBuffer(topic string, partition int32, o Options) (Buffer, error) {
	switch TopicDir(topic) {
	case "exposures":
		return newPartitionBuffer(topic, partition, o, DecodeExposure), nil
	case "metrics":
		return newPartitionBuffer(topic, partition, o, DecodeMetric), nil
	default:
		return nil, fmt.Errorf("no row schema for topic %q", topic)
	}
}

type bucketKey struct {
	late bool
	hour int64 // unix seconds of the truncated hour
}

type bucket[R any] struct {
	place      Placement
	rows       []R
	start, end int64 // first and last offset in this bucket
}

// partitionBuffer buffers decoded rows of one topic-partition by
// (late, event date, event hour).
type partitionBuffer[R any] struct {
	topic     string
	partition int32
	opts      Options
	decode    Decoder[R]
	buckets   map[bucketKey]*bucket[R]
	rows      int
	bytes     int
	firstAdd  time.Time
	lastAdd   time.Time
}

func newPartitionBuffer[R any](topic string, partition int32, o Options, d Decoder[R]) *partitionBuffer[R] {
	return &partitionBuffer[R]{topic: topic, partition: partition, opts: o, decode: d, buckets: map[bucketKey]*bucket[R]{}}
}

// rowOverhead approximates the in-memory cost of a row beyond its encoded
// size (string headers, struct padding).
const rowOverhead = 96

func (b *partitionBuffer[R]) Add(rec *Record) (AddResult, error) {
	row, et, err := b.decode(rec)
	if err != nil {
		return AddResult{}, err
	}
	p := Place(et, rec.Timestamp, b.opts.Lateness, b.opts.MaxSkew)
	k := bucketKey{late: p.Late, hour: p.Hour.Unix()}
	bk := b.buckets[k]
	if bk == nil {
		bk = &bucket[R]{place: p, start: rec.Offset}
		b.buckets[k] = bk
	}
	bk.rows = append(bk.rows, row)
	bk.end = rec.Offset
	b.lastAdd = time.Now()
	if b.rows == 0 {
		b.firstAdd = b.lastAdd
	}
	b.rows++
	b.bytes += len(rec.Value) + rowOverhead
	return AddResult{Late: p.Late, Skewed: p.Skewed}, nil
}

func (b *partitionBuffer[R]) Rows() int           { return b.rows }
func (b *partitionBuffer[R]) Bytes() int          { return b.bytes }
func (b *partitionBuffer[R]) FirstAdd() time.Time { return b.firstAdd }
func (b *partitionBuffer[R]) LastAdd() time.Time  { return b.lastAdd }

func (b *partitionBuffer[R]) Flush() ([]WrittenFile, error) {
	keys := make([]bucketKey, 0, len(b.buckets))
	for k := range b.buckets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].late != keys[j].late {
			return !keys[i].late
		}
		return keys[i].hour < keys[j].hour
	})
	out := make([]WrittenFile, 0, len(keys))
	for _, k := range keys {
		bk := b.buckets[k]
		path := filepath.Join(Dir(b.opts.Root, b.topic, bk.place), FileName(b.topic, b.partition, bk.start, bk.end))
		if err := WriteFile(path, bk.rows, b.opts.BeforeRename, !b.opts.NoSync); err != nil {
			return out, err
		}
		out = append(out, WrittenFile{Path: path, Rows: len(bk.rows), Late: bk.place.Late})
	}
	b.buckets = map[bucketKey]*bucket[R]{}
	b.rows, b.bytes = 0, 0
	return out, nil
}

// WriteFile writes rows to path atomically: write path+".tmp", fsync,
// rename, fsync the directory. Readers glob *.parquet and never see a
// partial file. Rewriting an existing path replaces it atomically.
func WriteFile[R any](path string, rows []R, beforeRename func(tmp, final string) error, sync bool) (err error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640) //nolint:gosec // path built from trusted config
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()
	w := parquet.NewGenericWriter[R](f, parquet.Compression(&parquet.Zstd))
	if _, err = w.Write(rows); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err = w.Close(); err != nil {
		return fmt.Errorf("close writer %s: %w", tmp, err)
	}
	if sync {
		if err = f.Sync(); err != nil {
			return err
		}
	}
	if err = f.Close(); err != nil {
		return err
	}
	if beforeRename != nil {
		if err := beforeRename(tmp, path); err != nil {
			return err
		}
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if !sync {
		return nil
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir) //nolint:gosec // directory we just wrote into
	if err != nil {
		return err
	}
	serr := d.Sync()
	cerr := d.Close()
	if serr != nil {
		return serr
	}
	return cerr
}

// ReadFile reads every row of a Parquet file written by WriteFile.
func ReadFile[R any](path string) ([]R, error) {
	return parquet.ReadFile[R](path)
}
