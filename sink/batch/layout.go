package batch

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Placement says where an event goes (docs/DESIGN.md §8, §10).
type Placement struct {
	// Hour is the UTC hour (truncated) of the partition directory.
	Hour time.Time
	// Late events are older than the lateness window relative to their
	// ingest time and go under late/.
	Late bool
	// Skewed events claim a time more than maxSkew after their ingest time
	// (producer clock ahead); they are placed by ingest time instead.
	Skewed bool
}

// Place decides an event's partition from its event time and ingest time
// (the Kafka record timestamp). It depends only on the record itself, never
// on consumer state, so replaying the same offsets always yields the same
// placement. That is what makes rewritten files identical (DECISIONS.md D20).
func Place(eventTime, ingestTime time.Time, lateness, maxSkew time.Duration) Placement {
	if eventTime.Sub(ingestTime) > maxSkew {
		return Placement{Hour: ingestTime.UTC().Truncate(time.Hour), Skewed: true}
	}
	return Placement{
		Hour: eventTime.UTC().Truncate(time.Hour),
		Late: ingestTime.Sub(eventTime) > lateness,
	}
}

// TopicDir maps a topic to its data directory: "exposures.v1" -> "exposures".
func TopicDir(topic string) string {
	if i := strings.IndexByte(topic, '.'); i > 0 {
		return topic[:i]
	}
	return topic
}

// Dir returns the directory for a placement under root.
func Dir(root, topic string, p Placement) string {
	parts := []string{root}
	if p.Late {
		parts = append(parts, "late")
	}
	parts = append(parts, TopicDir(topic),
		"date="+p.Hour.Format("2006-01-02"),
		fmt.Sprintf("hour=%02d", p.Hour.Hour()))
	return filepath.Join(parts...)
}

// FileName is topic-partition-startOffset-endOffset.parquet (both inclusive).
func FileName(topic string, partition int32, start, end int64) string {
	return fmt.Sprintf("%s-%d-%d-%d.parquet", topic, partition, start, end)
}

// FileRef is a data file found on disk.
type FileRef struct {
	Path       string
	Topic      string
	Partition  int32
	Start, End int64
}

// ParseFileName parses a name produced by FileName. Topic names may contain
// '-', so the three numeric fields are taken from the right.
func ParseFileName(name string) (topic string, partition int32, start, end int64, ok bool) {
	base, found := strings.CutSuffix(name, ".parquet")
	if !found {
		return "", 0, 0, 0, false
	}
	f := strings.Split(base, "-")
	if len(f) < 4 {
		return "", 0, 0, 0, false
	}
	n := len(f)
	p, err1 := strconv.ParseInt(f[n-3], 10, 32)
	s, err2 := strconv.ParseInt(f[n-2], 10, 64)
	e, err3 := strconv.ParseInt(f[n-1], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return "", 0, 0, 0, false
	}
	return strings.Join(f[:n-3], "-"), int32(p), s, e, true
}

// ScanPartition lists the data files and leftover temp files of one
// topic-partition under root (on-time and late trees). It walks the whole
// tree, which is fine for a local deployment; a production sink would keep a
// manifest instead (see docs/PROGRESS.md).
func ScanPartition(root, topic string, partition int32) (files []FileRef, tmps []string, err error) {
	prefix := fmt.Sprintf("%s-%d-", topic, partition)
	for _, dir := range []string{filepath.Join(root, TopicDir(topic)), filepath.Join(root, "late", TopicDir(topic))} {
		werr := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				if os.IsNotExist(err) {
					return filepath.SkipDir
				}
				return err
			}
			name := d.Name()
			if d.IsDir() || !strings.HasPrefix(name, prefix) {
				return nil
			}
			if strings.HasSuffix(name, ".tmp") {
				tmps = append(tmps, path)
				return nil
			}
			t, p, s, e, ok := ParseFileName(name)
			if ok && t == topic && p == partition {
				files = append(files, FileRef{Path: path, Topic: t, Partition: p, Start: s, End: e})
			}
			return nil
		})
		if werr != nil {
			return nil, nil, werr
		}
	}
	return files, tmps, nil
}
