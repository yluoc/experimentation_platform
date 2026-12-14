// Package datacheck scans a sink data tree and reports what is in it: rows
// per topic and kind, every (topic, partition, offset) seen, duplicate rows,
// duplicate event IDs, leftover temp files and overlapping files. Tests and
// `make validate-kafka` use it to prove the sink wrote each record exactly once.
package datacheck

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/yluoc/experimentation_platform/sink/batch"
)

// TopicReport summarizes one topic.
type TopicReport struct {
	OnTimeRows int64 `json:"on_time_rows"`
	LateRows   int64 `json:"late_rows"`
	Files      int   `json:"files"`
	// DuplicateOffsets counts rows whose (partition, offset) appears more
	// than once: the sink must never produce any.
	DuplicateOffsets int64 `json:"duplicate_offsets"`
	// DuplicateEventIDs counts rows whose event_id was already seen with a
	// different offset (producer-side duplicates; removed in analysis).
	DuplicateEventIDs int64 `json:"duplicate_event_ids"`
	// MisplacedRows counts on-time rows whose ts is outside the file's
	// date/hour directory (clock-skewed rows are placed by ingest_ts).
	MisplacedRows int64 `json:"misplaced_rows"`
	// Partitions maps partition -> sorted offsets present.
	Partitions map[int32][]int64 `json:"-"`
}

// Report summarizes a data tree.
type Report struct {
	Topics   map[string]*TopicReport `json:"topics"`
	TmpFiles []string                `json:"tmp_files"`
}

type rowInfo struct {
	eventID   string
	ts        int64
	partition int32
	offset    int64
}

// Scan reads every *.parquet file under root (on-time and late trees).
// maxSkew must match the sink's -max-skew: rows whose ts is more than that
// ahead of ingest_ts are expected in their ingest hour.
func Scan(root string, maxSkew time.Duration) (*Report, error) {
	r := &Report{Topics: map[string]*TopicReport{}}
	type seenKey struct {
		p   int32
		off int64
	}
	seenOff := map[string]map[seenKey]bool{}
	seenID := map[string]map[string]seenKey{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) && path == root {
				return filepath.SkipDir
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasSuffix(name, ".tmp") {
			r.TmpFiles = append(r.TmpFiles, path)
			return nil
		}
		topic, _, _, _, ok := batch.ParseFileName(name)
		if !ok {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		late := strings.HasPrefix(rel, "late"+string(filepath.Separator))
		rows, err := readRows(topic, path, maxSkew.Microseconds())
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		tr := r.Topics[topic]
		if tr == nil {
			tr = &TopicReport{Partitions: map[int32][]int64{}}
			r.Topics[topic] = tr
			seenOff[topic] = map[seenKey]bool{}
			seenID[topic] = map[string]seenKey{}
		}
		tr.Files++
		hourDir := filepath.Base(filepath.Dir(path)) + "/" + filepath.Base(filepath.Dir(filepath.Dir(path)))
		for _, row := range rows {
			if late {
				tr.LateRows++
			} else {
				tr.OnTimeRows++
			}
			k := seenKey{row.partition, row.offset}
			if seenOff[topic][k] {
				tr.DuplicateOffsets++
			}
			seenOff[topic][k] = true
			if prev, dup := seenID[topic][row.eventID]; dup && prev != k {
				tr.DuplicateEventIDs++
			} else if !dup {
				seenID[topic][row.eventID] = k
			}
			tr.Partitions[row.partition] = append(tr.Partitions[row.partition], row.offset)
			if !late && expectedHourDir(row.ts) != hourDir {
				tr.MisplacedRows++
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, tr := range r.Topics {
		for p := range tr.Partitions {
			sort.Slice(tr.Partitions[p], func(i, j int) bool { return tr.Partitions[p][i] < tr.Partitions[p][j] })
		}
	}
	return r, nil
}

func expectedHourDir(tsMicros int64) string {
	t := time.UnixMicro(tsMicros).UTC()
	return fmt.Sprintf("hour=%02d/date=%s", t.Hour(), t.Format("2006-01-02"))
}

func readRows(topic, path string, skew int64) ([]rowInfo, error) {
	switch batch.TopicDir(topic) {
	case "exposures":
		rows, err := batch.ReadFile[batch.ExposureRow](path)
		if err != nil {
			return nil, err
		}
		out := make([]rowInfo, len(rows))
		for i, x := range rows {
			out[i] = rowInfo{x.EventID, effectiveTS(x.TS, x.IngestTS, skew), x.KafkaPartition, x.KafkaOffset}
		}
		return out, nil
	case "metrics":
		rows, err := batch.ReadFile[batch.MetricRow](path)
		if err != nil {
			return nil, err
		}
		out := make([]rowInfo, len(rows))
		for i, x := range rows {
			out[i] = rowInfo{x.EventID, effectiveTS(x.TS, x.IngestTS, skew), x.KafkaPartition, x.KafkaOffset}
		}
		return out, nil
	}
	return nil, fmt.Errorf("unknown topic %q", topic)
}

// effectiveTS is the time a row is partitioned by: ingest time for
// clock-skewed rows, else event time (batch.Place).
func effectiveTS(ts, ingest, skew int64) int64 {
	if ts-ingest > skew {
		return ingest
	}
	return ts
}
