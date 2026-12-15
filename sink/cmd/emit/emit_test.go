package main

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yluoc/experimentation_platform/sink/batch"
)

const sample = "E\te1\t1793700000000000\t1793700000100000\tu1\tuser_id\t10\t1\ttreatment\t7\n" +
	"M\te2\t1793700000000000\t1793700000100000\tu1\tuser_id\trevenue\t12.5\n" +
	"M\te3\t1793700000000000\t1794000000000000\tu2\tuser_id\tsessions\t1\n" // arrives ~83h later: late

func TestParseLine(t *testing.T) {
	for _, bad := range []string{
		"", "X\ta\t1\t2", "E\te\t1\t2\tu", "M\te\tx\t2\tu\tt\tm\t1", "M\te\t1\t2\tu\tt\tm\tnotanumber",
		"E\te\t1\t2\tu\tt\tx\t1\tv\t1",
	} {
		if _, err := parseLine(bad); err == nil {
			t.Errorf("parseLine(%q) should fail", bad)
		}
	}
	e, err := parseLine(strings.Split(sample, "\n")[0])
	if err != nil || e.Topic != exposureTopic || e.Key != "u1" || !e.Arrival.Equal(time.UnixMicro(1793700000100000)) {
		t.Fatalf("got %+v %v", e, err)
	}
}

func TestToParquet(t *testing.T) {
	root := t.TempDir()
	s, err := toParquet(bufio.NewReader(strings.NewReader(sample)),
		batch.Options{Root: root, Lateness: 48 * time.Hour, MaxSkew: time.Hour}, 6, 1000, 0)
	if err != nil {
		t.Fatal(err)
	}
	if s.Events[exposureTopic] != 1 || s.Events[metricTopic] != 2 || s.Files != 3 {
		t.Fatalf("summary %+v", s)
	}
	var exp, met, late int
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		switch {
		case strings.Contains(path, "/late/metrics/"):
			late++
		case strings.Contains(path, "/exposures/"):
			rows, err := batch.ReadFile[batch.ExposureRow](path)
			if err != nil {
				return err
			}
			exp += len(rows)
			if rows[0].Variant != "treatment" || rows[0].ExperimentID != 10 || rows[0].ConfigVersion != 7 || rows[0].KafkaOffset != 0 {
				t.Errorf("row %+v", rows[0])
			}
		case strings.Contains(path, "/metrics/"):
			rows, err := batch.ReadFile[batch.MetricRow](path)
			if err != nil {
				return err
			}
			met += len(rows)
			if rows[0].Value != 12.5 || rows[0].MetricName != "revenue" {
				t.Errorf("row %+v", rows[0])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if exp != 1 || met != 1 || late != 1 {
		t.Errorf("exposures=%d metrics=%d late=%d", exp, met, late)
	}
}

func TestToParquetFirstOffset(t *testing.T) {
	root := t.TempDir()
	o := batch.Options{Root: root, Lateness: 48 * time.Hour, MaxSkew: time.Hour}
	// Two passes into one tree: the second starts at a higher offset, so no
	// file name repeats and no file is overwritten.
	for _, first := range []int64{0, 1000} {
		if _, err := toParquet(bufio.NewReader(strings.NewReader(sample)), o, 6, 1000, first); err != nil {
			t.Fatal(err)
		}
	}
	offsets := map[int64]int{}
	files := 0
	err := filepath.WalkDir(filepath.Join(root, "exposures"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		files++
		rows, err := batch.ReadFile[batch.ExposureRow](path)
		for _, r := range rows {
			offsets[r.KafkaOffset]++
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if files != 2 || offsets[0] != 1 || offsets[1000] != 1 {
		t.Fatalf("files=%d offsets=%v", files, offsets)
	}
}
