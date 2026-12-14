package batch

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

var t0 = time.Date(2026, 11, 3, 10, 30, 0, 0, time.UTC)

func TestPlace(t *testing.T) {
	const late, skew = 48 * time.Hour, time.Hour
	cases := []struct {
		name          string
		event, ingest time.Time
		want          Placement
	}{
		{"on time", t0, t0.Add(time.Second), Placement{Hour: t0.Truncate(time.Hour)}},
		{"exactly at window", t0, t0.Add(late), Placement{Hour: t0.Truncate(time.Hour)}},
		{"just past window", t0, t0.Add(late + time.Microsecond), Placement{Hour: t0.Truncate(time.Hour), Late: true}},
		{"ahead within skew", t0.Add(time.Hour), t0, Placement{Hour: t0.Add(time.Hour).Truncate(time.Hour)}},
		{"ahead beyond skew", t0.Add(2 * time.Hour), t0, Placement{Hour: t0.Truncate(time.Hour), Skewed: true}},
		{"non-UTC input", t0.In(time.FixedZone("x", 5*3600)), t0, Placement{Hour: t0.Truncate(time.Hour)}},
	}
	for _, c := range cases {
		got := Place(c.event, c.ingest, late, skew)
		if !got.Hour.Equal(c.want.Hour) || got.Late != c.want.Late || got.Skewed != c.want.Skewed {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestFileNameRoundTrip(t *testing.T) {
	for _, topic := range []string{"exposures.v1", "my-topic-with-dashes"} {
		name := FileName(topic, 5, 100, 2000)
		tp, p, s, e, ok := ParseFileName(name)
		if !ok || tp != topic || p != 5 || s != 100 || e != 2000 {
			t.Errorf("ParseFileName(%q) = %q %d %d %d %v", name, tp, p, s, e, ok)
		}
	}
	for _, bad := range []string{"x.parquet", "a-b-c.parquet", "t-1-2-3.parquet.tmp", "t-x-2-3.parquet"} {
		if _, _, _, _, ok := ParseFileName(bad); ok {
			t.Errorf("ParseFileName(%q) should fail", bad)
		}
	}
	if d := Dir("data", "metrics.v1", Placement{Hour: t0.Truncate(time.Hour), Late: true}); d != filepath.Join("data", "late", "metrics", "date=2026-11-03", "hour=10") {
		t.Errorf("Dir = %s", d)
	}
}

func exposureRecord(t *testing.T, off int64, event, ingest time.Time) *Record {
	t.Helper()
	b, err := proto.Marshal(&abv1.ExposureEvent{
		EventId: "e" + time.Duration(off).String(), Ts: timestamppb.New(event), UnitId: "u1", UnitType: "user_id",
		ExperimentId: 10, LayerId: 1, Variant: "treatment", ConfigVersion: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &Record{Topic: "exposures.v1", Partition: 2, Offset: off, Timestamp: ingest, Key: []byte("u1"), Value: b}
}

func TestBufferBucketsAndFiles(t *testing.T) {
	root := t.TempDir()
	buf, err := NewBuffer("exposures.v1", 2, Options{Root: root, Lateness: 48 * time.Hour, MaxSkew: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	ingest := t0.Add(3 * 24 * time.Hour)
	recs := []*Record{
		exposureRecord(t, 10, t0.Add(48*time.Hour), ingest),             // hour 10 on day+2, on time
		exposureRecord(t, 11, t0.Add(49*time.Hour), ingest),             // hour 11, on time
		exposureRecord(t, 12, t0, ingest),                               // 72h old: late
		exposureRecord(t, 13, t0.Add(48*time.Hour+time.Minute), ingest), // hour 10 again
	}
	var late int
	for _, r := range recs {
		res, err := buf.Add(r)
		if err != nil {
			t.Fatal(err)
		}
		if res.Late {
			late++
		}
	}
	if late != 1 || buf.Rows() != 4 {
		t.Fatalf("late=%d rows=%d", late, buf.Rows())
	}
	files, err := buf.Flush()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		filepath.Join(root, "exposures", "date=2026-11-05", "hour=10", "exposures.v1-2-10-13.parquet"),
		filepath.Join(root, "exposures", "date=2026-11-05", "hour=11", "exposures.v1-2-11-11.parquet"),
		filepath.Join(root, "late", "exposures", "date=2026-11-03", "hour=10", "exposures.v1-2-12-12.parquet"),
	}
	if len(files) != len(want) {
		t.Fatalf("files = %+v", files)
	}
	for i, f := range files {
		if f.Path != want[i] {
			t.Errorf("file %d = %s, want %s", i, f.Path, want[i])
		}
	}
	rows, err := ReadFile[ExposureRow](want[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].KafkaOffset != 10 || rows[1].KafkaOffset != 13 ||
		rows[0].TS != t0.Add(48*time.Hour).UnixMicro() || rows[0].IngestTS != ingest.UnixMicro() || rows[0].Variant != "treatment" {
		t.Errorf("rows = %+v", rows)
	}
	if buf.Rows() != 0 || buf.Bytes() != 0 {
		t.Error("flush must empty the buffer")
	}
	found, tmps, err := ScanPartition(root, "exposures.v1", 2)
	if err != nil || len(found) != 3 || len(tmps) != 0 {
		t.Errorf("ScanPartition = %v %v %v", found, tmps, err)
	}
	if other, _, _ := ScanPartition(root, "exposures.v1", 3); len(other) != 0 {
		t.Errorf("partition 3 should have no files, got %v", other)
	}
}

// Replaying the same records must produce byte-identical files with the
// same names: that is what makes a crash between rename and commit harmless.
func TestRewriteIsIdentical(t *testing.T) {
	write := func(root string) []byte {
		buf, _ := NewBuffer("exposures.v1", 0, Options{Root: root, Lateness: 48 * time.Hour, MaxSkew: time.Hour})
		for i := range 100 {
			if _, err := buf.Add(exposureRecord(t, int64(i), t0.Add(time.Duration(i)*time.Minute), t0.Add(3*time.Hour))); err != nil {
				t.Fatal(err)
			}
		}
		files, err := buf.Flush()
		if err != nil {
			t.Fatal(err)
		}
		var all []byte
		for _, f := range files {
			all = append(all, []byte(filepath.Base(f.Path))...)
			b, err := os.ReadFile(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			all = append(all, b...)
		}
		return all
	}
	if a, b := write(t.TempDir()), write(t.TempDir()); !bytes.Equal(a, b) {
		t.Fatal("same input produced different files")
	}
}

func TestDecodeErrors(t *testing.T) {
	buf, _ := NewBuffer("metrics.v1", 0, Options{Root: t.TempDir(), Lateness: time.Hour, MaxSkew: time.Hour})
	noTS, _ := proto.Marshal(&abv1.MetricEvent{EventId: "e", UnitId: "u", MetricName: "m"})
	noName, _ := proto.Marshal(&abv1.MetricEvent{EventId: "e", UnitId: "u", Ts: timestamppb.New(t0)})
	for name, v := range map[string][]byte{"garbage": {0xff, 0xff, 0xff}, "no ts": noTS, "no metric name": noName} {
		if _, err := buf.Add(&Record{Topic: "metrics.v1", Value: v, Timestamp: t0}); !errors.Is(err, ErrDecode) {
			t.Errorf("%s: err = %v, want ErrDecode", name, err)
		}
	}
	if buf.Rows() != 0 {
		t.Error("bad records must not be buffered")
	}
	if _, err := NewBuffer("other.v1", 0, Options{}); err == nil {
		t.Error("unknown topic should fail")
	}
}

func TestCrashBeforeRenameLeavesOnlyTmp(t *testing.T) {
	root := t.TempDir()
	boom := errors.New("crash")
	buf, _ := NewBuffer("exposures.v1", 1, Options{Root: root, Lateness: 48 * time.Hour, MaxSkew: time.Hour,
		BeforeRename: func(string, string) error { return boom }})
	if _, err := buf.Add(exposureRecord(t, 0, t0, t0)); err != nil {
		t.Fatal(err)
	}
	if _, err := buf.Flush(); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	files, tmps, err := ScanPartition(root, "exposures.v1", 1)
	if err != nil || len(files) != 0 || len(tmps) != 1 {
		t.Fatalf("files=%v tmps=%v err=%v", files, tmps, err)
	}
}
