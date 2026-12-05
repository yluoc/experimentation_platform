package consumer

import (
	"sync"
	"time"
)

// Tracker aggregates FlushInfo for throughput reporting. Use Tracker.OnFlush
// as Config.OnFlush.
type Tracker struct {
	mu        sync.Mutex
	first     time.Time
	lastRow   time.Time
	flushes   []FlushInfo
	rows      int64
	lateRows  int64
	files     int
	lateFiles int
}

// OnFlush records one flush.
func (t *Tracker) OnFlush(fi FlushInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(fi.Files) == 0 {
		return
	}
	if t.first.IsZero() || fi.FirstAdd.Before(t.first) {
		t.first = fi.FirstAdd
	}
	if fi.LastAdd.After(t.lastRow) {
		t.lastRow = fi.LastAdd
	}
	t.flushes = append(t.flushes, fi)
	for _, f := range fi.Files {
		t.rows += int64(f.Rows)
		t.files++
		if f.Late {
			t.lateRows += int64(f.Rows)
			t.lateFiles++
		}
	}
}

// Summary is what a Tracker saw.
type Summary struct {
	Rows     int64 `json:"rows"`
	LateRows int64 `json:"late_rows"`
	Files    int   `json:"files"`
	Flushes  int   `json:"flushes"`
	// ActiveSeconds runs from the first row buffered to the last row
	// buffered plus the flush work done after it. It excludes the group
	// join before the first fetch and any idle wait before the final flush.
	ActiveSeconds float64 `json:"active_seconds"`
	RowsPerSecond float64 `json:"rows_per_second"`
}

// Summary computes the totals so far.
func (t *Tracker) Summary() Summary {
	t.mu.Lock()
	defer t.mu.Unlock()
	end := t.lastRow
	for _, fi := range t.flushes {
		if !fi.Visible.Add(-fi.Duration).Before(t.lastRow) {
			end = end.Add(fi.Duration)
		}
	}
	s := Summary{Rows: t.rows, LateRows: t.lateRows, Files: t.files, Flushes: len(t.flushes)}
	if !t.first.IsZero() {
		s.ActiveSeconds = end.Sub(t.first).Seconds()
		if s.ActiveSeconds > 0 {
			s.RowsPerSecond = float64(t.rows) / s.ActiveSeconds
		}
	}
	return s
}
