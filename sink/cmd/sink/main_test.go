package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yluoc/experimentation_platform/sink/internal/sinktest"
)

// TestSIGKILLMidStream builds the real binary, SIGKILLs it while it is
// writing files (no graceful shutdown, no group leave), restarts it, and
// checks that the data tree holds every produced record exactly once.
func TestSIGKILLMidStream(t *testing.T) {
	f := sinktest.NewFixture(t, 3)
	f.Produce(t, 30000, 50, 0)

	bin := filepath.Join(t.TempDir(), "sink")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	args := []string{
		"-brokers", strings.Join(f.Brokers, ","), "-group", f.Group, "-topics", f.Exp + "," + f.Met,
		"-dlq", f.DLQ, "-out", f.Root, "-max-rows", "500", "-max-age", "1h", "-metrics", "",
		"-session-timeout", "6s",
	}

	// Run 1: kill as soon as a few files exist, i.e. mid-stream.
	var log1 bytes.Buffer
	cmd := exec.Command(bin, args...) //nolint:gosec // test binary
	cmd.Stderr = &log1
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(60 * time.Second)
	for countParquet(t, f.Root) < 20 {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatalf("no files after 60s; log:\n%s", log1.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	killedAt := countParquet(t, f.Root)

	// Run 2: resume and exit when idle.
	cmd2 := exec.Command(bin, append(args, "-idle-exit", "2s")...) //nolint:gosec // test binary
	var log2 bytes.Buffer
	cmd2.Stderr = &log2
	done := make(chan error, 1)
	if err := cmd2.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { done <- cmd2.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("second run: %v\n%s", err, log2.String())
		}
	case <-time.After(120 * time.Second):
		_ = cmd2.Process.Kill()
		t.Fatalf("second run did not finish; log:\n%s", log2.String())
	}
	f.Verify(t)
	t.Logf("killed with %d files on disk; %d after restart", killedAt, countParquet(t, f.Root))
	for _, l := range strings.Split(log2.String(), "\n") {
		if strings.Contains(l, "replaying") || strings.Contains(l, "removing") {
			t.Log(l)
		}
	}
}

func countParquet(t *testing.T, root string) int {
	t.Helper()
	n := 0
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".parquet") {
			n++
		}
		return nil
	})
	return n
}
