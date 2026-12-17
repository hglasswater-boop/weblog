package weblog

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestBaseStaysAbsoluteAfterTheWorkingDirectoryMoves is the consequence of
// FileHandler storing an absolute baseFilename: a log chosen by a relative name
// keeps pointing at the same file when the process changes directory, because
// the rename chain works from that stored path rather than re-resolving it.
func TestBaseStaysAbsoluteAfterTheWorkingDirectoryMoves(t *testing.T) {
	first := t.TempDir()
	second := t.TempDir()
	t.Chdir(first)
	handler, err := OpenRotating("app.log", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	var notes []string
	handler.SetNoteSink(func(text string) { notes = append(notes, text) })
	handler.SetSleep(func(context.Context, time.Duration) error { return nil })

	// The whole point: every step after this one happens with a different cwd.
	// The line is rendered once and reused: Go may move this test's goroutine
	// between OS threads (the deviation stated in threadid_*.go), so asking twice
	// would compare two different thread tags rather than the file against what it
	// was given.
	line := infoLine(1765000000.0, "written elsewhere")
	t.Chdir(second)
	if err := handler.Emit(context.Background(), line); err != nil {
		t.Fatal(err)
	}
	if len(notes) != 0 {
		t.Fatalf("notes %#v, want none: the destination was never missing", notes)
	}

	data, err := os.ReadFile(filepath.Join(first, "app.log"))
	if err != nil {
		t.Fatalf("the line did not stay in the directory chosen at construction: %v", err)
	}
	want := strings.ReplaceAll(line+"\n", "\n", TextStreamTerminator())
	if string(data) != want {
		t.Errorf("base holds %q, want %q", data, want)
	}
	if _, statErr := os.Stat(filepath.Join(first, "app.log.1")); statErr != nil {
		t.Errorf("rotation did not move the earlier file aside either: %v", statErr)
	}
	for _, name := range []string{"app.log", "app.log.1"} {
		if _, statErr := os.Stat(filepath.Join(second, name)); statErr == nil {
			t.Errorf("%s appeared in the directory opened later: the base is re-resolved", name)
		}
	}
}

// TestDeletedBaseRotatesWithoutTheRetryLoop mirrors bpo-18940's guard inside
// BaseRotatingHandler.rotate, read from both reference stdlibs: a source that is
// gone is skipped rather than renamed, so the retry loop and its warning stay
// unused and the next line simply starts a new base.
func TestDeletedBaseRotatesWithoutTheRetryLoop(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	handler, err := OpenRotating(base, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	var notes []string
	handler.SetNoteSink(func(text string) { notes = append(notes, text) })
	var slept []time.Duration
	handler.SetSleep(func(_ context.Context, delay time.Duration) error {
		slept = append(slept, delay)
		return nil
	})

	// The base goes away behind the open stream - a log rotation run by hand,
	// or a cleanup job. Writes still reach the unlinked inode until it closes.
	// Measured with evidence/probes/probe_delete_open_base.py: on Linux that removal
	// succeeds and the next emit lands in a fresh base with no app.log.1 and no
	// warning, which is what this asserts; Windows refuses the removal outright
	// (PermissionError [WinError 32]) in the app host's 3.11.9 and here alike,
	// so the case cannot be produced on either interpreter there. Production is
	// the Linux container, so the guard it exercises is the live one.
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot delete an open log file; the guard is checked on Linux")
	}
	if err := os.Remove(base); err != nil {
		t.Fatalf("removing an open log file: %v", err)
	}
	line := infoLine(1765000000.0, "after the base was deleted")
	if err := handler.Emit(context.Background(), line); err != nil {
		t.Fatal(err)
	}

	if len(slept) != 0 {
		t.Errorf("paused %v before a rotation that had nothing to move", slept)
	}
	if len(notes) != 0 {
		t.Errorf("notes %#v, want none: skipping a missing source is not a failure", notes)
	}
	data, err := os.ReadFile(base)
	if err != nil {
		t.Fatalf("the base was not recreated for the next line: %v", err)
	}
	want := strings.ReplaceAll(line+"\n", "\n", TextStreamTerminator())
	if string(data) != want {
		t.Errorf("new base holds %q, want %q", data, want)
	}
	if _, statErr := os.Stat(base + ".1"); statErr == nil {
		t.Error("app.log.1 exists although there was no source to rename")
	}
}

// TestNonRegularBaseIsNeverRolled is bpo-45401, present in every interpreter
// measured here (evidence/probes/probe_rollover_refusals.py): a base that exists and
// is not a regular file never rotates, whatever its size would suggest. The
// check comes before the stream is opened in CPython, so this asks a closed
// handler - the one case where the order can be seen at all.
func TestNonRegularBaseIsNeverRolled(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	handler, err := OpenRotating(base, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(base); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(base, 0o755); err != nil {
		t.Fatal(err)
	}

	roll, rollErr := handler.ShouldRollover(infoLine(1765000000.0, "a line long enough to ask"))
	if rollErr != nil {
		t.Fatalf("asking about a directory base must not fail: %v", rollErr)
	}
	if roll {
		t.Error("a directory standing as the base was rolled, so its contents would move aside")
	}
	info, statErr := os.Stat(base)
	if statErr != nil || !info.IsDir() {
		t.Errorf("the directory stopped being one: %v", statErr)
	}
	if _, statErr := os.Stat(base + ".1"); statErr == nil {
		t.Error("app.log.1 appeared although nothing may be rotated")
	}
}
