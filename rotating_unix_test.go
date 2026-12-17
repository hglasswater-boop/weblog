//go:build unix

package weblog

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// TestDestinationThatCannotRollIsNeverAskedItsPosition covers the branch
// `if self.maxBytes > 0:` guards in shouldRollover: with no limit set, CPython
// never calls stream.seek on the destination, so a FIFO - which cannot answer a
// seek - still receives every line. Asking anyway would report an ESPIPE through
// handleError and drop the record. Production writes ordinary files, so nothing
// else here would notice the difference; this is the case the source's order
// exists for.
func TestDestinationThatCannotRollIsNeverAskedItsPosition(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "pipe.log")
	if err := unix.Mkfifo(path, 0o644); err != nil {
		t.Fatalf("making a fifo: %v", err)
	}

	received := make(chan []byte, 1)
	readErr := make(chan error, 1)
	go func() {
		file, err := os.OpenFile(path, os.O_RDONLY, 0)
		if err != nil {
			readErr <- err
			return
		}
		defer func() { _ = file.Close() }()
		content, err := io.ReadAll(file)
		if err != nil {
			readErr <- err
			return
		}
		readErr <- nil
		received <- content
	}()

	handler, err := OpenRotating(path, 0, 0)
	if err != nil {
		t.Fatalf("opening a fifo for appending: %v", err)
	}
	var notes []string
	handler.SetNoteSink(func(text string) { notes = append(notes, text) })

	line := infoLine(1765000000.0, "into a pipe with no limit")
	if err := handler.Emit(context.Background(), line); err != nil {
		t.Fatalf("Emit returned %v, want the record written", err)
	}
	if err := handler.Close(); err != nil {
		t.Fatalf("closing the fifo: %v", err)
	}
	if readErrValue := <-readErr; readErrValue != nil {
		t.Fatalf("reading the far end: %v", readErrValue)
	}
	got := <-received
	want := strings.ReplaceAll(line+"\n", "\n", TextStreamTerminator())
	if string(got) != want {
		t.Errorf("far end received %q, want %q", got, want)
	}
	if len(notes) != 0 {
		t.Errorf("notes %#v, want none: nothing was sought and nothing failed", notes)
	}
}
