package weblog

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// maxRotationAttempts and firstRetryDelay are WindowsRotatingFileHandler's
// max_retries / retry_delay; the delay doubles between attempts.
const (
	maxRotationAttempts = 5
	firstRetryDelay     = 100 * time.Millisecond
)

// fileTerminator is what a text-mode stream with newline=None writes for "\n":
// os.linesep on Windows, LF elsewhere. Python opens the log files that way, so
// the ported bytes must match.
var fileTerminator = func() string {
	if os.PathSeparator == '\\' {
		return "\r\n"
	}
	return "\n"
}()

// Rotating is a log-file writer with web.py's WindowsRotatingFileHandler
// behaviour: append mode, byte-count rollover, the ".1"/".2" rename chain and
// the retry loop that keeps logging when a destination is locked.
//
// base is always absolute: FileHandler.__init__ stores
// `os.path.abspath(filename)` - its own comment says this is so "derived classes
// which use this may come a cropper when the current directory changes", read
// from the app host's 3.11 stdlib and the gate host's 3.12 one alike. The
// constructor therefore resolves the name it is given, once.
//
// Rollover decisions follow CPython 3.11's shouldRollover, which is the runtime
// production runs on: it seeks to the end of the stream (so an existing base
// starts at its size, and growth from another writer is noticed), then compares
// that *byte* position with `len(msg)` counted over *characters*. Later stdlib
// releases refuse to roll an empty file; that refusal is not ported - the
// fixture cases named empty-base-* pin the opposite, measured behaviour.
type Rotating struct {
	base        string
	maxBytes    int64
	backupCount int
	terminator  string
	stream      *os.File
	sleep       func(context.Context, time.Duration) error
	note        func(string)
}

// OpenRotating opens base for appending as RotatingFileHandler does when delay
// is False. maxBytes of 0 disables rollover, and a backupCount of 0 rolls the
// decision without renaming anything - both are pinned by the fixtures.
func OpenRotating(base string, maxBytes int64, backupCount int) (*Rotating, error) {
	if backupCount < 0 {
		return nil, errors.New("backup count must not be negative")
	}
	// os.path.abspath before the file is opened, exactly where FileHandler.__init__
	// does it: a relative name chosen here keeps pointing at the same file however
	// far the working directory moves afterwards, because every later step -
	// rotation, the rename chain, the reopen - reads this field.
	absolute, err := filepath.Abs(base)
	if err != nil {
		return nil, err
	}
	r := &Rotating{
		base:        absolute,
		maxBytes:    maxBytes,
		backupCount: backupCount,
		terminator:  fileTerminator,
		sleep:       sleepContext,
	}
	if err := r.open(); err != nil {
		return nil, err
	}
	return r, nil
}

// SetNoteSink receives the two notes this handler can print: the rotation
// failure warning and the "Logging error" report a failed write raises. Without
// one, both are dropped silently.
func (r *Rotating) SetNoteSink(note func(string)) { r.note = note }

// SetSleep replaces the retry pause, which tests shorten to nothing.
func (r *Rotating) SetSleep(sleep func(context.Context, time.Duration) error) {
	r.sleep = sleep
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r *Rotating) open() error {
	file, err := os.OpenFile(r.base, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o666)
	if err != nil {
		return err
	}
	r.stream = file
	return nil
}

// position is `stream.seek(0, 2); stream.tell()` - the byte count of the file
// as the running process sees it.
func (r *Rotating) position() (int64, error) {
	if r.stream == nil {
		if err := r.open(); err != nil {
			return 0, err
		}
	}
	return r.stream.Seek(0, io.SeekEnd)
}

// shouldRolloverLine is shouldRollover whole, in the source's own order: refuse a
// base that is not a regular file (bpo-45401, present in the app host's 3.11.9
// and the gate host's 3.12.3 alike, measured with
// evidence/probes/probe_rollover_refusals.py), then ask nothing further of a
// destination that cannot roll - `if self.maxBytes > 0:` guards the seek as well
// as the comparison, so an unbounded or pipe-like destination is never asked for
// a position it cannot answer - only then read the position and compare.
//
// The candidate length is len(line + "\n") in characters, with the appended
// newline counted as the single character the source writes into that expression;
// the terminator that reaches the file may be two bytes, and the position is a
// byte count, which is the mixture the fixtures pin. A failed read of the base
// entry counts as "does not exist", exactly like os.path.exists failing does.
func (r *Rotating) shouldRolloverLine(message string) (bool, error) {
	info, statErr := os.Stat(r.base)
	if statErr == nil && !info.Mode().IsRegular() {
		return false, nil
	}
	if r.maxBytes <= 0 {
		return false, nil
	}
	position, err := r.position()
	if err != nil {
		return false, err
	}
	candidate := int64(utf8.RuneCountInString(message) + 1)
	return position+candidate >= r.maxBytes, nil
}

// ShouldRollover answers the question emit asks before writing. An error means
// the stream position could not be read; Python lets that reach its caller too.
func (r *Rotating) ShouldRollover(message string) (bool, error) {
	return r.shouldRolloverLine(message)
}

// Emit writes one line the way BaseRotatingHandler.emit does: one guarded body,
// so a failing step - reading the position, rotating, reopening after rotation,
// writing - is reported through handleError and the record is dropped rather than
// retried or raised at the caller. A broken log destination must not fail the
// task that logged. The only error returned is a cancellation, which the caller
// stops on (Go's stop signal has no Python counterpart).
func (r *Rotating) Emit(ctx context.Context, message string) error {
	roll, err := r.shouldRolloverLine(message)
	if err != nil {
		r.reportError(err, message)
		return nil
	}
	if roll {
		if rollErr := r.doRollover(ctx); rollErr != nil {
			if ctx.Err() != nil {
				return rollErr
			}
			// doRollover already printed its own warning when the chain ran out;
			// reaching here means even the reopen failed, which in Python jumps
			// to emit's except clause and loses this record.
			r.reportError(rollErr, message)
			return nil
		}
	}
	if r.stream == nil {
		if err := r.open(); err != nil {
			r.reportError(err, message)
			return nil
		}
	}
	if _, err := r.stream.Write([]byte(translateNewlines(message) + r.terminator)); err != nil {
		r.reportError(err, message)
	}
	return nil
}

// translateNewlines is what a text-mode stream with newline=None does on write:
// every "\n" becomes os.linesep, whatever precedes it. That includes newlines
// inside a message, which the terminator alone would leave as LF, and a CRLF the
// message already carries, which gains a second CR - both pinned by the
// `multiline-record-translates-newlines` and `carriage-return-in-message`
// fixtures. The candidate length shouldRollover compares stays in characters.
func translateNewlines(text string) string {
	if fileTerminator == "\n" {
		return text
	}
	return strings.ReplaceAll(text, "\n", fileTerminator)
}

// TextStreamTerminator is os.linesep, the two characters a text-mode stream ends
// a line with on Windows and the one it uses elsewhere. A destination that is not
// a log file - web.py's StreamHandler(original_stdout), chiefly - needs it to
// match Python's bytes, so this is exported for cmd/gbweb.
func TextStreamTerminator() string { return fileTerminator }

// WriteThroughTextStream writes one log line the way web.py's
// StreamHandler(original_stdout) does: the line through the same newline
// translation a text-mode stream applies, then its terminator. Measured on the
// production 3.11.9 - a logger writing "first\nsecond" to a redirected stdout put
// b'first\r\nsecond\r\n' on the wire, CRLF at every newline rather than only at
// the end - so the whole string goes through translateNewlines here too.
func WriteThroughTextStream(writer io.Writer, line string) error {
	_, err := io.WriteString(writer, translateNewlines(line)+fileTerminator)
	return err
}

func (r *Rotating) reportError(err error, message string) {
	if r.note == nil {
		return
	}
	// Deviation: Python dumps the emit traceback here; the port prints the same
	// marker line with the error text and the record that could not be written.
	r.note("--- Logging error ---\n" + err.Error() + "\n" + message + "\n")
}

// doRollover is WindowsRotatingFileHandler.doRollover: close the stream, try
// the rename chain up to maxRotationAttempts times with a doubling pause, and
// reopen afterwards. A failed chain leaves whatever it managed in place, so the
// next attempt works from that state exactly like the source's loop does.
func (r *Rotating) doRollover(ctx context.Context) error {
	if r.stream != nil {
		closeErr := r.stream.Close()
		r.stream = nil
		if closeErr != nil && r.note != nil {
			// Python closes without checking and would fail later; the port
			// reports it because Go's rename below still succeeds on Windows.
			r.reportError(closeErr, "closing the log stream before rotation")
		}
	}
	delay := firstRetryDelay
	var lastErr error
	for attempt := 0; attempt < maxRotationAttempts; attempt++ {
		lastErr = r.rotateChain()
		if lastErr == nil {
			break
		}
		if attempt < maxRotationAttempts-1 {
			if err := r.sleep(ctx, delay); err != nil {
				return err
			}
			delay *= 2
		} else if r.note != nil {
			r.note("Warning: Log rotation failed after " + strconv.Itoa(maxRotationAttempts) +
				" attempts: " + lastErr.Error() + "\n")
		}
	}
	return r.open()
}

// rotateChain moves every kept generation one step up, then base to ".1", in the
// same order as doRollover's body, and stops at the first failure like the
// source's try block does.
func (r *Rotating) rotateChain() error {
	if r.backupCount <= 0 {
		return nil
	}
	for index := r.backupCount - 1; index >= 1; index-- {
		source := r.base + "." + strconv.Itoa(index)
		destination := r.base + "." + strconv.Itoa(index+1)
		if pathExists(source) {
			if pathExists(destination) {
				if err := removeDestination(destination); err != nil {
					return err
				}
			}
			if err := os.Rename(source, destination); err != nil {
				return err
			}
		}
	}
	destination := r.base + ".1"
	if pathExists(destination) {
		if err := removeDestination(destination); err != nil {
			return err
		}
	}
	return r.rotate(r.base, destination)
}

// rotate is BaseRotatingHandler.rotate with the default rotator, including the
// guard bpo-18940 put there ("A file may not have been created if delay is
// True"): a missing source is skipped, not raised. Verified in the app host's
// 3.11 stdlib and the gate host's 3.12 one - `if os.path.exists(source):
// os.rename(source, dest)`. A base someone deleted behind an open stream
// therefore comes back empty on the next line without burning the retry delays
// or printing a false rotation warning; without this guard os.Rename fails and
// the loop runs out first. evidence/probes/probe_delete_open_base.py measures the
// interpreter doing exactly that: on Linux the removal succeeds and the emit
// afterwards leaves one fresh base, no app.log.1 and nothing printed.
//
// One wording of the underlying call differs and cannot be reached here: Go's
// os.Rename replaces an existing destination, Python's os.rename raises
// FileExistsError. rotateChain removes the destination before every rename, as
// doRollover does, so only a race between that removal and this call could show
// the difference.
func (r *Rotating) rotate(source, destination string) error {
	if !pathExists(source) {
		return nil
	}
	return os.Rename(source, destination)
}

// removeDestination is CPython's os.remove, not Go's: os.remove never deletes a
// directory. Measured on the production 3.11.9 and on the gate host - an empty
// directory standing at app.log.1 makes it raise (PermissionError [WinError 5]
// on Windows, OSError EISDIR on Linux), which keeps rotation blocked and is what
// the `empty-directory-as-destination` fixture case pins on both platforms.
// os.Remove would take an empty directory away on either platform, so the check
// here exists only to refuse that difference.
func removeDestination(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		return &DirectoryError{Path: path}
	}
	return os.Remove(path)
}

// DirectoryError is the refusal removeDestination raises for a directory. Its
// wording is compared nowhere: the fixtures only record that a note was printed,
// because the message differs by host - "[WinError 5] ..." on Windows (localized
// there), "[Errno 21] Is a directory" on the gate host.
type DirectoryError struct{ Path string }

func (e *DirectoryError) Error() string { return "os.remove does not remove a directory: " + e.Path }

func pathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// Close releases the stream; rotation state is not rewritten, because the file
// itself already holds every line that was written.
func (r *Rotating) Close() error {
	if r.stream == nil {
		return nil
	}
	file := r.stream
	r.stream = nil
	return file.Close()
}
