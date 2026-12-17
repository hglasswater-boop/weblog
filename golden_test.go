package weblog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// logFixture is testdata/golden/web-log-<os>.json, produced by evidence/
// gen_weblog.py running the classes it extracts from web.py against real files.
type logFixture struct {
	References       map[string]string `json:"references"`
	Platform         string            `json:"platform"`
	FormatString     string            `json:"format_string"`
	JSTOffsetSeconds int               `json:"jst_offset_seconds"`
	Linesep          string            `json:"linesep"`
	Cases            json.RawMessage   `json:"cases"`

	formatCases   []map[string]any
	rotationCases []map[string]any
}

func loadLogFixture(t *testing.T) *logFixture {
	t.Helper()
	name := "web-log-" + runtime.GOOS + ".json"
	path := filepath.Join("testdata", "golden", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v (generate it with evidence/gen_weblog.py)", path, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var fixture logFixture
	if err := decoder.Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	for ref, want := range fixture.References {
		data, err := os.ReadFile(filepath.Join("evidence", ref))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != want {
			t.Fatalf("reference %s changed since the fixture was generated", ref)
		}
	}
	if fixture.FormatString != "%(asctime)s - %(levelname)s - %(thread_short)s - %(message)s" {
		t.Fatalf("unexpected format string %q", fixture.FormatString)
	}
	if fixture.JSTOffsetSeconds != jstOffsetSecs {
		t.Fatalf("fixture offset %d does not match the ported %d", fixture.JSTOffsetSeconds, jstOffsetSecs)
	}
	if fixture.Linesep != fileTerminator {
		t.Fatalf("fixture line separator %q does not match the ported %q", fixture.Linesep, fileTerminator)
	}
	numbers := json.NewDecoder(bytes.NewReader(fixture.Cases))
	numbers.UseNumber()
	var cases []map[string]any
	if err := numbers.Decode(&cases); err != nil {
		t.Fatal(err)
	}
	for _, testCase := range cases {
		switch field(testCase["kind"]) {
		case "format":
			fixture.formatCases = append(fixture.formatCases, testCase)
		case "rotation":
			fixture.rotationCases = append(fixture.rotationCases, testCase)
		default:
			t.Fatalf("unknown case kind %v in the fixture", testCase["kind"])
		}
	}
	if len(fixture.formatCases) == 0 || len(fixture.rotationCases) == 0 {
		t.Fatal("the fixture carries no format or no rotation cases")
	}
	return &fixture
}

// TestGoldenFormattedLines compares every line the reference formatter produced.
// A case whose `error` is set asks for a refusal instead: CPython raises when the
// expression cannot build the datetime - OSError for values past what the host's
// C library takes (1e18 in both directions), OverflowError "timestamp out of
// range for platform time_t" beyond int(2**63). Only the fact of a refusal is
// compared, never its wording ([Errno 22] on Windows, [Errno 75] on glibc). The
// extremes differ by host beyond these; format.go states which ones, measured.
func TestGoldenFormattedLines(t *testing.T) {
	fixture := loadLogFixture(t)
	for _, testCase := range fixture.formatCases {
		name := field(testCase["name"])
		got, err := Line(
			intField(testCase["levelno"]),
			floatField(testCase["created"]),
			uint64(intField(testCase["thread"])),
			field(testCase["message"]),
		)
		if testCase["error"] != nil {
			if err == nil {
				t.Errorf("%s: Python refused this timestamp (%s), Go produced %q", name, field(testCase["error"]), got)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got != field(testCase["expected"]) {
			t.Errorf("%s:\n got %q\nwant %q", name, got, field(testCase["expected"]))
		}
	}
}

// TestGoldenRotation replays every rotation case through the ported handler and
// compares the resulting directory byte for byte. The fixture holds what the
// reference classes left on disk on this operating system, so nothing here has
// to re-derive CRLF lengths or rename chains.
func TestGoldenRotation(t *testing.T) {
	fixture := loadLogFixture(t)
	for _, testCase := range fixture.rotationCases {
		name := field(testCase["name"])
		t.Run(name, func(t *testing.T) {
			directory := t.TempDir()
			base := filepath.Join(directory, "app.log")
			for _, nameInDir := range stringList(testCase["pre_dirs"]) {
				if err := os.Mkdir(filepath.Join(directory, nameInDir), 0o755); err != nil {
					t.Fatalf("mkdir %s: %v", nameInDir, err)
				}
			}
			for file, encoded := range stringMap(testCase["pre"]) {
				data, err := base64.StdEncoding.DecodeString(encoded)
				if err != nil {
					t.Fatalf("decode %s: %v", file, err)
				}
				target := filepath.Join(directory, filepath.FromSlash(file))
				if parent := filepath.Dir(target); parent != directory {
					if err := os.MkdirAll(parent, 0o755); err != nil {
						t.Fatalf("mkdir -p %s: %v", parent, err)
					}
				}
				if err := os.WriteFile(target, data, 0o666); err != nil {
					t.Fatalf("seed %s: %v", file, err)
				}
			}

			var notes strings.Builder
			handler, err := OpenRotating(base, int64(intField(testCase["max_bytes"])), intField(testCase["backup_count"]))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			handler.SetNoteSink(func(text string) { notes.WriteString(text) })
			handler.SetSleep(func(context.Context, time.Duration) error { return nil })

			var decisions []bool
			ctx := context.Background()
			for _, record := range mapList(testCase["records"]) {
				line, err := Line(
					intField(record["levelno"]),
					floatField(record["created"]),
					uint64(intField(record["thread"])),
					field(record["message"]),
				)
				if err != nil {
					t.Fatalf("format: %v", err)
				}
				// The fixture stores the line's character length and what the
				// text-mode stream appends for it on this platform. Both must
				// hold for the ported format, or the threshold arithmetic below
				// compares different quantities.
				if got := utf8.RuneCountInString(line) + 1; got != intField(record["chars"]) {
					t.Errorf("character length %d, fixture says %d", got, intField(record["chars"]))
				}
				if got := len(translateNewlines(line) + fileTerminator); got != intField(record["bytes"]) {
					t.Errorf("written byte length %d, fixture says %d", got, intField(record["bytes"]))
				}
				should, err := handler.ShouldRollover(line)
				if err != nil {
					t.Fatalf("rollover decision: %v", err)
				}
				decisions = append(decisions, should)
				if err := handler.Emit(ctx, line); err != nil {
					t.Fatalf("emit: %v", err)
				}
			}
			if err := handler.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			wantDecisions := boolList(testCase["should_rollover"])
			if !reflect.DeepEqual(decisions, wantDecisions) {
				t.Errorf("rollover decisions %v, fixture says %v", decisions, wantDecisions)
			}
			gotFiles, err := listDirectory(directory)
			if err != nil {
				t.Fatal(err)
			}
			wantFiles, ok := testCase["files"].(map[string]any)
			if !ok {
				t.Fatalf("case carries no file map: %v", name)
			}
			if !reflect.DeepEqual(gotFiles, wantFiles) {
				t.Errorf("directory after the run differs:\n got %#v\nwant %#v", gotFiles, wantFiles)
			}
			if got := notes.Len() > 0; got != boolField(testCase["stderr_written"]) {
				t.Errorf("printed a note: %v, fixture says %v (%q)", got, boolField(testCase["stderr_written"]), notes.String())
			}
			if got := strings.Count(notes.String(), "\n"); got != intField(testCase["stderr_lines"]) {
				t.Errorf("note lines %d, fixture says %d (%q)", got, intField(testCase["stderr_lines"]), notes.String())
			}
		})
	}
}

// TestRotationRetriesLikeTheSource pins the retry schedule and the warning line
// WindowsRotatingFileHandler prints when the chain never succeeds.
func TestRotationRetriesLikeTheSource(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	if err := os.WriteFile(base, []byte(strings.Repeat("x", 40)), 0o666); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(base+".1", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base+".1", "child"), []byte("present"), 0o666); err != nil {
		t.Fatal(err)
	}

	var notes []string
	handler, err := OpenRotating(base, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	handler.SetNoteSink(func(text string) { notes = append(notes, text) })
	var slept []time.Duration
	handler.SetSleep(func(_ context.Context, delay time.Duration) error {
		slept = append(slept, delay)
		return nil
	})
	if err := handler.Emit(context.Background(), infoLine(1765000000.0, "trigger")); err != nil {
		t.Fatal(err)
	}

	if len(slept) != maxRotationAttempts-1 {
		t.Fatalf("paused %v times, want %d", slept, maxRotationAttempts-1)
	}
	for index, delay := range slept {
		if want := firstRetryDelay << index; delay != want {
			t.Fatalf("pause %d is %v, want %v", index, delay, want)
		}
	}
	if len(notes) != 1 {
		t.Fatalf("notes %#v, want exactly the one warning", notes)
	}
	if !strings.HasPrefix(notes[0], "Warning: Log rotation failed after 5 attempts: ") ||
		!strings.HasSuffix(notes[0], "\n") {
		t.Fatalf("warning does not follow the source's spelling: %q", notes[0])
	}
}

// TestRotationHonoursCancellation: the pause between attempts is a stop point.
func TestRotationHonoursCancellation(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	if err := os.WriteFile(base, []byte(strings.Repeat("x", 40)), 0o666); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(base+".1", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base+".1", "child"), []byte("present"), 0o666); err != nil {
		t.Fatal(err)
	}
	handler, err := OpenRotating(base, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	handler.SetNoteSink(func(string) {})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = handler.Emit(ctx, infoLine(1765000000.0, "trigger"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Emit returned %v, want the cancellation to reach the caller", err)
	}
}

// TestBrokenDestinationKeepsLogging: a failed write is reported and swallowed,
// exactly like logging.Handler.handleError keeps the task running.
func TestBrokenDestinationKeepsLogging(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	handler, err := OpenRotating(base, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	var notes []string
	handler.SetNoteSink(func(text string) { notes = append(notes, text) })
	if err := handler.stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := handler.Emit(context.Background(), infoLine(1765000000.0, "after a closed stream")); err != nil {
		t.Fatalf("a broken destination must not fail the caller: %v", err)
	}
	if len(notes) == 0 || !strings.HasPrefix(notes[0], "--- Logging error ---") {
		t.Fatalf("notes %#v, want a logging-error report", notes)
	}
}

// TestReopenFailureAfterRotationIsReportedAndDropped: even after the retry loop,
// the log destination can be unusable (here the base path became a directory).
// BaseRotatingHandler.emit wraps everything in one try, so that failure is
// reported through handleError and this record is lost rather than raised.
func TestReopenFailureAfterRotationIsReportedAndDropped(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	if err := os.WriteFile(base, []byte(strings.Repeat("x", 40)), 0o666); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(base+".1", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base+".1", "child"), []byte("present"), 0o666); err != nil {
		t.Fatal(err)
	}
	handler, err := OpenRotating(base, 60, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	var notes []string
	handler.SetNoteSink(func(text string) { notes = append(notes, text) })
	replaced := false
	handler.SetSleep(func(context.Context, time.Duration) error {
		if replaced {
			return nil
		}
		replaced = true
		if err := os.Remove(base); err != nil {
			return err
		}
		return os.Mkdir(base, 0o755)
	})
	err = handler.Emit(context.Background(), infoLine(1765000000.0, "a line that cannot be written"))
	if err != nil {
		t.Fatalf("Emit returned %v, want the failure reported instead", err)
	}
	joined := strings.Join(notes, "\n")
	if !strings.Contains(joined, "Warning: Log rotation failed after 5 attempts:") {
		t.Errorf("notes %#v, want the exhausted-chain warning too", notes)
	}
	if !strings.Contains(joined, "--- Logging error ---") {
		t.Errorf("notes %#v, want the reopen failure reported like handleError does", notes)
	}
	if _, statErr := os.Stat(base + ".1"); statErr != nil {
		t.Errorf("the blocking destination vanished: %v", statErr)
	}
}

// TestMessageNewlinesReachTheFileAsTheTextStreamWouldWriteThem is the Windows
// half of the fixture pair spelled out directly, so a reader can see why only
// translating the terminator would have left a multi-line record unreadable.
func TestMessageNewlinesReachTheFileAsTheTextStreamWouldWriteThem(t *testing.T) {
	directory := t.TempDir()
	base := filepath.Join(directory, "app.log")
	handler, err := OpenRotating(base, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = handler.Close() }()
	line := infoLine(1765000000.0, "first\nsecond\rthird")
	if err := handler.Emit(context.Background(), line); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(base)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.ReplaceAll(line+"\n", "\n", fileTerminator)
	if string(data) != want {
		t.Errorf("file bytes %q, want every newline translated: %q", data, want)
	}
	if runtime.GOOS == "windows" {
		wantCRLF := strings.Count(line, "\n") + 1 // the embedded one plus the terminator
		if got := strings.Count(string(data), "\r\n"); got != wantCRLF {
			t.Errorf("found %d CRLF pairs, want %d: %q", got, wantCRLF, data)
		}
	}
}

func infoLine(created float64, message string) string {
	line, err := Line(LevelInfo, created, currentThreadID(), message)
	if err != nil {
		panic(err)
	}
	return line
}

// TestWriteThroughTextStreamMatchesTheConsoleDestination: web.py hangs a
// StreamHandler(original_stdout) behind the same queue, and its stream applies the
// same newline translation a file does. Measured on the app's own 3.11.9 with
// stdout redirected to a file: "first\nsecond" arrived as b'first\r\nsecond\r\n'.
func TestWriteThroughTextStreamMatchesTheConsoleDestination(t *testing.T) {
	var captured bytes.Buffer
	if err := WriteThroughTextStream(&captured, infoLine(1765000000.0, "first\nsecond")); err != nil {
		t.Fatal(err)
	}
	got := captured.String()
	if !strings.HasSuffix(got, TextStreamTerminator()) {
		t.Errorf("no line terminator was written: %q", got)
	}
	body := lineBody(strings.TrimSuffix(got, TextStreamTerminator()))
	if body != strings.ReplaceAll("first\nsecond", "\n", TextStreamTerminator()) {
		t.Errorf("embedded newline written as %q, want it translated like Python's text stream", body)
	}
	if runtime.GOOS == "windows" && !strings.Contains(body, "\r\n") {
		t.Errorf("on Windows the embedded newline must become CRLF: %q", got)
	}
}

func listDirectory(directory string) (map[string]any, error) {
	entries := map[string]any{}
	items, err := os.ReadDir(directory)
	if err != nil {
		return nil, err
	}
	for _, item := range items {
		full := filepath.Join(directory, item.Name())
		if item.IsDir() {
			entries[item.Name()] = map[string]any{"kind": "dir"}
			continue
		}
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, err
		}
		entries[item.Name()] = map[string]any{"bytes": base64.StdEncoding.EncodeToString(data)}
	}
	return entries, nil
}

// field, intField, floatField and boolField read fixture values that came in as
// json.Number so large max_bytes and float timestamps keep their exact spelling.
func field(value any) string {
	text, ok := value.(string)
	if !ok {
		return ""
	}
	return text
}

func intField(value any) int {
	number, ok := value.(json.Number)
	if !ok {
		if text, isText := value.(string); isText {
			number = json.Number(text)
		} else {
			return 0
		}
	}
	parsed, err := number.Int64()
	if err != nil {
		float, err := number.Float64()
		if err != nil {
			return 0
		}
		return int(float)
	}
	return int(parsed)
}

func floatField(value any) float64 {
	number, ok := value.(json.Number)
	if !ok {
		return 0
	}
	parsed, err := number.Float64()
	if err != nil {
		return 0
	}
	return parsed
}

func boolField(value any) bool {
	parsed, ok := value.(bool)
	return ok && parsed
}

func boolList(value any) []bool {
	var out []bool
	for _, item := range anyList(value) {
		out = append(out, boolField(item))
	}
	return out
}

func anyList(value any) []any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	return items
}

func mapList(value any) []map[string]any {
	var out []map[string]any
	for _, item := range anyList(value) {
		if entry, ok := item.(map[string]any); ok {
			out = append(out, entry)
		}
	}
	return out
}

func stringMap(value any) map[string]string {
	out := map[string]string{}
	raw, ok := value.(map[string]any)
	if !ok {
		return out
	}
	for name, item := range raw {
		out[name] = field(item)
	}
	return out
}

func stringList(value any) []string {
	var out []string
	for _, item := range anyList(value) {
		out = append(out, field(item))
	}
	return out
}
