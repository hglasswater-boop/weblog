package weblog

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// collector is a Destination that records what reached it, in arrival order. It
// carries no threshold: delivery is what these tests are about, and a listener
// left at respect_handler_level=False asks none. Where a test wants what web.py's
// error log has, it attaches MinLevelFilter explicitly.
type collector struct {
	name   string
	filter func(level int, message string) bool
	lines  []string
	closes int
	failOn string
	closed error
}

func (c *collector) destination() Destination {
	return Destination{
		Name:   c.name,
		Filter: c.filter,
		Write: func(line string) error {
			if c.failOn != "" && strings.Contains(line, c.failOn) {
				return errWriteFailed
			}
			c.lines = append(c.lines, line)
			return nil
		},
		Close: func() error {
			c.closes++
			return c.closed
		},
	}
}

var (
	errWriteFailed = &testError{"writer refused"}
)

type testError struct{ text string }

func (e *testError) Error() string { return e.text }

// fixedPipeline routes every line through one clock and one thread id, so the
// assertions below are about delivery rather than about the wall clock.
func fixedPipeline(t *testing.T, cfg Config) *Pipeline {
	t.Helper()
	if cfg.Now == nil {
		cfg.Now = fixedClock()
	}
	if cfg.ThreadID == nil {
		cfg.ThreadID = func() uint64 { return 1 }
	}
	if cfg.Stderr == nil {
		cfg.Stderr = &strings.Builder{}
	}
	pipeline, err := Start(cfg)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = pipeline.Close(context.Background()) })
	return pipeline
}

func fixedClock() func() float64 { return func() float64 { return 1765000000.0 } }

// wantLine is the full line the ported format produces for a level and message
// under the fixed clock, which is what the fixtures' own arithmetic matches.
func wantLine(level int, message string) string {
	line, err := Line(level, 1765000000.0, 1, message)
	if err != nil {
		panic(err)
	}
	return line
}

// TestPipelineDeliversToEveryDestinationInOrder is what QueueListener does with
// respect_handler_level left at its default value: every queued record goes to
// every handler in registration order, and only a logging.Filter stands between
// them. web.py's main log and console therefore take the same lines; errors.log
// keeps the higher ones because of the MinLevelFilter web.py attaches there, not
// because of the setLevel(ERROR) next to it.
func TestPipelineDeliversToEveryDestinationInOrder(t *testing.T) {
	main := &collector{name: "app.log"}
	errorLog := &collector{name: "errors.log", filter: MinLevelFilter(LevelError)}
	console := &collector{name: "stdout"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination(), errorLog.destination(), console.destination()}})

	pipeline.Log(LevelDebug, "below the root level")
	pipeline.Log(LevelInfo, "first info")
	pipeline.Log(LevelWarning, "a warning")
	pipeline.Log(LevelError, "a failure")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	wantToMain := []string{
		wantLine(LevelInfo, "first info"),
		wantLine(LevelWarning, "a warning"),
		wantLine(LevelError, "a failure"),
	}
	wantToErrors := []string{wantLine(LevelError, "a failure")}
	// The console destination has nothing attached at all (StreamHandler gets no
	// filter in setup_logging), so it sees everything the root logger accepted.
	wantToConsole := wantToMain

	if strings.Join(main.lines, "\n") != strings.Join(wantToMain, "\n") {
		t.Errorf("main log:\n got %#v\nwant %#v", main.lines, wantToMain)
	}
	if strings.Join(errorLog.lines, "\n") != strings.Join(wantToErrors, "\n") {
		t.Errorf("error log:\n got %#v\nwant %#v", errorLog.lines, wantToErrors)
	}
	if strings.Join(console.lines, "\n") != strings.Join(wantToConsole, "\n") {
		t.Errorf("console:\n got %#v\nwant %#v", console.lines, wantToConsole)
	}
	for _, destination := range []*collector{main, errorLog, console} {
		if destination.closes != 1 {
			t.Errorf("%s closed %d times, want once", destination.name, destination.closes)
		}
	}
}

// TestAFilterIsTheOnlyThingThatKeepsRecordsAway runs the reviewer's reproducer:
// a destination standing where Python's errors.log stands, with no filter of its
// own, also receives DEBUG and INFO when the root level admits them. Python's
// listener never asks a handler its level - measured on both reference
// interpreters with evidence/probes/probe_queue_listener_levels.py - so anything that
// looks like a per-destination threshold here must be a filter, or it silently
// drops lines production writes.
func TestAFilterIsTheOnlyThingThatKeepsRecordsAway(t *testing.T) {
	plain := &collector{name: "errors.log"}
	guarded := &collector{name: "errors.log as web.py wires it", filter: MinLevelFilter(LevelError)}
	pipeline := fixedPipeline(t, Config{
		Level:        LevelDebug,
		Destinations: []Destination{plain.destination(), guarded.destination()},
	})
	pipeline.Log(LevelDebug, "a debug line")
	pipeline.Log(LevelInfo, "an info line")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	wantBoth := []string{wantLine(LevelDebug, "a debug line"), wantLine(LevelInfo, "an info line")}
	if strings.Join(plain.lines, "\n") != strings.Join(wantBoth, "\n") {
		t.Errorf("unfiltered destination:\n got %#v\nwant %#v: nothing may gate it", plain.lines, wantBoth)
	}
	if len(guarded.lines) != 0 {
		t.Errorf("MinLevelFilter(ERROR) destination got %#v, want nothing below ERROR", guarded.lines)
	}
}

// TestPipelineFiltersLikeExcludeClientConnectionLogs: a filter sees the record's
// level and message, not the rendered line, and only for the destination it is
// attached to.
func TestPipelineFiltersLikeExcludeClientConnectionLogs(t *testing.T) {
	dropped := "クライアントが接続しました: abc"
	main := &collector{
		name: "ui",
		// ExcludeClientConnectionLogs.filter() reads record.getMessage(), so the
		// ported Filter callback takes the message on its own, never a line. The
		// level arrives beside it because MinLevelFilter - the other filter web.py
		// builds - compares record.levelno.
		filter: func(_ int, message string) bool {
			return !strings.HasPrefix(message, "クライアントが接続しました:")
		},
	}
	console := &collector{name: "stdout"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination(), console.destination()}})
	pipeline.Log(LevelInfo, dropped)
	pipeline.Log(LevelInfo, "kept")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 1 || !strings.HasSuffix(main.lines[0], "kept") {
		t.Fatalf("filtered destination got %#v", main.lines)
	}
	if len(console.lines) != 2 {
		t.Fatalf("unfiltered destination got %d lines, want both", len(console.lines))
	}
}

// TestPipelineDrainsBeforeClosingDestinations is the QueueListener.stop contract:
// a line already in the queue must still reach every destination before any of
// them is closed.
func TestPipelineDrainsBeforeClosingDestinations(t *testing.T) {
	var order []string
	var mutex sync.Mutex
	main := &collector{name: "app.log"}
	tracked := Destination{
		Name: "tracked",
		Write: func(string) error {
			mutex.Lock()
			order = append(order, "write")
			mutex.Unlock()
			return nil
		},
		Close: func() error {
			mutex.Lock()
			order = append(order, "close")
			mutex.Unlock()
			return nil
		},
	}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination(), tracked}})
	pipeline.Log(LevelInfo, "queued before the stop")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 1 {
		t.Fatalf("the queued line was dropped: %#v", main.lines)
	}
	if len(order) != 2 || order[0] != "write" || order[1] != "close" {
		t.Fatalf("order %v, want every write before any close", order)
	}
}

// TestPipelineReportsWriteFailure keeps the caller unaffected: a destination that
// refuses a line is reported once and the others still receive it.
func TestPipelineReportsWriteFailure(t *testing.T) {
	stderr := &strings.Builder{}
	broken := &collector{name: "app.log", failOn: "boom", closed: errWriteFailed}
	healthy := &collector{name: "stdout"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{broken.destination(), healthy.destination()}, Stderr: stderr})
	pipeline.Log(LevelError, "a line with boom inside")
	err := pipeline.Close(context.Background())
	if err == nil || !strings.Contains(err.Error(), "app.log") {
		t.Fatalf("Close reported %v, want the failing destination named", err)
	}
	note := stderr.String()
	if !strings.Contains(note, "--- Logging error ---") || !strings.Contains(note, "app.log") {
		t.Fatalf("stderr %#v, want a logging-error note naming app.log", note)
	}
	if len(broken.lines) != 0 {
		t.Fatalf("the refusing writer stored %#v", broken.lines)
	}
	if len(healthy.lines) != 1 {
		t.Fatalf("the healthy writer must still have received the line: %#v", healthy.lines)
	}
}

// TestPipelineAcceptsRecordsFromManyGoroutines: an unbounded queue never blocks a
// worker and one consumer sees every record exactly once.
func TestPipelineAcceptsRecordsFromManyGoroutines(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	const writers = 8
	const perWriter = 200
	var group sync.WaitGroup
	group.Add(writers)
	for index := 0; index < writers; index++ {
		go func() {
			defer group.Done()
			for counter := 0; counter < perWriter; counter++ {
				pipeline.Log(LevelInfo, "message")
			}
		}()
	}
	group.Wait()
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != writers*perWriter {
		t.Fatalf("received %d lines, want %d", len(main.lines), writers*perWriter)
	}
}

// TestRootLevelDefaultsToInfo is the threshold setup_logging sets on the root
// logger: nothing below INFO becomes a record at all, so no destination sees it.
func TestRootLevelDefaultsToInfo(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	pipeline.Log(LevelDebug, "never rendered")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 0 {
		t.Fatalf("a DEBUG record passed an INFO root: %#v", main.lines)
	}
}

// TestBelowThresholdNeverReadsTheClock holds the short-circuit Logger.log has:
// isEnabledFor is asked before makeRecord takes time.time(), so a record the
// root level drops costs no clock read. A clock that reports being called turns
// that into an assertion - an inert fixed clock, as the other tests use, cannot
// show the difference.
func TestBelowThresholdNeverReadsTheClock(t *testing.T) {
	main := &collector{name: "app.log"}
	asked := 0
	pipeline := fixedPipeline(t, Config{
		Destinations: []Destination{main.destination()},
		Now: func() float64 {
			asked++
			return 1765000000.0
		},
	})
	pipeline.Log(LevelDebug, "below the root")
	pipeline.Log(LevelNotSet, "notset is below too")
	if asked != 0 {
		t.Errorf("the clock was read %d times for records the root level drops", asked)
	}
	pipeline.Log(LevelInfo, "at the root")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if asked != 1 {
		t.Errorf("the clock was read %d times, want one for the accepted record", asked)
	}
	if len(main.lines) != 1 || !strings.HasSuffix(main.lines[0], "at the root") {
		t.Fatalf("lines %#v, want only the INFO line", main.lines)
	}
}

// TestADrainedQueueKeepsNothingBehindIt is Go-side memory hygiene rather than a
// Python comparison: Queue.get hands an object over and leaves no reference to it,
// while a Go slice taken from the front of an array keeps every element it
// covered reachable. A logging burst that a slow destination stacked up would
// therefore hold its text for as long as the pipeline lived, so the drain clears
// each slot and gives up the array once nothing is left.
func TestADrainedQueueKeepsNothingBehindIt(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	backlog := strings.Repeat("a wide record, ", 200)
	for index := 0; index < 400; index++ {
		pipeline.Log(LevelInfo, backlog)
	}
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 400 {
		t.Fatalf("received %d lines, want the whole backlog", len(main.lines))
	}

	pipeline.mu.Lock()
	leftover := pipeline.queue
	pipeline.mu.Unlock()
	if leftover != nil || cap(leftover) != 0 {
		t.Errorf("an empty queue still points at a %d-slot backing array holding %d records",
			cap(leftover), len(leftover))
	}
}

// exclusiveWriter answers whether two writers were ever inside it at once, which is
// the failure mode an unguarded diagnostic has: the notes come from producer
// goroutines (a timestamp that cannot be rendered) and from the drain worker (a
// destination refusing to write) alike. See Pipeline.noteMu and
// evidence/probes/probe_stderr_write_atomicity.py for what Python does here; an
// io.Writer promises less than that, and the strings.Builder these tests
// otherwise use loses text outright.
type exclusiveWriter struct {
	in      atomic.Int32
	overlap atomic.Int32
	whole   atomic.Int32
	split   atomic.Int32
}

func (w *exclusiveWriter) Write(chunk []byte) (int, error) {
	if w.in.Add(1) > 1 {
		w.overlap.Add(1)
	}
	// Held briefly so that unsynchronised writers really do meet inside. Python
	// needs no such precaution for a single write - the probe above shows one call
	// arriving intact - but its print() splits, and its reports were measured
	// arriving merged.
	time.Sleep(500 * time.Microsecond)
	if bytes.HasPrefix(chunk, []byte("--- Logging error ---")) && bytes.HasSuffix(chunk, []byte("\n")) {
		w.whole.Add(1)
	} else {
		w.split.Add(1)
	}
	w.in.Add(-1)
	return len(chunk), nil
}

// TestDiagnosticsReachTheStreamAsWholeReports covers the reviewer's reproducer:
// goroutines calling LogAt with a timestamp no formatter can render, all reporting
// through one writer. Every report must arrive as one uninterrupted block, and a
// count that comes up short means two of them wrote over each other.
func TestDiagnosticsReachTheStreamAsWholeReports(t *testing.T) {
	stream := &exclusiveWriter{}
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{
		Destinations: []Destination{main.destination()},
		Stderr:       stream,
	})
	const reporters = 8
	const perReporter = 20
	var group sync.WaitGroup
	group.Add(reporters)
	for index := 0; index < reporters; index++ {
		go func() {
			defer group.Done()
			for counter := 0; counter < perReporter; counter++ {
				// No clock value fails to render, so hand the formatter NaN:
				// LogAt reports the failure itself rather than queue a line.
				pipeline.LogAt(LevelInfo, math.NaN(), "a record no timestamp can carry")
			}
		}()
	}
	group.Wait()
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got := stream.whole.Load(); got != reporters*perReporter {
		t.Errorf("%d whole reports, want %d", got, reporters*perReporter)
	}
	if got := stream.split.Load(); got != 0 {
		t.Errorf("%d reports arrived in pieces", got)
	}
	if got := stream.overlap.Load(); got != 0 {
		t.Errorf("%d writes found another writer inside the stream", got)
	}
	if len(main.lines) != 0 {
		t.Fatalf("a record with no usable timestamp reached a destination: %#v", main.lines)
	}
}

// TestARacingStopLeavesNoReportBehindIt covers the interleaving a plain "log after
// Close" test cannot reach: the thread id callback says the record has begun, Close
// runs to completion while that callback still blocks, and only then does the
// caller find its timestamp unrenderable. That record was never wanted, so nothing
// about it may be printed once the shutdown is over - which is what happened before
// the report went through noteWhileRunning.
func TestARacingStopLeavesNoReportBehindIt(t *testing.T) {
	main := &collector{name: "app.log"}
	var notes strings.Builder
	begun := make(chan struct{})
	release := make(chan struct{})
	pipeline := fixedPipeline(t, Config{
		Destinations: []Destination{main.destination()},
		Stderr:       &notes,
		ThreadID: func() uint64 {
			close(begun)
			<-release
			return 1
		},
	})

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		pipeline.LogAt(LevelInfo, math.NaN(), "a record whose stop raced ahead of it")
	}()
	<-begun
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(release)
	<-finished

	if notes.String() != "" {
		t.Errorf("a report followed the shutdown: %q", notes.String())
	}
	if len(main.lines) != 0 {
		t.Errorf("the racing record reached a destination: %#v", main.lines)
	}
}

// TestPipelineRejectsUnusableConfiguration mirrors the point at which Python would
// have raised while building the handlers.
func TestPipelineRejectsUnusableConfiguration(t *testing.T) {
	if _, err := Start(Config{Destinations: []Destination{{Name: "no writer"}}}); err == nil {
		t.Fatal("a destination without a writer must be refused")
	}
	if _, err := Start(Config{Level: LevelDebug}); err != nil {
		t.Fatalf("a debug root level is legal: %v", err)
	}
}

// TestPipelineStopsAcceptingAfterClose matches a QueueHandler whose listener has
// already stopped: the line is dropped rather than queued forever.
func TestPipelineStopsAcceptingAfterClose(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	pipeline.Log(LevelError, "after the stop")
	if len(main.lines) != 0 {
		t.Fatalf("a record entered a closed queue: %#v", main.lines)
	}
}

// TestNothingIsAskedOfAClosedPipeline is the other half of the stop rule: after
// Close a log call must not read the clock, the thread id or the formatter, so it
// can neither fail a clock callback nor print a "--- Logging error ---" nobody
// will read. With the check sitting behind those steps - where it was before -
// swapping the clock to NaN after shutdown produced exactly that diagnostic.
func TestNothingIsAskedOfAClosedPipeline(t *testing.T) {
	var notes strings.Builder
	seconds := 1765000000.0
	asked := 0
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{
		Destinations: []Destination{main.destination()},
		Stderr:       &notes,
		Now: func() float64 {
			asked++
			return seconds
		},
	})
	pipeline.Log(LevelInfo, "written while open")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	written := len(main.lines)
	readBefore := asked

	// Nothing here has anyone left to render it for, so nothing may be asked.
	seconds = math.NaN()
	pipeline.Log(LevelInfo, "after the stop")
	pipeline.LogAt(LevelError, 1765000000.0, "at an explicit time after the stop")

	if asked != readBefore {
		t.Errorf("the clock was read %d times after Close", asked-readBefore)
	}
	if len(main.lines) != written {
		t.Errorf("a record reached a closed pipeline: %#v", main.lines[written:])
	}
	if notes.String() != "" {
		t.Errorf("diagnostics written after shutdown: %q", notes.String())
	}
}

// TestSlogHandlerLines checks the adapter that lets the rest of the program log
// through *slog.Logger and still produce Python-shaped lines.
func TestSlogHandlerLines(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	logger := pipeline.Logger(slog.LevelDebug)
	logger.Info("backup finished")
	logger.Warn("skipped a file", slog.String("reason", "missing"))
	logger.Error("push failed", slog.Any("error", errWriteFailed))
	logger.With(slog.Int("attempt", 2)).WithGroup("repo").Info("retrying", slog.String("name", "demo"))
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 4 {
		t.Fatalf("lines %#v, want four", main.lines)
	}
	// Exact bodies: a substring check would let a wrongly grouped name through.
	wantBodies := []string{
		"backup finished",
		"skipped a file reason=missing",
		`push failed error="writer refused"`,
		"retrying attempt=2 repo.name=demo",
	}
	for index, want := range wantBodies {
		if got := lineBody(main.lines[index]); got != want {
			t.Errorf("line %d body %q, want %q", index, got, want)
		}
	}
	for _, line := range main.lines {
		if strings.Count(line, "\n") != 0 {
			t.Errorf("one record wrote %d lines: %q", strings.Count(line, "\n")+1, line)
		}
	}
}

// TestSlogEnabledFollowsTheRootLevel: a logger below INFO asks nothing of the
// handler, exactly as isEnabledFor short-circuits in Python.
func TestSlogEnabledFollowsTheRootLevel(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	handler := pipeline.Handler(slog.LevelDebug)
	if handler.Enabled(context.Background(), slog.LevelDebug) {
		t.Error("a DEBUG record must be disabled under an INFO root")
	}
	if !handler.Enabled(context.Background(), slog.LevelInfo) {
		t.Error("an INFO record must be enabled")
	}
	if err := handler.Handle(context.Background(), slog.NewRecord(time.Unix(1765000000, 0), slog.LevelInfo, "written", 0)); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 1 || !strings.HasSuffix(main.lines[0], "written") {
		t.Fatalf("handler passed %#v", main.lines)
	}
}

// TestSlogLevelMapping pins the thresholds a slog record falls onto. There is no
// CRITICAL producer in slog, so ERROR is the highest an adapter emits.
func TestSlogLevelMapping(t *testing.T) {
	cases := []struct {
		level slog.Level
		want  int
	}{
		{slog.LevelDebug, LevelDebug},
		{slog.LevelInfo, LevelInfo},
		{slog.LevelWarn, LevelWarning},
		{slog.LevelError, LevelError},
		{slog.Level(5), LevelWarning},
		{slog.Level(35), LevelError},
		{slog.Level(41), LevelError},
		{slog.Level(55), LevelError},
	}
	for _, test := range cases {
		if got := pythonLevel(test.level); got != test.want {
			t.Errorf("level %d became %d, want %d", int(test.level), got, test.want)
		}
	}
	if got := levelName(LevelWarning); got != "WARNING" {
		t.Errorf("levelname %q", got)
	}
	if got := levelName(5); got != "Level 5" {
		t.Errorf("unnamed level %q, want the getLevelName spelling", got)
	}
	if got := shortThreadID(1234567); got != "234567" {
		t.Errorf("a thread id past six digits must wrap: %q", got)
	}
	if got := shortThreadID(3); got != "000003" {
		t.Errorf("thread id %q, want zero padding to six digits", got)
	}
}
