package weblog

import (
	"context"
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestHandlerGroupsOnlyWhatFollowsThem is what WithGroup means in slog: an
// attribute keeps the group that was open when it was attached, and a group opened
// later renames nothing before it.
func TestHandlerGroupsOnlyWhatFollowsThem(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	logger := pipeline.Logger(slog.LevelDebug)
	logger.With(slog.Int("attempt", 2)).WithGroup("repo").Info("retrying", slog.String("name", "demo"))
	logger.With(slog.String("before", "first")).WithGroup("outer").WithGroup("inner").
		Info("nested", slog.String("leaf", "deep"))
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 2 {
		t.Fatalf("lines %#v, want two", main.lines)
	}
	first := lineBody(main.lines[0])
	if first != `retrying attempt=2 repo.name=demo` {
		t.Errorf("first line body %q, want the earlier attr ungrouped", first)
	}
	second := lineBody(main.lines[1])
	if second != `nested before=first outer.inner.leaf=deep` {
		t.Errorf("nested line body %q", second)
	}
}

// TestHandlerValueRendering pins the port's own spelling for structured values.
// No Python call produces any of these, so nothing here is a translation of a
// reference line: what matters is that a value with a separator inside stays one
// field, an empty one does not disappear, and the attributes slog says to drop
// leave nothing - a zero Attr, a group with no members, a group whose members all
// drop - while a group with an empty key is inlined instead of nested. Names are
// held to the same rule: a key carrying a space, an "=" or a newline would split
// two pairs, merge them, or push the record onto another physical line.
func TestHandlerValueRendering(t *testing.T) {
	cases := []struct {
		name string
		attr slog.Attr
		want string
	}{
		{"string-plain", slog.String("key", "plain"), "key=plain"},
		{"string-empty", slog.String("key", ""), `key=""`},
		{"string-with-space", slog.String("key", "two words"), `key="two words"`},
		{"string-with-equals", slog.String("key", "a=b"), `key="a=b"`},
		{"number", slog.Int("count", -3), "count=-3"},
		{"boolean", slog.Bool("flag", true), "flag=true"},
		{"duration", slog.Duration("took", 2*time.Second), "took=2s"},
		{"time", slog.Time("when", time.Unix(1765000000, 0).UTC()), "when=2025-12-06T05:46:40Z"},
		{"group", slog.Group("meta", slog.String("a", "1"), slog.String("b", " ")), `meta={ a=1 b=" " }`},
		{"zero-attr-dropped", slog.Attr{}, ""},
		{"empty-group-dropped", slog.Group("none"), ""},
		{"group-of-only-empty-groups-dropped", slog.Group("outer", slog.Group("inner")), ""},
		{"empty-key-group-inlined", slog.Group("", slog.Int("n", 1)), "n=1"},
		{"member-that-drops-leaves-no-trace", slog.Group("meta", slog.Attr{}, slog.Int("n", 1)), `meta={ n=1 }`},
		// The reviewer's two cases: neither may reach the file raw.
		{"key-with-equals", slog.String("a=b", "value"), `"a=b"=value`},
		{"key-with-newline", slog.String("a\nb", "value"), `"a\nb"=value`},
		{"key-with-space", slog.String("two words", "value"), `"two words"=value`},
		{"key-empty", slog.String("", "value"), `""=value`},
		{"group-name-with-space", slog.Group("a b", slog.Int("n", 1)), `"a b"={ n=1 }`},
	}
	for _, test := range cases {
		var builder strings.Builder
		appendScopedAttr(&builder, "", test.attr)
		got := strings.TrimPrefix(builder.String(), " ")
		if got != test.want {
			t.Errorf("%s rendered %q, want %q", test.name, got, test.want)
		}
		if strings.ContainsRune(test.attr.Key, '\n') && strings.ContainsRune(got, '\n') {
			// A key's newline must arrive escaped: written raw it would put the
			// record on a second physical line of the log file.
			t.Errorf("%s put a raw newline in the line: %q", test.name, got)
		}
	}
	// An enclosing group prefixes the attribute's own name; the braces already
	// scope its members, so they are not prefixed again. A group with no key of
	// its own keeps the enclosing prefix instead, which is what inlining means.
	var builder strings.Builder
	appendScopedAttr(&builder, "outer", slog.Group("meta", slog.String("a", "1")))
	if got := strings.TrimPrefix(builder.String(), " "); got != `outer.meta={ a=1 }` {
		t.Errorf("enclosed group rendered %q", got)
	}
	var inlined strings.Builder
	appendScopedAttr(&inlined, "outer", slog.Group("", slog.String("k", "v")))
	if got := strings.TrimPrefix(inlined.String(), " "); got != `outer.k=v` {
		t.Errorf("inlined group rendered %q, want its members under the open prefix", got)
	}
	// Only the segment that needs it is quoted, so the dot stays a separator a
	// reader can see rather than something hidden inside quotes.
	var scoped strings.Builder
	appendScopedAttr(&scoped, "outer", slog.String("a b", "v"))
	if got := strings.TrimPrefix(scoped.String(), " "); got != `outer."a b"=v` {
		t.Errorf("scoped name rendered %q", got)
	}
}

// TestHandlerDropsWhatSlogTellsHandlersToDrop runs the same rules through a real
// *slog.Logger: the reviewer's reproducer - one zero attribute and an empty-key
// group - must leave the message followed by the group's member alone.
func TestHandlerDropsWhatSlogTellsHandlersToDrop(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	logger := pipeline.Logger(slog.LevelDebug)
	logger.Info("msg", slog.Attr{}, slog.Group("", slog.Int("n", 1)))
	logger.Info("empty groups leave nothing", slog.Group("none"), slog.Group("nested", slog.Group("inner")))
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 2 {
		t.Fatalf("lines %#v, want two", main.lines)
	}
	if got := lineBody(main.lines[0]); got != "msg n=1" {
		t.Errorf("first line body %q, want the zero attr dropped and the keyless group inlined", got)
	}
	if got := lineBody(main.lines[1]); got != "empty groups leave nothing" {
		t.Errorf("second line body %q, want no braces for a group that holds nothing", got)
	}
}

// TestHandlerKeepsTheReferenceLineShapeForPlainMessages: with no attributes the
// line is exactly what JSTFormatter produces, which the fixtures pin elsewhere.
func TestHandlerKeepsTheReferenceLineShapeForPlainMessages(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	logger := pipeline.Logger(slog.LevelDebug)
	logger.Info("backup finished")
	logger.Error("push failed")
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 2 {
		t.Fatalf("lines %#v, want two", main.lines)
	}
	for _, line := range main.lines {
		if strings.Count(line, "\n") != 0 {
			t.Errorf("one record wrote several lines: %q", line)
		}
		if strings.Contains(line, "=") {
			t.Errorf("a message with no attrs gained pairs: %q", line)
		}
	}
	if !strings.HasSuffix(main.lines[0], "- INFO - 000001 - backup finished") {
		t.Errorf("info line %q", main.lines[0])
	}
	if !strings.HasSuffix(main.lines[1], "- ERROR - 000001 - push failed") {
		t.Errorf("error line %q", main.lines[1])
	}
	// A *slog.Logger carries its own record time, so the digits are the real
	// clock here; what this test pins is that they are rendered in Python's form.
	first := strings.SplitN(main.lines[0], " - ", 2)[0]
	if len(first) != len("2006-01-02 15:04:05,000") || first[19] != ',' {
		t.Errorf("asctime %q is not YYYY-MM-DD HH:MM:SS,mmm", first)
	}
	for _, char := range []byte(first[:19]) {
		if char == ' ' {
			continue
		}
		if char < '0' || char > '9' {
			if char != '-' && char != ':' {
				t.Errorf("asctime %q carries %q", first, char)
			}
		}
	}
	if _, err := Line(LevelInfo, clockSeconds(time.Now()), 1, "shape check"); err != nil {
		t.Fatalf("the ported format refused its own output shape: %v", err)
	}
}

// TestHandlerReportsTheCallingThreadsOSID: a goroutine pinned to one OS thread
// logs that thread's id, the way threading.get_ident() reports it in Python.
// Deviation stated in threadid_windows.go: Go may move a goroutine between
// threads, so one logical worker can show more than one id. Nothing asserts that
// either, because no runtime guarantees it.
func TestHandlerReportsTheCallingThreadsOSID(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}, ThreadID: currentThreadID})
	var seen uint64
	done := make(chan struct{})
	go func() {
		defer close(done)
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		seen = currentThreadID()
		pipeline.Log(LevelInfo, "pinned to this thread")
	}()
	<-done
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 1 {
		t.Fatalf("lines %#v", main.lines)
	}
	want := " - " + shortThreadID(seen) + " - pinned to this thread"
	if !strings.HasSuffix(main.lines[0], want) {
		t.Errorf("line %q does not carry the pinned thread id %s", main.lines[0], want)
	}
}

// changingValue answers differently each time it is read, which is what a
// slog.LogValuer is for - and what a handler must therefore resolve at the
// moment WithAttrs is called rather than at each record after it.
type changingValue struct{ text string }

func (c *changingValue) LogValue() slog.Value { return slog.StringValue(c.text) }

// TestHandlerResolvesBoundValuesWhenTheyAreBound follows slog's contract: the
// value a bound attribute held when logger.With ran is the one every later line
// carries, while an attribute passed with the record itself reads the source at
// that moment. Without resolving in WithAttrs both lines would say "after".
func TestHandlerResolvesBoundValuesWhenTheyAreBound(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline := fixedPipeline(t, Config{Destinations: []Destination{main.destination()}})
	watched := &changingValue{text: "before"}
	logger := pipeline.Logger(slog.LevelDebug).With(
		slog.Any("watched", watched),
		slog.Group("meta", slog.Any("nested", watched)),
	)
	watched.text = "after"

	logger.Info("first line")
	logger.Info("second line", slog.Any("fresh", watched))
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(main.lines) != 2 {
		t.Fatalf("lines %#v, want two", main.lines)
	}
	first := lineBody(main.lines[0])
	if first != "first line watched=before meta={ nested=before }" {
		t.Errorf("bound attrs resolved late: %q", first)
	}
	second := lineBody(main.lines[1])
	if second != "second line watched=before meta={ nested=before } fresh=after" {
		t.Errorf("record attrs did not read the source at record time: %q", second)
	}
}

// refusingValue panics where it would be read, so a test can tell "never asked"
// from "asked and discarded" - which is what an attribute's LogValuer becomes
// when the pipeline has stopped but someone still holds a logger for it.
type refusingValue struct{}

func (refusingValue) LogValue() slog.Value { panic("an attribute was resolved after the stop") }

// countedValue answers a value and counts how often it was asked, so a test can
// tell "never asked" from "asked then discarded". Counting is the only way to see
// an attribute resolution that produced nothing.
type countedValue struct{ reads *atomic.Int32 }

func (v countedValue) LogValue() slog.Value {
	v.reads.Add(1)
	return slog.StringValue("read")
}

// TestNothingIsAskedOfARecordOnceTheStopWins covers the interleaving inside Handle:
// the clock is taken first, and a clock that keeps the caller waiting long enough
// for a shutdown to finish means every later step belongs to a record nobody wants
// any more. Rendering the attributes is exactly such a step - it asks each
// LogValuer of the record, which is data the caller owns - so a blocked clock must
// leave them unread. Before Handle asked a second time, this resolved them.
func TestNothingIsAskedOfARecordOnceTheStopWins(t *testing.T) {
	main := &collector{name: "app.log"}
	begun := make(chan struct{})
	release := make(chan struct{})
	var reads atomic.Int32
	pipeline := fixedPipeline(t, Config{
		Destinations: []Destination{main.destination()},
		Now: func() float64 {
			close(begun)
			<-release
			return 1765000000.0
		},
	})

	record := slog.NewRecord(time.Time{}, slog.LevelInfo, "a record whose clock was still running", 0)
	record.AddAttrs(slog.Any("watched", countedValue{reads: &reads}))
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_ = pipeline.Handler(slog.LevelInfo).Handle(context.Background(), record)
	}()

	<-begun
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(release)
	<-finished

	if reads.Load() != 0 {
		t.Errorf("the record's attributes were resolved %d times after the stop", reads.Load())
	}
	if len(main.lines) != 0 {
		t.Errorf("a refused record reached a destination: %#v", main.lines)
	}
}

// TestNothingIsAskedOfAStoppedPipelineThroughTheAdapter applies the same stop rule
// as TestNothingIsAskedOfAClosedPipeline to the path a *slog.Logger takes, which
// is how the rest of the program logs: Enabled refuses, so slog builds no record
// and resolves nothing, and Handle asks neither the clock nor the thread id. A
// clock that panics once closed stands in for any callback that a shutdown racing
// with a running task would otherwise fail. With Enabled left answering true after
// Close - which is where this stood - the panic came out of Handle instead.
// Python enqueues such a record and only the stopped listener leaves it unread;
// see Handler's comment for why the port answers earlier.
func TestNothingIsAskedOfAStoppedPipelineThroughTheAdapter(t *testing.T) {
	main := &collector{name: "app.log"}
	pipeline, err := Start(Config{
		Destinations: []Destination{main.destination()},
		Now:          func() float64 { panic("the clock must not be read after the stop") },
		ThreadID:     func() uint64 { panic("no thread id may be taken after the stop") },
	})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	handler := pipeline.Handler(slog.LevelInfo)
	if !handler.Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("the adapter refused a record while the pipeline was open")
	}
	if err := pipeline.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	if handler.Enabled(context.Background(), slog.LevelInfo) {
		t.Error("a closed pipeline still enables records")
	}
	// A record with no time of its own is where reading the clock would happen.
	late := slog.NewRecord(time.Time{}, slog.LevelInfo, "written during shutdown", 0)
	late.AddAttrs(slog.Any("watched", refusingValue{}))
	if err := handler.Handle(context.Background(), late); err != nil {
		t.Errorf("Handle reported %v for a closed pipeline, want nothing asked of it", err)
	}
	pipeline.Logger(slog.LevelInfo).Info("through a logger after the stop", slog.Any("inline", refusingValue{}))
	if len(main.lines) != 0 {
		t.Errorf("a closed pipeline delivered %#v", main.lines)
	}
}

// lineBody returns everything after the fixed "%s - %s - %06d - " prefix, which
// is what an attribute test cares about.
func lineBody(line string) string {
	parts := strings.SplitN(line, " - ", 4)
	if len(parts) != 4 {
		return line
	}
	return parts[3]
}
