package weblog

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// LogAt is Log with the record's timestamp supplied, for a caller that already
// knows when the event happened - the slog adapter below, chiefly. The level is
// Python's number, so a caller can emit exactly the line Python would. A closed
// pipeline asks nothing of it either, before or after the clock: see Log.
func (p *Pipeline) LogAt(level int, seconds float64, message string) {
	if level < p.cfg.Level || p.stopped() {
		return
	}
	text, err := Line(level, seconds, p.cfg.ThreadID(), message)
	if err != nil {
		p.noteWhileRunning("--- Logging error ---\n" + err.Error() + "\n")
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.queue = append(p.queue, queuedLine{level: level, message: message, text: text})
	p.ready.Signal()
	p.mu.Unlock()
}

// Handler returns an slog.Handler that turns records into these log lines. It is
// how the rest of the program - which logs through *slog.Logger like every other
// package here - reaches the Web UI's log file and the browser ring.
func (p *Pipeline) Handler(level slog.Level) slog.Handler {
	return &recordHandler{pipeline: p, level: level}
}

// Logger is Handler wrapped the way the other packages expect to receive it.
func (p *Pipeline) Logger(level slog.Level) *slog.Logger {
	return slog.New(p.Handler(level))
}

// recordHandler renders a slog record as JSTFormatter would render the LogRecord
// the equivalent Python call produced.
//
// Deviation, stated because it is visible in every line that carries attributes:
// Python code interpolates its values into the message text (`logger.info("repo
// %s pushed", name)`), so a LogRecord arrives at the handler already complete.
// Go code passes structured attrs instead, and this renders them after the
// message as `key=value` pairs, handler-bound ones first and the record's own
// after them, like slog's TextHandler. Nothing in the reference app produces such
// a pair; only new Go-side messages can carry one.
type recordHandler struct {
	pipeline *Pipeline
	level    slog.Level
	attrs    []scopedAttr
	group    string
}

// scopedAttr is an attribute remembered together with the group that was open
// when it was attached: WithGroup applies to what comes after it and never
// renames what came before.
type scopedAttr struct {
	group string
	attr  slog.Attr
}

// Enabled answers the two thresholds Python has here: Logger.isEnabledFor against
// the root level, and the slog level the caller handed Handler - a *slog.Logger
// filters at its own level before a record is built. It also answers false once
// Close has begun, which Python has no equivalent of: its QueueHandler.emit keeps
// putting records on the queue and only the stopped listener leaves them unread.
// Refusing earlier is the port's own choice, stated because it means a log call
// during shutdown resolves nothing - no clock, no thread id, no LogValuer - and
// so can neither fail a callback nor print a diagnostic nobody will read. That is
// invisible in output, since those records would never have been delivered anyway.
func (h *recordHandler) Enabled(_ context.Context, level slog.Level) bool {
	if h.pipeline.stopped() {
		return false
	}
	number := pythonLevel(level)
	return number >= h.pipeline.cfg.Level && level >= h.level
}

// Handle asks whether the pipeline is still open before reading anything of the
// record, and again after the clock - before the timestamp is handed on and before
// any attribute is rendered - so a stop that arrives while a caller is waiting on
// a callback costs nothing further. A record that arrives during shutdown therefore
// reads no clock, no thread id and no LogValuer.
func (h *recordHandler) Handle(_ context.Context, record slog.Record) error {
	if h.pipeline.stopped() {
		return nil
	}
	seconds := clockSeconds(record.Time)
	if record.Time.IsZero() {
		seconds = h.pipeline.cfg.Now()
	}
	// Asking whether the pipeline is still open a second time, here rather than
	// only inside LogAt, is what keeps the rest of this method from being spent on
	// a record the stop already refused: building the text resolves the record's
	// own LogValuers, which is a question asked of caller-owned data. A clock that
	// blocked long enough for a shutdown to finish is the interleaving that shows
	// it (TestNothingIsAskedOfARecordOnceTheStopWins).
	if h.pipeline.stopped() {
		return nil
	}
	h.pipeline.LogAt(pythonLevel(record.Level), seconds, h.text(record))
	return nil
}

// text joins the message and the attribute pairs; Python has no equivalent step,
// so it exists purely for Go-side records.
func (h *recordHandler) text(record slog.Record) string {
	if record.NumAttrs() == 0 && len(h.attrs) == 0 {
		return record.Message
	}
	builder := strings.Builder{}
	builder.WriteString(record.Message)
	for _, bound := range h.attrs {
		appendScopedAttr(&builder, bound.group, bound.attr)
	}
	record.Attrs(func(attr slog.Attr) bool {
		appendScopedAttr(&builder, h.group, attr)
		return true
	})
	return builder.String()
}

// appendScopedAttr writes one pair into the line. Which attributes appear, and in
// what order, follows what slog.Handler documents for itself - "If an Attr's key
// and value are both the zero value, ignore the Attr", "If a group's key is
// empty, inline the group's Attrs", "If a group has no Attrs (even if it has a
// non-empty key), ignore it" - and the names carry the prefix of the group that
// was open when the attribute was attached. How a name or a value is spelled is
// the port's own rule, applied to both alike: nothing in the reference app
// produces such pairs, because Python interpolates its values into the message
// text instead. A name goes through the same quoting as its value because it can
// hold exactly what breaks a field - a space, an "=", a newline - and a raw one
// would either merge two pairs or push the record onto another physical line.
func appendScopedAttr(builder *strings.Builder, group string, attr slog.Attr) {
	attr.Value = resolveValue(attr.Value)
	if attr.Equal(slog.Attr{}) {
		return
	}
	if attr.Value.Kind() == slog.KindGroup {
		members := attr.Value.Group()
		if !groupHasContent(members) {
			return
		}
		if attr.Key == "" {
			// No name to scope them under: write them where this attribute was.
			for _, member := range members {
				appendScopedAttr(builder, group, member)
			}
			return
		}
		builder.WriteString(" ")
		appendName(builder, group, attr.Key)
		builder.WriteString("={")
		// The braces are the scope here, so members are not prefixed with this
		// attribute's own name again.
		for _, member := range members {
			appendScopedAttr(builder, "", member)
		}
		builder.WriteString(" }")
		return
	}
	builder.WriteString(" ")
	appendName(builder, group, attr.Key)
	builder.WriteString("=")
	appendValue(builder, attr.Value)
}

// appendName writes a name segment by segment: only what needs quoting is quoted,
// so the dot separating a group from its member stays visible. An empty key is
// written as "" rather than nothing, which would make the pair read as absent.
func appendName(builder *strings.Builder, group, key string) {
	if group != "" {
		appendToken(builder, group)
		builder.WriteString(".")
	}
	appendToken(builder, key)
}

// groupHasContent answers whether anything inside a group would be written: a
// group whose every member is itself dropped must not leave empty braces on the
// line, however many members it nominally had. Members are resolved first, since
// one may only answer after resolving to find it has nothing.
func groupHasContent(members []slog.Attr) bool {
	for _, member := range members {
		member.Value = resolveValue(member.Value)
		if member.Equal(slog.Attr{}) {
			continue
		}
		if member.Value.Kind() == slog.KindGroup {
			if groupHasContent(member.Value.Group()) {
				return true
			}
			continue
		}
		return true
	}
	return false
}

// appendValue writes a resolved non-group value so the line stays parseable:
// plain scalars raw, anything that could be read as a separator or would vanish
// (the empty string) quoted. Groups are the attribute above's business.
func appendValue(builder *strings.Builder, value slog.Value) {
	switch value.Kind() {
	case slog.KindString:
		appendToken(builder, value.String())
	case slog.KindInt64:
		builder.WriteString(strconv.FormatInt(value.Int64(), 10))
	case slog.KindUint64:
		builder.WriteString(strconv.FormatUint(value.Uint64(), 10))
	case slog.KindFloat64:
		builder.WriteString(strconv.FormatFloat(value.Float64(), 'g', -1, 64))
	case slog.KindBool:
		builder.WriteString(strconv.FormatBool(value.Bool()))
	case slog.KindDuration:
		appendToken(builder, value.Duration().String())
	case slog.KindTime:
		appendToken(builder, value.Time().Format(time.RFC3339Nano))
	default:
		any := value.Any()
		if text, ok := any.(string); ok {
			appendToken(builder, text)
		} else {
			appendToken(builder, fmt.Sprint(any))
		}
	}
}

// appendToken writes text raw when a reader can take it as one field, quoted
// otherwise. An empty value becomes "", which keeps the pair visible: leaving it
// bare would read as if the attribute were absent.
func appendToken(builder *strings.Builder, text string) {
	if tokenNeedsQuotes(text) {
		builder.WriteString(strconv.Quote(text))
		return
	}
	builder.WriteString(text)
}

func tokenNeedsQuotes(text string) bool {
	if text == "" {
		return true
	}
	for _, char := range []byte(text) {
		if char <= ' ' || char == '"' || char == '=' || char == '\\' || char == '{' || char == '}' {
			return true
		}
	}
	return false
}

// WithAttrs binds attributes to the handler. slog's contract fixes them here -
// "The added attributes ... are resolved at the time of the call" - so a value
// whose answer changes later must not change lines written afterwards. Resolving
// at render time instead would let one logger.With quietly pick up a new value.
func (h *recordHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := &recordHandler{pipeline: h.pipeline, level: h.level, group: h.group}
	next.attrs = append([]scopedAttr{}, h.attrs...)
	for _, attr := range attrs {
		next.attrs = append(next.attrs, scopedAttr{group: h.group, attr: resolveAttr(attr)})
	}
	return next
}

// resolveAttr replaces every LogValuer inside an attribute - including members of
// a group value - with the value it answers now. An already plain value is
// returned untouched, so nothing a caller passed as a literal is rewritten.
func resolveAttr(attr slog.Attr) slog.Attr {
	attr.Value = resolveValue(attr.Value)
	return attr
}

func resolveValue(value slog.Value) slog.Value {
	value = value.Resolve()
	if value.Kind() != slog.KindGroup {
		return value
	}
	members := value.Group()
	resolved := make([]slog.Attr, len(members))
	for index, member := range members {
		resolved[index] = resolveAttr(member)
	}
	return slog.GroupValue(resolved...)
}

func (h *recordHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := &recordHandler{
		pipeline: h.pipeline,
		level:    h.level,
		attrs:    append([]scopedAttr{}, h.attrs...),
	}
	if h.group == "" {
		next.group = name
	} else {
		next.group = h.group + "." + name
	}
	return next
}

// NowSeconds is the clock a caller uses to build a timestamp comparable with a
// Python-created record's `created`: epoch seconds as a float64.
func NowSeconds() float64 { return clockSeconds(time.Now()) }
