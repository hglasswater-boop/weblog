package weblog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// Destination is one of the handlers setup_logging hangs behind the queue. Filter
// is logging.Filter's contract - it sees the record's level and its message, and
// False drops the record - matching Handler.handle, which filters then emits.
// Write receives a formatted line without its terminator, exactly like emit()
// sees it; Close is the shutdown QueueListener.stop reaches before exiting.
//
// There is deliberately no threshold field. QueueListener is built as
// `QueueListener(log_queue, *handlers)` with no keyword, and
// `respect_handler_level` defaults to False - read from that signature on the app
// host's 3.11.9 and the gate host's 3.12.3 alike, and confirmed by feeding INFO
// through a listener whose handler level is ERROR
// (evidence/probes/probe_queue_listener_levels.py: the record arrived).
// Handler.level is consulted only by Logger.callHandlers, which in web.py stops
// at the QueueHandler. So file_handler.setLevel(logging.INFO) changes nothing
// about delivery - the root logger already refuses anything below INFO - while
// what keeps lower records out of errors.log is the MinLevelFilter attached
// there, ported as MinLevelFilter below.
type Destination struct {
	Name   string
	Filter func(level int, message string) bool
	Write  func(line string) error
	Close  func() error
}

// MinLevelFilter is web.py's MinLevelFilter, `record.levelno >= self.level`: the
// rule that really does keep the error log free of lower records, precisely
// because the listener ignores the handler level sitting next to it.
func MinLevelFilter(level int) func(int, string) bool {
	return func(recordLevel int, _ string) bool { return recordLevel >= level }
}

// Config carries what setup_logging reads off app_config plus the two
// framework knobs Python hard-codes: root logger level INFO, and the stderr the
// handler errors print to.
type Config struct {
	Level        int
	Destinations []Destination
	Stderr       io.Writer
	Now          func() float64
	ThreadID     func() uint64
}

// queuedLine is one record as it crosses the queue: the rendered text, plus the
// level and message every destination's filter is allowed to read.
type queuedLine struct {
	level   int
	message string
	text    string
}

// Pipeline is web.py's logging configuration in Go: an unbounded queue
// (Queue(-1)) fed from any goroutine, drained by one worker that hands each
// record to every destination in registration order, applying only that
// destination's filter - the way QueueListener delivers with
// respect_handler_level left at its default of False.
//
// Deviations, both stated because they change what someone reading this code
// would expect:
//   - The line is rendered when it enters the queue rather than inside each
//     handler. A LogRecord's fields never change after creation, so no output
//     differs; only a rendering failure is reported once here instead of once
//     per handler.
//   - Close honours context cancellation. Python's listener.stop() joins without
//     a bound; here an expired context returns and the worker keeps draining on
//     its own, which is the "stopping means context cancellation" rule.
type Pipeline struct {
	cfg      Config
	mu       sync.Mutex
	ready    *sync.Cond
	queue    []queuedLine
	closed   bool
	closeErr error
	done     chan struct{}
	// noteMu keeps one diagnostic on the stream as one block. Nothing in Python
	// guarantees that and it needn't: CPython keeps a single write() call
	// contiguous (measured on both reference interpreters with
	// evidence/probes/probe_stderr_write_atomicity.py - 320 records from 16 threads all
	// arrived intact), yet logging's own reports go out through print(), which is
	// two write calls - the text and its terminator - and other threads were seen
	// to slip between them, 51 times in 320 reports on the app host's 3.11.9 and
	// 42 in 320 on the gate host's 3.12.3. An io.Writer here has no such promise
	// at all: the strings.Builder these tests otherwise use loses text outright. So
	// the port holds this lock and writes each report once, whole. It is taken
	// before mu - noteWhileRunning asks whether the pipeline is still open while
	// holding it - and nothing takes mu and then this lock, so a destination that
	// logs from inside its own write cannot meet either twice.
	noteMu sync.Mutex
}

// Start begins the drain worker. The root level defaults to INFO, the same
// threshold setup_logging sets on the root logger: nothing below it becomes a
// record at all, and that is the only level the port compares there - each
// destination decides for itself through its filter, as the listener delivers
// everything to every handler.
func Start(cfg Config) (*Pipeline, error) {
	if cfg.Level == 0 {
		cfg.Level = LevelInfo
	}
	if cfg.Stderr == nil {
		cfg.Stderr = os.Stderr
	}
	if cfg.Now == nil {
		cfg.Now = func() float64 { return clockSeconds(time.Now()) }
	}
	if cfg.ThreadID == nil {
		cfg.ThreadID = currentThreadID
	}
	for index := range cfg.Destinations {
		if cfg.Destinations[index].Write == nil {
			return nil, fmt.Errorf("destination %q has no writer", cfg.Destinations[index].Name)
		}
	}
	p := &Pipeline{cfg: cfg, done: make(chan struct{})}
	p.ready = sync.NewCond(&p.mu)
	go p.consume()
	return p, nil
}

// note writes a handler-style message to the configured stderr. One whole report
// per Write call, under its own lock: see Pipeline.noteMu. The drain worker uses
// this even while shutting down - those failures are about records already
// accepted, and Python's listener prints them during stop too.
func (p *Pipeline) note(text string) {
	if p.cfg.Stderr == nil {
		return
	}
	p.noteMu.Lock()
	defer p.noteMu.Unlock()
	p.writeNote(text)
}

// noteWhileRunning is for a failure of a record still on its way in, and reports
// only while records are wanted: a stop that won while the caller was reading the
// clock or waiting on a thread-id callback leaves nobody to read the line. Asking
// under the same lock the write takes closes that window - once Close has begun,
// no new report starts. Python draws no such conclusion: its QueueHandler.emit
// enqueues regardless and handleError prints whenever the format call failed, so a
// report can land after listener.stop() returned (evidence/probes/probe_queue_handler_after_stop.py
// shows the queue still holding what a stopped listener never read). A report
// already on the stream when the stop begins does finish, as it would there too.
func (p *Pipeline) noteWhileRunning(text string) {
	if p.cfg.Stderr == nil {
		return
	}
	p.noteMu.Lock()
	defer p.noteMu.Unlock()
	if p.stopped() {
		return
	}
	p.writeNote(text)
}

// writeNote puts one report on the stream; noteMu must be held.
func (p *Pipeline) writeNote(text string) {
	_, _ = io.WriteString(p.cfg.Stderr, text)
}

// Log is the logger.log(level, message) entry point: the record is rendered with
// the current time and the calling thread's id, then queued. Below the root
// level nothing happens, exactly like Python's isEnabledFor short-circuit - which
// also means the clock is never read for a record that will be dropped, since
// Logger.log asks isEnabledFor before makeRecord takes the time.
//
// After Close nothing happens either, and nothing is asked either: the clock, the
// thread id and the formatter are skipped, so a log call that arrives during
// shutdown can neither fail a clock callback nor print a rendering failure nobody
// will read. (Python behaves differently here in a way worth stating: its
// QueueHandler.emit enqueues regardless, and only the stopped listener leaves the
// record unread. The port stops earlier because Go shuts processes down by
// cancelling, and a diagnostic written after the stop signal would be noise.)
func (p *Pipeline) Log(level int, message string) {
	if level < p.cfg.Level || p.stopped() {
		return
	}
	p.LogAt(level, p.cfg.Now(), message)
}

// stopped reports whether Close has already begun. It answers before any of a
// record's inputs are read; the same flag is checked again under the lock when
// the line is queued, so a stop racing with a caller still wins.
func (p *Pipeline) stopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

// consume is QueueListener's loop. It takes everything pending, hands each record
// to every destination in order - applying only that destination's filter, since
// a listener left at respect_handler_level=False never asks a handler its level -
// and only exits after a closed queue has been emptied. The done channel closes
// once that drain and the destination shutdowns are finished, so Close learns
// about the failures too.
func (p *Pipeline) consume() {
	for {
		p.mu.Lock()
		for len(p.queue) == 0 && !p.closed {
			p.ready.Wait()
		}
		if len(p.queue) == 0 && p.closed {
			p.mu.Unlock()
			break
		}
		item := p.queue[0]
		// The consumed slot is cleared before reslicing: otherwise the message and
		// its rendered text stay reachable from the backing array after the queue
		// is empty - Python's Queue.get leaves nothing behind, so a backlog drained
		// once must not be held for the rest of the process' life. An emptied queue
		// is dropped rather than kept at whatever capacity growth reached.
		p.queue[0] = queuedLine{}
		p.queue = p.queue[1:]
		if len(p.queue) == 0 {
			p.queue = nil
		}
		p.mu.Unlock()

		for _, destination := range p.cfg.Destinations {
			if destination.Filter != nil && !destination.Filter(item.level, item.message) {
				continue
			}
			if err := destination.Write(item.text); err != nil {
				p.note("--- Logging error ---\n" + destination.Name + ": " + err.Error() + "\n")
			}
		}
	}
	var closing error
	for _, destination := range p.cfg.Destinations {
		if destination.Close == nil {
			continue
		}
		if err := destination.Close(); err != nil {
			closing = errors.Join(closing, fmt.Errorf("%s: %w", destination.Name, err))
		}
	}
	p.mu.Lock()
	p.closeErr = closing
	p.mu.Unlock()
	close(p.done)
}

// Close stops accepting records, drains what already entered the queue (the job
// QueueListener.stop does with its sentinel), closes every destination and
// reports any failure. The pipeline may be closed twice; the second call waits
// for the same shutdown.
func (p *Pipeline) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.ready.Broadcast()
	p.mu.Unlock()
	var err error
	select {
	case <-p.done:
	case <-ctx.Done():
		err = ctx.Err()
	}
	p.mu.Lock()
	closing := p.closeErr
	p.mu.Unlock()
	return errors.Join(err, closing)
}
