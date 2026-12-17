// Package weblog ports web.py's logging configuration: the JST line format, the
// WindowsRotatingFileHandler that survives a locked log file, and the queue +
// handler fan-out setup_logging builds behind a QueueHandler.
//
// The reference runtime is CPython 3.11 (Dockerfile `python:3.11-slim`, app-host
// venv 3.11.9): rotation and float-timestamp rules were taken from that, and
// the fixtures under testdata/golden/web-log-*.json were produced by it.
package weblog

import (
	"log/slog"
	"strconv"
)

// Python logging levels. These are the numbers a LogRecord carries, and the only
// thresholds the ported code compares against; slog.Level values are mapped here
// so the log file keeps Python's spelling and numbers.
const (
	LevelNotSet    = 0
	LevelDebug     = 10
	LevelInfo      = 20
	LevelWarning   = 30
	LevelError     = 40
	LevelCritical  = 50
	pythonModulus  = 1_000_000
	minPythonYear  = 1
	maxPythonYear  = 9999
	jstOffsetSecs  = 9 * 3600
	pythonTimeTail = "-01-02 15:04:05" // what follows the year, written separately
)

// levelNames mirrors logging._levelToName: the five named levels, and anything
// else spelled "Level %d" the way getLevelName() does.
var levelNames = map[int]string{
	LevelNotSet:   "NOTSET",
	LevelDebug:    "DEBUG",
	LevelInfo:     "INFO",
	LevelWarning:  "WARNING",
	LevelError:    "ERROR",
	LevelCritical: "CRITICAL",
}

func levelName(level int) string {
	if name, ok := levelNames[level]; ok {
		return name
	}
	return "Level " + strconv.Itoa(level)
}

// pythonLevel is the LogRecord.levelno a slog record becomes. Python's app
// code only logs at DEBUG/INFO/WARNING/ERROR; a custom Go level falls onto the
// nearest threshold below it rather than inventing a number of its own. There
// is no CRITICAL producer in slog (documented deviation), so nothing reaches 50
// unless the caller goes through Log with an explicit level number.
func pythonLevel(level slog.Level) int {
	switch {
	case level >= slog.LevelError:
		return LevelError
	case level >= slog.LevelWarn:
		return LevelWarning
	case level >= slog.LevelInfo:
		return LevelInfo
	default:
		return LevelDebug
	}
}

// shortThreadID is `record.thread % 1_000_000` formatted `%06d`: the compact
// thread tag JSTFormatter writes into every line. Python's thread identifiers
// are unbounded ints; this takes the same modulo and pads the same way.
func shortThreadID(thread uint64) string {
	return padTo6(strconv.FormatUint(thread%pythonModulus, 10))
}

func padTo6(text string) string {
	for len(text) < 6 {
		text = "0" + text
	}
	return text
}
