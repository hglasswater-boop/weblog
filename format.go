package weblog

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

// jstZone is the fixed +09:00 zone web.py builds with
// `timezone(timedelta(hours=9), name='JST')`. No daylight saving applies, so a
// fixed offset reproduces JSTFormatter.formatTime exactly.
var jstZone = time.FixedZone("JST", jstOffsetSecs)

// clockSeconds is time.time() for a Go process: epoch seconds as a float64. The
// value keeps CPython's own precision (about 1.7e-7 s near today's epoch), and
// the rounding below therefore behaves like a record.created from Python.
func clockSeconds(now time.Time) float64 {
	return float64(now.Unix()) + float64(now.Nanosecond())*1e-9
}

// maxConvertibleSeconds bounds the float -> microsecond arithmetic: beyond it
// the multiplication would wrap, so it is refused like
// "timestamp out of range for platform time_t".
const maxConvertibleSeconds = int64(math.MaxInt64 / 1_000_000)

// jstTime converts a float record.created into the wall-clock instant
// JSTFormatter formats, using CPython's own conversion rules:
//
//   - the value is split with modf(), i.e. truncated toward zero;
//   - the fractional part is rounded to microseconds by round(), which rounds
//     half to even - measured on the production 3.11.9 and 3.12.10 alike, see
//     the exact-micro-tie cases in testdata/golden/web-log-*.json;
//   - a rounded fraction of a full second carries into the seconds, exactly as
//     the "…41,000" line the fixture records for 1765000000.9999995.
//
// The result is normalised so microseconds always land in [0, 1e6): Python's
// negative timestamps (…59,999 for -0.000001) need that floor behaviour.
//
// Deviation worth stating, because Python's answer at the extremes belongs to
// the host it runs on. On the app host's own 3.11.9 (Windows CRT) the reference
// expression refuses with OSError [Errno 22] every value whose JST local date
// falls before 1970, and also the year 1 and year 9999 values, although datetime
// itself holds them; float(2**63) raises OverflowError "timestamp out of range
// for platform time_t". The glibc build production runs inside answers those
// same values and only stops past its own bound -
// evidence/probes/probe_formatter_at_year_bounds.py records '1-01-01 10:46:40' for
// year 1 and '9999-01-01 12:00:00' for January of year 9999 there, OSError
// [Errno 75] for 1e18, and OverflowError "date value out of range" for
// December 31 of year 9999 once the +09:00 shift passes into year 10000. This
// port follows that second set: it refuses only what cannot be represented at
// all - a shifted year outside 1..9999, NaN, infinities and values past int64
// microseconds - since no run's clock comes near either bound. Every extreme the
// fixtures do hold is refused on both hosts, and only that refusal, never its
// wording, is compared.
func jstTime(seconds float64) (time.Time, error) {
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return time.Time{}, fmt.Errorf("timestamp %v is not a finite number", seconds)
	}
	whole := math.Trunc(seconds)
	if math.Abs(whole) > float64(maxConvertibleSeconds) {
		return time.Time{}, fmt.Errorf("timestamp %v is out of range for microseconds", seconds)
	}
	micros := int64(math.RoundToEven((seconds - whole) * 1_000_000))
	// The split stays in integers from here: a float64 cannot hold the
	// microsecond count of even an ordinary timestamp exactly (2.5e17 at the
	// year-9999 boundary), and a rounded value would shift a millisecond.
	count := int64(whole)*1_000_000 + micros
	epoch := floorDiv(count, 1_000_000)
	// residue is in microseconds; time.Unix takes nanoseconds, so it is scaled
	// here rather than anywhere the digits are read.
	residue := count - epoch*1_000_000
	when := time.Unix(epoch, residue*1_000).In(jstZone)
	if year := when.Year(); year < minPythonYear || year > maxPythonYear {
		return time.Time{}, fmt.Errorf("timestamp %v falls outside the representable year range", seconds)
	}
	return when, nil
}

// floorDiv is Python's // on ints: rounding toward negative infinity.
func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor != 0 && (value < 0) != (divisor < 0) {
		quotient--
	}
	return quotient
}

// Line renders one log line exactly as JSTFormatter("%(asctime)s - %(levelname)s
// - %(thread_short)s - %(message)s") does. asctime is strftime('%Y-%m-%d
// %H:%M:%S,%f')[:-3], i.e. the date, a comma and three millisecond digits;
// levelname is logging's spelling, including "Level 5" for anything unnamed.
// A message keeps its embedded newlines: Python writes them through raw, so a
// multi-line record occupies several lines of the log file.
func Line(levelNo int, created float64, threadID uint64, message string) (string, error) {
	when, err := jstTime(created)
	if err != nil {
		return "", err
	}
	return stampFor(when) + " - " + levelName(levelNo) + " - " + shortThreadID(threadID) + " - " + message, nil
}

// stampFor is the asctime field. The year is written as its own decimal rather
// than through Go's padded "2006" layout because the C library inside the
// production container does not pad it: measured on the gate host's glibc with
// evidence/probes/probe_year_digits_split.py, `datetime(999, 1, 1, tzinfo=JST)`
// formats as '999-01-01' and year 1 as '1-01-01', while Go would say
// '0999-01-01'. Every four-digit year - any real run - is identical either way.
// Windows is not a comparison for these digits at all: its CRT strftime refuses
// any local date before 1970 outright (OSError [Errno 22] on the app host's
// 3.11.9 and here), which is the platform cutoff stated above, not a rule about
// how years are spelled.
func stampFor(when time.Time) string {
	return strconv.Itoa(when.Year()) +
		when.Format(pythonTimeTail) + "," + padTo3(when.Nanosecond()/1_000_000)
}

func padTo3(value int) string {
	text := fmt.Sprintf("%d", value)
	for len(text) < 3 {
		text = "0" + text
	}
	return text
}
