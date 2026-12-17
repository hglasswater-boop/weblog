package weblog

import (
	"strings"
	"testing"
)

// TestEarlyYearsCarryOnlyTheirOwnDigits holds the asctime field to what glibc's
// strftime produces inside the production container, measured on the gate host by
// evidence/probes/probe_year_digits_split.py: an aware datetime of year 999 formats as
// '999-01-01 12:00:00' and year 1 as '1-01-01 12:00:00'. Go's "2006" layout
// pads both to four digits, so the year is written separately. The seconds below
// are those datetimes' own .timestamp() values, copied from the measurement.
//
// A four-digit year keeps the ordinary spelling, which is what every real run
// uses; the last case is there to show the change reaches nothing else.
func TestEarlyYearsCarryOnlyTheirOwnDigits(t *testing.T) {
	cases := []struct {
		name    string
		seconds float64
		want    string
	}{
		{"year-nine-ninety-nine", -30641749200, "999-01-01 12:00:00,000"},
		{"year-one", -62135586000, "1-01-01 12:00:00,000"},
		{"year-one-thousand", -30610213200, "1000-01-01 12:00:00,000"},
		{"year-eighteen-ninety-nine", -2240514000, "1899-01-01 12:00:00,000"},
		{"present-day", 1765000000, "2025-12-06 14:46:40,000"},
	}
	for _, test := range cases {
		line, err := Line(LevelInfo, test.seconds, 1, "early year")
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		stamp := strings.SplitN(line, " - ", 2)[0]
		if stamp != test.want {
			t.Errorf("%s: asctime %q, want %q", test.name, stamp, test.want)
		}
	}
}
