// kirika: private analytics from HTTP access logs
//
// Copyright (C) 2026 Javier Beaumont <noreply@javier.beaumont.eus>
//
// This file is part of kirika.
//
// kirika is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// kirika is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with kirika. If not, see <https://www.gnu.org/licenses/>.

//go:build unit

package kvstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

// A day key gives its host and day, whether the host is empty or its length takes one byte of the key or two, even two
// it does not need. A key of another shape or with a day that does not exist is refused.
func TestSplitDay(t *testing.T) {
	when := base.AddDate(0, 1, 2)
	date := when.Format("20060102")
	long := strings.Repeat("h", 200)

	for length, host := range map[string]string{"\x00": "", "\x01": "h", "\x81\x00": "h", "\xc8\x01": long} {
		name, day, ok := splitDay([]byte(length + host + date))
		if want := when.Format("2006-01-02"); !ok || name != host || day != want {
			t.Errorf("splitDay of length %x and %.10q... = %.10q..., %q, %v; want %q", length, host, name, day, ok,
				want)
		}
	}

	for name, rest := range map[string][]byte{
		"cut length":     bytes.Repeat([]byte{0x80}, 8),
		"wrapped length": binary.AppendUvarint(nil, math.MaxUint64-7),
		"short length":   []byte("\x01hh" + date),
		"long length":    []byte("\x02h" + date),
		"long date":      []byte("\x01h" + date + "0"),
		"letter in date": []byte("\x01h" + date[:7] + "x"),
		"month 13":       []byte("\x01h" + date[:4] + "13" + date[6:]),
	} {
		if _, _, ok := splitDay(rest); ok {
			t.Errorf("%s %q: split", name, rest)
		}
	}
}

// A period is a year, a month or a day, returned without its dashes. Anything else is refused, and so is a filter with
// an unknown value.
func TestChecked(t *testing.T) {
	for period, want := range map[string]string{"2000": "2000", "2000-01": "200001", "2000-01-01": "20000101"} {
		if got, err := checked(period, Filter{}); got != want || err != nil {
			t.Errorf("checked(%q) = %q, %v; want %q", period, got, err, want)
		}
	}

	for _, period := range []string{
		"", "00", "200001", "2000/01", "20-00", "abcd", "2000-1", "2000-13", "2000-01-32", " 2000",
	} {
		if _, err := checked(period, Filter{}); !errors.Is(err, errBadPeriod) {
			t.Errorf("checked(%q): err = %v, want errBadPeriod", period, err)
		}
	}

	if _, err := checked("2000", Filter{Kind: FileKind + 1}); !errors.Is(err, errBadFilter) {
		t.Errorf("checked with an unknown kind: err = %v, want errBadFilter", err)
	}
}

// A year has its twelve months, and a month or a day only its own.
func TestMonths(t *testing.T) {
	var year []string
	for m := range 12 {
		year = append(year, base.AddDate(0, m, 0).Format("200601"))
	}

	for date, want := range map[string][]string{"2000": year, "200001": {"200001"}, "20000101": {"200001"}} {
		if got := months(date); !reflect.DeepEqual(got, want) {
			t.Errorf("months(%q) = %v, want %v", date, got, want)
		}
	}
}

// The end of a prefix is the least key above every key that starts with it, and the prefix stays as it was.
func TestPrefixEnd(t *testing.T) {
	for prefix, want := range map[string]string{"a": "b", "ab": "ac", "a\xff": "b", "a\xff\xff": "b"} {
		in := []byte(prefix)
		if got := string(prefixEnd(in)); got != want || string(in) != prefix {
			t.Errorf("prefixEnd(%q) = %q and the prefix %q; want %q and the prefix unchanged", prefix, got, in, want)
		}
	}
}

// Totals refuses a period that is not a year, a month or a day and a filter with an unknown value, and panics outside a
// View.
func TestTotalsRefuses(t *testing.T) {
	snapshot := &Snapshot{}

	if _, err := snapshot.Totals("h", "2000-13", Filter{}); !errors.Is(err, errBadPeriod) {
		t.Errorf("Totals of the month 13: err = %v, want errBadPeriod", err)
	}

	if _, err := snapshot.Totals("h", "2000", Filter{Kind: FileKind + 1}); !errors.Is(err, errBadFilter) {
		t.Errorf("Totals with an unknown kind: err = %v, want errBadFilter", err)
	}

	if got := panicOf(func() { _, _ = snapshot.Totals("h", "2000", Filter{}) }); got != outsideView {
		t.Errorf("Totals outside a View panicked with %q, want %q", got, outsideView)
	}
}

// Series refuses a period that is not a year, a month or a day, a filter with an unknown value and an unknown step, the
// zero value included, and panics outside a View.
func TestSeriesRefuses(t *testing.T) {
	snapshot := &Snapshot{}

	if _, err := snapshot.Series("h", Days, "2000-13", Filter{}); !errors.Is(err, errBadPeriod) {
		t.Errorf("Series of the month 13: err = %v, want errBadPeriod", err)
	}

	if _, err := snapshot.Series("h", Days, "2000", Filter{Kind: FileKind + 1}); !errors.Is(err, errBadFilter) {
		t.Errorf("Series with an unknown kind: err = %v, want errBadFilter", err)
	}

	for _, step := range []Step{0, math.MaxUint8} {
		if _, err := snapshot.Series("h", step, "2000", Filter{}); !errors.Is(err, errBadStep) {
			t.Errorf("Series with step %d: err = %v, want errBadStep", step, err)
		}
	}

	if got := panicOf(func() { _, _ = snapshot.Series("h", Days, "2000", Filter{}) }); got != outsideView {
		t.Errorf("Series outside a View panicked with %q, want %q", got, outsideView)
	}
}

// Hosts panics outside a View.
func TestHostsPanics(t *testing.T) {
	snapshot := &Snapshot{}

	if got := panicOf(func() { _, _ = snapshot.Hosts() }); got != outsideView {
		t.Errorf("Hosts outside a View panicked with %q, want %q", got, outsideView)
	}
}
