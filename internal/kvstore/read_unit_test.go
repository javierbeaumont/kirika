// kirika: private analytics from HTTP access logs
//
// Copyright (C) 2026 Javier Beaumont <javierbeaumont@users.noreply.github.com>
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

// A day key gives its host and day, whether the host's length takes one byte of it or two. A key of another shape or
// with a day that does not exist is refused.
func TestSplitDay(t *testing.T) {
	prefixLen := len(encKey(tagDay))
	when := base.AddDate(0, 1, 2)
	date := when.Format("20060102")

	for _, host := range []string{"h", strings.Repeat("h", 200)} {
		name, day, ok := splitDay(timeKey(tagDay, host, date)[prefixLen:])
		if want := when.Format("2006-01-02"); !ok || name != host || day != want {
			t.Errorf("splitDay of %.10q... = %.10q..., %q, %v; want %q", host, name, day, ok, want)
		}
	}

	good := timeKey(tagDay, "h", date)[prefixLen:]

	for name, rest := range map[string][]byte{
		"cut length":     bytes.Repeat([]byte{0x80}, 8),
		"wrapped length": binary.AppendUvarint(nil, math.MaxUint64-7),
		"long date":      append(bytes.Clone(good), '0'),
		"letter in date": timeKey(tagDay, "h", date[:7]+"x")[prefixLen:],
		"month 13":       timeKey(tagDay, "h", date[:4]+"13"+date[6:])[prefixLen:],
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

// Each read refuses a period that is not a year, a month or a day.
func TestBadPeriod(t *testing.T) {
	snapshot := &Snapshot{}
	period := "2000-13"

	if _, err := snapshot.Totals("h", period, Filter{}); !errors.Is(err, errBadPeriod) {
		t.Errorf("Totals(%q): err = %v, want errBadPeriod", period, err)
	}

	if _, err := snapshot.Series("h", Days, period, Filter{}); !errors.Is(err, errBadPeriod) {
		t.Errorf("Series(%q): err = %v, want errBadPeriod", period, err)
	}

	if err := snapshot.Breakdown("h", period, Filter{}, discard, URLs); !errors.Is(err, errBadPeriod) {
		t.Errorf("Breakdown(%q): err = %v, want errBadPeriod", period, err)
	}
}

func TestBadFilter(t *testing.T) {
	snapshot := &Snapshot{}
	bad := Filter{Kind: FileKind + 1}

	if _, err := snapshot.Totals("h", "2000", bad); !errors.Is(err, errBadFilter) {
		t.Errorf("Totals: err = %v, want errBadFilter", err)
	}

	if _, err := snapshot.Series("h", Days, "2000", bad); !errors.Is(err, errBadFilter) {
		t.Errorf("Series: err = %v, want errBadFilter", err)
	}

	if err := snapshot.Breakdown("h", "2000", bad, discard, URLs); !errors.Is(err, errBadFilter) {
		t.Errorf("Breakdown: err = %v, want errBadFilter", err)
	}
}

// Series refuses an unknown step, the zero value included.
func TestBadStep(t *testing.T) {
	snapshot := &Snapshot{}

	for _, step := range []Step{0, math.MaxUint8} {
		if _, err := snapshot.Series("h", step, "2000", Filter{}); !errors.Is(err, errBadStep) {
			t.Errorf("Series with step %d: err = %v, want errBadStep", step, err)
		}
	}
}
