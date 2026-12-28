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
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
)

// A merge gives the values of its months in order, whatever the number of months, the order they come in and how soon
// each ends.
func TestMonthMerge(t *testing.T) {
	for _, months := range [][]string{
		{},
		{"abc"},
		{"abc", "def"},
		{"def", "abc"},
		{"a", "bcdef"},
		{"bcdef", "a"},
		{"adg", "beh", "cfi"},
		{"cfi", "beh", "adg"},
		{"abc", "abc", "abc"},
		{"e", "d", "c", "b", "a"},
		{"ag", "bf", "ce", "d", "a", "bcdefg"},
		{"g", "ag", "f", "bf", "e", "ce", "d"},
		{"a", "b", "c", "d", "e", "f", "g", "abcdefgh"},
	} {
		var found []*monthCursor
		for _, values := range months {
			found = append(found, &monthCursor{value: []byte(values)[:1], prefix: []byte(values)[1:]})
		}

		want := strings.Split(strings.Join(months, ""), "")
		slices.Sort(want)

		var got []string

		merge := newMonthMerge(found)
		for len(merge) > 0 && !merge[0].ended && len(got) <= len(want) {
			month := merge[0]
			got = append(got, string(month.value))

			if month.ended = len(month.prefix) == 0; !month.ended {
				month.value, month.prefix = month.prefix[:1], month.prefix[1:]
			}

			merge.play(month)
		}

		if !slices.Equal(got, want) {
			t.Errorf("%q merged = %q, want %q", months, got, want)
		}
	}
}

// Months on the same value come in the order their hosts were asked in.
func TestMonthMergeHosts(t *testing.T) {
	var months []*monthCursor
	for _, host := range []int{2, 0, 3, 1} {
		months = append(months, &monthCursor{host: host, value: []byte("a")})
	}

	merge := newMonthMerge(months)
	for host := range months {
		month := merge[0]
		if month.host != host {
			t.Fatalf("month %d merged is of host %d, want %d", host, month.host, host)
		}

		month.ended = true
		merge.play(month)
	}
}

// Breakdown refuses an unknown dimension, the zero value included, even after a known one or with a bad period, and a
// call with none. It also refuses a day, a period that is not a year, a month or a day and a filter with an unknown
// value, and panics outside a View.
func TestBreakdownRefuses(t *testing.T) {
	hosts, snapshot := []string{"h"}, &Snapshot{}

	for _, dimension := range []Dimension{0, math.MaxUint8} {
		for _, dimensions := range [][]Dimension{{dimension}, {URLs, dimension}} {
			err := snapshot.Breakdown(hosts, "2000", Filter{}, discard, dimensions...)
			if !errors.Is(err, errBadDimension) {
				t.Errorf("Breakdown of dimensions %d: err = %v, want errBadDimension", dimensions, err)
			}
		}
	}

	if err := snapshot.Breakdown(hosts, "2000-13", Filter{}, discard, 0); !errors.Is(err, errBadDimension) {
		t.Errorf("Breakdown of an unknown dimension and a bad period: err = %v, want errBadDimension", err)
	}

	if err := snapshot.Breakdown(hosts, "2000", Filter{}, discard); !errors.Is(err, errNoDimension) {
		t.Errorf("Breakdown of no dimension: err = %v, want errNoDimension", err)
	}

	if err := snapshot.Breakdown(hosts, "2000-01-01", Filter{}, discard, URLs); !errors.Is(err, errDayBreakdown) {
		t.Errorf("Breakdown of a day: err = %v, want errDayBreakdown", err)
	}

	if err := snapshot.Breakdown(hosts, "2000-13", Filter{}, discard, URLs); !errors.Is(err, errBadPeriod) {
		t.Errorf("Breakdown of the month 13: err = %v, want errBadPeriod", err)
	}

	err := snapshot.Breakdown(hosts, "2000", Filter{Kind: FileKind + 1}, discard, URLs)
	if !errors.Is(err, errBadFilter) {
		t.Errorf("Breakdown with an unknown kind: err = %v, want errBadFilter", err)
	}

	got := panicOf(func() { _ = snapshot.Breakdown(hosts, "2000", Filter{}, discard, URLs) })
	if got != outsideView {
		t.Errorf("Breakdown outside a View panicked with %q, want %q", got, outsideView)
	}
}
