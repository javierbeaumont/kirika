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
	"testing"
)

// Sinking a month puts it under the least of its children until neither is on a lesser value, and leaves an empty heap
// as it is.
func TestSink(t *testing.T) {
	for _, tc := range []struct{ name, heap, want string }{
		{"no month", "", ""},
		{"one month", "a", "a"},
		{"only a left child, lesser", "ba", "ab"},
		{"the right child the least", "cba", "abc"},
		{"the left child the least", "cab", "acb"},
		{"equal children", "baa", "aba"},
		{"already the least", "abc", "abc"},
		{"two levels down", "zbcdefg", "bdczefg"},
		{"down to a level with one child", "zbcd", "bdcz"},
	} {
		var heap []*monthCursor
		for _, value := range tc.heap {
			heap = append(heap, &monthCursor{value: []byte(string(value))})
		}

		sink(heap, 0)

		got := ""
		for _, month := range heap {
			got += string(month.value)
		}

		if got != tc.want {
			t.Errorf("%s: %q sunk = %q, want %q", tc.name, tc.heap, got, tc.want)
		}
	}
}

// Of the months on the same value, the first is that of the host asked first.
func TestSinkHosts(t *testing.T) {
	var heap []*monthCursor
	for _, host := range []int{2, 1, 0} {
		heap = append(heap, &monthCursor{host: host, value: []byte("a")})
	}

	sink(heap, 0)

	if heap[0].host != 0 || heap[1].host != 1 || heap[2].host != 2 {
		t.Errorf("the hosts 2, 1, 0 sunk = %d, %d, %d, want 0, 1, 2", heap[0].host, heap[1].host, heap[2].host)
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
