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

package query

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// Hits, kilobytes and pages are divided by the visits, and visits by the unique visitors. A ratio is null when either
// of its counters does not apply, when it would divide by 0 or under any status but correct.
func TestRatios(t *testing.T) {
	counters := func(bandwidth, hits int64, pages, visits, unique *int64) TimeCounters {
		return TimeCounters{
			Bandwidth: bandwidth, Hits: hits, Pages: pages, Visits: visits, UniqueVisitors: unique,
		}
	}

	number := func(value int64) *int64 { return &value }

	for _, tc := range []struct {
		status   kvstore.Status
		counters TimeCounters
		want     string
	}{
		{
			kvstore.Correct, counters(5120, 9, number(7), number(4), number(3)),
			`{"hits_per_visit":2.25,"kilobytes_per_visit":1.25,"pages_per_visit":1.75,` +
				`"visits_per_unique_visitor":1.33}`,
		},
		{
			kvstore.Correct, counters(5120, 9, number(7), number(4), nil),
			`{"hits_per_visit":2.25,"kilobytes_per_visit":1.25,"pages_per_visit":1.75,` +
				`"visits_per_unique_visitor":null}`,
		},
		{
			kvstore.Correct, counters(5120, 9, number(7), nil, number(3)),
			`{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
				`"visits_per_unique_visitor":null}`,
		},
		{
			kvstore.Correct, counters(5120, 9, nil, nil, nil),
			`{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
				`"visits_per_unique_visitor":null}`,
		},
		{
			kvstore.Correct, counters(5120, 9, number(7), number(0), number(3)),
			`{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
				`"visits_per_unique_visitor":0}`,
		},
		{
			kvstore.Correct, counters(0, 0, number(0), number(0), number(0)),
			`{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
				`"visits_per_unique_visitor":null}`,
		},
		{
			kvstore.Errors, counters(5120, 9, number(7), number(4), number(3)),
			`{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
				`"visits_per_unique_visitor":null}`,
		},
		{
			kvstore.AllStatuses, counters(5120, 9, number(7), number(4), number(3)),
			`{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
				`"visits_per_unique_visitor":null}`,
		},
	} {
		totals, err := json.Marshal(tc.counters)
		if err != nil {
			t.Fatal(err)
		}

		got, err := json.Marshal(Filter{Status: tc.status}.ratios(tc.counters))
		if err != nil || string(got) != tc.want {
			t.Errorf("the ratios of %s under the status %d are %s, %v, want %s", totals, tc.status, got, err, tc.want)
		}
	}
}

// A ratio is truncated without losing the hundredth that floating point would, and no counter overflows it.
func TestRatio(t *testing.T) {
	for _, tc := range []struct {
		counter, divisor, unit int64
		want                   string
	}{
		{0, 5, 1, "0"},
		{2, 3, 1, "0.66"},
		{199, 100, 1, "1.99"},
		{1999, 1000, 1, "1.99"},
		{115, 100, 1, "1.15"},
		{435, 100, 1, "4.35"},
		{1023, 1, 1024, "0.99"},
		{1024, 1, 1024, "1"},
		{math.MaxInt64, 1024, 1024, "8796093022207.99"},
		{math.MaxInt64, math.MaxInt64, 1024, "0"},
		{math.MaxInt64, 1, 1, "9223372036854776000"},
	} {
		got, err := json.Marshal(ratio(&tc.counter, &tc.divisor, tc.unit))
		if err != nil || string(got) != tc.want {
			t.Errorf("%d in units of %d for each of %d is %s, %v, want %s", tc.counter, tc.unit, tc.divisor, got, err,
				tc.want)
		}
	}
}
