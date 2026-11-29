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

//go:build integration

package kvstore

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/logparse"
)

func breakdown(t *testing.T, db *DB, host string, dimension Dimension, period string, filter Filter) map[string]Counts {
	t.Helper()

	byValue, err := viewed(db, func(snapshot *Snapshot) (map[string]Counts, error) {
		byValue := map[string]Counts{}

		return byValue, snapshot.Breakdown(host, period, filter, func(value string, counts []Counts) {
			byValue[value] = counts[0]
		}, dimension)
	})
	if err != nil {
		t.Fatalf("Breakdown(%q, %q, %q, %+v): %v", host, dimensionTags[dimension], period, filter, err)
	}

	return byValue
}

// A year merges its months.
func TestBreakdownPeriods(t *testing.T) {
	db := openStore(t)
	flush(t, db,
		page("h", "/", 200, 1, at(1, 0)),
		page("h", "/", 200, 1, at(1, 0).AddDate(0, 5, 0)),
		page("h", "/", 200, 1, at(1, 0).AddDate(1, 0, 0)),
	)

	for period, hits := range map[string]int64{
		"2000":    2,
		"2000-01": 1,
		at(1, 0).AddDate(0, 1, 0).Format("2006-01"): 0,
	} {
		if got := breakdown(t, db, "h", URLs, period, Filter{})["/"].Hits; got != hits {
			t.Errorf("Breakdown(%q) hits of / = %d, want %d", period, got, hits)
		}
	}
}

// Returns each call a breakdown makes of its yield, as the value and its counters in each dimension.
func rows(t *testing.T, db *DB, period string, filter Filter, dimensions ...Dimension) []string {
	t.Helper()

	got, err := viewed(db, func(snapshot *Snapshot) ([]string, error) {
		var got []string

		err := snapshot.Breakdown("h", period, filter, func(value string, counts []Counts) {
			got = append(got, fmt.Sprintf("%s %+v", value, counts))
		}, dimensions...)

		return got, err
	})
	if err != nil {
		t.Fatalf("Breakdown(%q, %+v, %d): %v", period, filter, dimensions, err)
	}

	return got
}

// A year's values come in value order whichever month holds them, each once with its months added.
func TestBreakdownOrder(t *testing.T) {
	db := openStore(t)
	flush(t, db,
		page("h", "/c", 200, 1, at(1, 0)),
		page("h", "/a/b", 200, 1, at(1, 0)),
		page("h", "/a", 200, 1, at(1, 0).AddDate(0, 1, 0)),
		page("h", "/b", 200, 1, at(1, 0)),
		page("h", "/b", 200, 1, at(1, 0).AddDate(0, 2, 0)),
		page("h", "/Z", 200, 1, at(1, 0).AddDate(0, 11, 0)),
		page("other", "/0", 200, 1, at(1, 0)),
	)

	one, two := []Counts{pageCounts(1, 1)}, []Counts{pageCounts(2, 2)}
	want := []string{
		fmt.Sprintf("/Z %+v", one), fmt.Sprintf("/a %+v", one), fmt.Sprintf("/a/b %+v", one),
		fmt.Sprintf("/b %+v", two), fmt.Sprintf("/c %+v", one),
	}

	if got := rows(t, db, "2000", Filter{}, URLs); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of the year = %q, want %q", got, want)
	}

	want = []string{want[2], fmt.Sprintf("/b %+v", one), want[4]}
	if got := rows(t, db, "2000-01", Filter{}, URLs); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of January = %q, want %q", got, want)
	}
}

// The values of twelve months and two dimensions come in order, each once, with the hits of its months in its dimension
// and none in the other.
func TestBreakdownMonths(t *testing.T) {
	db := openStore(t)
	want := map[string][2]int64{} // the hits as a referrer and as a URL

	var events []logparse.Event

	for value := range 60 {
		for month := range 12 {
			if (value*7+month*3)%4 > 1 {
				continue
			}

			event := page("h", fmt.Sprintf("/v%02d", value), 200, 1, base.AddDate(0, month, 0))
			event.Referer = fmt.Sprintf("https://r%02d.example/", (value*5+month)%40)
			events = append(events, event)

			referrer, url := want[event.Referer], want[event.Path]
			referrer[0]++
			url[1]++
			want[event.Referer], want[event.Path] = referrer, url
		}
	}

	flush(t, db, events...)

	var values []string

	got := map[string][2]int64{}

	err := db.View(func(snapshot *Snapshot) error {
		return snapshot.Breakdown("h", "2000", Filter{}, func(value string, counts []Counts) {
			values = append(values, value)
			got[value] = [2]int64{counts[0].Hits, counts[1].Hits}
		}, Referrers, URLs)
	})
	if err != nil {
		t.Fatalf("Breakdown: %v", err)
	}

	if !slices.IsSorted(values) || len(values) != len(want) {
		t.Errorf("values = %q, want the %d of the referrers and the URLs, each once and in order", values, len(want))
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("hits as a referrer and as a URL = %v, want %v", got, want)
	}
}

// A value comes once with its counters in each dimension, in the order asked and zero where it counts nothing. One that
// counts nothing in any is left out.
func TestBreakdownDimensions(t *testing.T) {
	db := openStore(t)
	flush(t, db,
		from(ip(0), page("h", "/in", 200, 1, at(1, 0))),
		from(ip(0), page("h", "/out", 200, 1, at(1, 0).Add(time.Minute))),
		from(ip(0), page("h", "/missing", 404, 1, at(1, 0).Add(time.Minute))),
		from(ip(1), page("h", "/late", 200, 1, at(2, 0))), // ends the visit of the first client
	)

	none, hit, visit := Counts{}, pageCounts(1, 1), Counts{Visits: 1}
	want := []string{
		fmt.Sprintf("/in %+v", []Counts{none, hit, visit}),
		fmt.Sprintf("/late %+v", []Counts{none, hit, visit}),
		fmt.Sprintf("/out %+v", []Counts{visit, hit, none}),
	}

	if got := rows(t, db, "2000", Filter{}, Exits, URLs, Entries); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown = %q, want %q", got, want)
	}

	want = slices.Insert(want, 2, fmt.Sprintf("/missing %+v", []Counts{none, hit, none}))
	if got := rows(t, db, "2000", Filter{Status: AllStatuses}, Exits, URLs, Entries); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of every status = %q, want %q", got, want)
	}

	if got, want := rows(t, db, "2000", Filter{}, Entries, Entries), []string{
		fmt.Sprintf("/in %+v", []Counts{visit, visit}), fmt.Sprintf("/late %+v", []Counts{visit, visit}),
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of the entries twice = %q, want %q", got, want)
	}
}

// A breakdown caps at math.MaxInt64 the bandwidth it adds across a year's months.
func TestBreakdownCapped(t *testing.T) {
	db := openStore(t)
	flush(t, db, page("h", "/", 200, math.MaxInt64, base), page("h", "/", 200, math.MaxInt64, base.AddDate(0, 1, 0)))

	got := breakdown(t, db, "h", URLs, "2000", Filter{})["/"]
	if got.HitBandwidth != math.MaxInt64 || got.PageBandwidth != math.MaxInt64 || got.Hits != 2 {
		t.Errorf("counters of / = %+v, want 2 hits and math.MaxInt64 for both bandwidths", got)
	}
}
