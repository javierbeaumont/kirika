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
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// Returns the store's point of the hour that starts that long after base.
func hourPoint(after time.Duration, counts kvstore.Counts) kvstore.TimePoint {
	return kvstore.TimePoint{At: base.Add(after).Format("2006010215"), Counts: counts}
}

// Returns the store's point of the day that many days after the first of period.
func dayPoint(period Period, after int, counts kvstore.Counts) kvstore.TimePoint {
	return kvstore.TimePoint{At: period.start().AddDate(0, 0, after).Format("20060102"), Counts: counts}
}

// days gives each day of the period its counters, with zeros for a past day with nothing, and has no unique visitors.
func TestDays(t *testing.T) {
	month := monthOf(base)
	store := &fixedStore{days: []kvstore.TimePoint{
		dayPoint(month, 0, kvstore.Counts{HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}),
		dayPoint(month, 30, kvstore.Counts{Hits: 6}),
	}}
	filter := Filter{Audience: kvstore.Bots, Status: kvstore.Errors}

	got, err := days(store, []string{site}, month, filter, Moment{Today: dayOf(base.AddDate(0, 0, 30))})
	if err != nil {
		t.Fatal(err)
	}

	busy := map[int]string{
		0:  `{"bandwidth":1,"hits":2,"pages":4,"visits":null,"unique_visitors":null}`,
		30: `{"bandwidth":0,"hits":6,"pages":0,"visits":null,"unique_visitors":null}`,
	}

	for place, counters := range got {
		want, ok := busy[place]
		if !ok {
			want = `{"bandwidth":0,"hits":0,"pages":0,"visits":null,"unique_visitors":null}`
		}

		if text, err := json.Marshal(counters); err != nil || string(text) != want {
			t.Errorf("the day %d is %s, %v, want %s", place+1, text, err, want)
		}
	}

	wantAsked := []storeRead{{"Series", site, "2000-01", kvstore.Filter(filter), kvstore.Days, readDimensions{}}}
	if !slices.Equal(store.asked, wantAsked) {
		t.Errorf("the store was asked %+v, want %+v", store.asked, wantAsked)
	}
}

// days has a place for every day of a year or a month, nil for one still to come unless it counts something.
func TestDaysToCome(t *testing.T) {
	for _, tc := range []struct {
		period Period
		length int
		past   int
	}{
		{monthOf(base), 31, 15},
		{monthOf(base.AddDate(0, 1, 0)), 29, 0},
		{monthOf(base.AddDate(0, -1, 0)), 31, 31},
		{yearOf(base), 366, 15},
		{yearOf(base.AddDate(1, 0, 0)), 365, 0},
		{yearOf(base.AddDate(-1, 0, 0)), 365, 365},
	} {
		last := dayPoint(tc.period, tc.length-1, kvstore.Counts{HitBandwidth: 1})
		store := &fixedStore{days: []kvstore.TimePoint{last}}

		got, err := days(store, []string{site}, tc.period, Filter{}, Moment{Today: dayOf(base.AddDate(0, 0, 14))})
		if err != nil || len(got) != tc.length {
			t.Fatalf("days of %v are %d, %v, want %d", tc.period, len(got), err, tc.length)
		}

		for place, counters := range got {
			if want := place < tc.past || place == tc.length-1; (counters != nil) != want {
				t.Errorf("the day %d of %v is %+v, want it there: %t", place+1, tc.period, counters, want)
			}
		}
	}
}

// days refuses a point that is no day.
func TestDaysBadPoint(t *testing.T) {
	for _, tc := range []struct{ point, want string }{
		{"200001", `query: bad time point: day "200001"`},
		{"2000010100", `query: bad time point: day "2000010100"`},
		{"20000132", `query: bad time point: day "20000132"`},
	} {
		store := &fixedStore{days: []kvstore.TimePoint{{At: "20000101"}, {At: tc.point}}}

		got, err := days(store, []string{site}, monthOf(base), Filter{}, lastHour)
		if !errors.Is(err, errBadPoint) || err.Error() != tc.want || got != nil {
			t.Errorf("days with the point %q = %+v, %v, want only %s", tc.point, got, err, tc.want)
		}
	}
}

// hours adds up each hour of the day over the days of the period, with zeros for a past hour with nothing, and has no
// unique visitors.
func TestHours(t *testing.T) {
	store := &fixedStore{hours: []kvstore.TimePoint{
		hourPoint(0, kvstore.Counts{HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}),
		hourPoint(5*time.Hour, kvstore.Counts{HitBandwidth: 10, Hits: 20, Pages: 30}),
		hourPoint((14*24+5)*time.Hour, kvstore.Counts{HitBandwidth: 100, Hits: 200, Pages: 300}),
		hourPoint(47*time.Hour, kvstore.Counts{Hits: 6}),
	}}
	filter := Filter{Audience: kvstore.Bots, Status: kvstore.Errors}

	got, err := hours(store, []string{site}, monthOf(base), filter, lastHour)
	if err != nil {
		t.Fatal(err)
	}

	busy := map[int]string{
		0:  `{"bandwidth":1,"hits":2,"pages":4,"visits":null,"unique_visitors":null}`,
		5:  `{"bandwidth":110,"hits":220,"pages":330,"visits":null,"unique_visitors":null}`,
		23: `{"bandwidth":0,"hits":6,"pages":0,"visits":null,"unique_visitors":null}`,
	}

	for hour, counters := range got {
		want, ok := busy[hour]
		if !ok {
			want = `{"bandwidth":0,"hits":0,"pages":0,"visits":null,"unique_visitors":null}`
		}

		if text, err := json.Marshal(counters); err != nil || string(text) != want {
			t.Errorf("the hour %d is %s, %v, want %s", hour, text, err, want)
		}
	}

	wantAsked := []storeRead{{"Series", site, "2000-01", kvstore.Filter(filter), kvstore.Hours, readDimensions{}}}
	if !slices.Equal(store.asked, wantAsked) {
		t.Errorf("the store was asked %+v, want %+v", store.asked, wantAsked)
	}
}

// hours leaves out an hour still to come, unless it counts something, and none of a period that began before today.
func TestHoursToCome(t *testing.T) {
	store := &fixedStore{hours: []kvstore.TimePoint{hourPoint(15*time.Hour, kvstore.Counts{HitBandwidth: 1})}}
	tomorrow := base.AddDate(0, 0, 1)

	for _, tc := range []struct {
		today  time.Time
		period Period
		last   int
	}{
		{base, dayOf(base), 10},
		{tomorrow, dayOf(base), 23},
		{tomorrow, dayOf(tomorrow), 10},
	} {
		got, err := hours(store, []string{site}, tc.period, Filter{}, Moment{Hour: 10, Today: dayOf(tc.today)})
		if err != nil {
			t.Fatal(err)
		}

		for hour, counters := range got {
			if want := hour <= tc.last || hour == 15; (counters != nil) != want {
				t.Errorf("the hour %d of %v read at 10 on %v is %+v, want it there: %t", hour, tc.period,
					dayOf(tc.today), counters, want)
			}
		}
	}
}

// hours refuses a point that is no hour.
func TestHoursBadPoint(t *testing.T) {
	for _, tc := range []struct{ point, want string }{
		{"", `query: bad time point: hour ""`},
		{"20000101", `query: bad time point: hour "20000101"`},
		{"200001015", `query: bad time point: hour "200001015"`},
		{"2000010124", `query: bad time point: hour "2000010124"`},
		{"20000101000", `query: bad time point: hour "20000101000"`},
	} {
		store := &fixedStore{hours: []kvstore.TimePoint{{At: "2000010100"}, {At: tc.point}}}

		got, err := hours(store, []string{site}, dayOf(base), Filter{}, lastHour)
		if !errors.Is(err, errBadPoint) || err.Error() != tc.want || got != ([24]*TimeCounters{}) {
			t.Errorf("hours with the point %q = %+v, %v, want only %s", tc.point, got, err, tc.want)
		}
	}
}

// months gives each month of the year its totals, with its own unique visitors, and leaves out one still to come unless
// it counts something.
func TestMonths(t *testing.T) {
	const (
		first = `{"bandwidth":1,"hits":2,"pages":4,"visits":5,"unique_visitors":6}`
		ahead = `{"bandwidth":7,"hits":0,"pages":0,"visits":0,"unique_visitors":8}`
		zeros = `{"bandwidth":0,"hits":0,"pages":0,"visits":0,"unique_visitors":0}`
	)

	january, march := monthOf(base).String(), monthOf(base.AddDate(0, 2, 0)).String()
	store := &fixedStore{
		totals: map[string]kvstore.Counts{
			january: {HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}, march: {HitBandwidth: 7},
		},
		unique: map[string]uint64{january: 6, march: 8},
	}

	got, err := months(store, []string{site}, yearOf(base), Filter{}, Moment{Today: dayOf(base.AddDate(0, 1, 0))})
	if err != nil || len(got) != 12 {
		t.Fatalf("months are %d, %v, want 12", len(got), err)
	}

	for place, counters := range got {
		want := "null"
		if place < 3 {
			want = []string{first, zeros, ahead}[place]
		}

		if text, err := json.Marshal(counters); err != nil || string(text) != want {
			t.Errorf("the month %d is %s, %v, want %s", place+1, text, err, want)
		}
	}
}
