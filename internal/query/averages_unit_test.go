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
)

// The averages of a period count its days, months and days of the week up to today, with or without traffic, and none
// still to come even if it counts something. The weekdays start on Monday, and base is a Saturday.
func TestAverages(t *testing.T) {
	const none = "[null,null,null,null,null,null,null]"

	// The hits of each day or month are its number, but for the second, which has none.
	numbered := func(count int) []*TimeCounters {
		counters := make([]*TimeCounters, count)
		for place := range counters {
			counters[place] = &TimeCounters{Hits: int64(place + 1)}
		}

		counters[1].Hits = 0

		return counters
	}

	for _, tc := range []struct {
		name                     string
		period, today            Period
		days, months             []*TimeCounters
		daily, monthly, weekdays string
	}{
		{
			"a past month", monthOf(base), dayOf(base.AddDate(0, 1, 0)), numbered(31), nil,
			"15.93", "null", "[17,14.5,15.5,16.5,17.5,15,15.6]",
		},
		{
			"the current month", monthOf(base), dayOf(base.AddDate(0, 0, 9)), numbered(31), nil,
			"5.3", "null", "[6.5,4,5,6,7,4.5,4.5]",
		},
		{
			"a month on its first day", monthOf(base), dayOf(base), numbered(31), nil,
			"1", "null", "[null,null,null,null,null,1,null]",
		},
		{
			"a month on the day before", monthOf(base), dayOf(base.AddDate(0, 0, -1)), numbered(31), nil,
			"null", "null", none,
		},
		{
			"a past year", yearOf(base), dayOf(base.AddDate(1, 0, 0)), numbered(366), numbered(12),
			"183.49", "6.33", "[181.5,182.5,183.5,184.5,185.5,183,183.96]",
		},
		{
			"the current year", yearOf(base), dayOf(base.AddDate(0, 2, 0)), numbered(366), numbered(12),
			"30.96", "1.33", "[31,32,33,30.5,31.5,29,29.77]",
		},
		{"a day", dayOf(base), dayOf(base), nil, nil, "null", "null", none},
	} {
		got := averages(tc.period, tc.today, tc.days, tc.months)

		weekdays := make([]*float64, 0, 7)
		for _, weekday := range got.Weekdays {
			weekdays = append(weekdays, weekday.Hits)
		}

		for _, hits := range []struct {
			name string
			got  any
			want string
		}{
			{"day", got.Daily.Hits, tc.daily},
			{"month", got.Monthly.Hits, tc.monthly},
			{"day of the week", weekdays, tc.weekdays},
		} {
			if text, err := json.Marshal(hits.got); err != nil || string(text) != hits.want {
				t.Errorf("the hits of %s by %s are %s on average, %v, want %s", tc.name, hits.name, text, err,
					hits.want)
			}
		}
	}
}

// Each counter has its average, truncated, or none if it does not apply or there is nothing to average. A sum may not
// fit in a counter.
func TestTimeAverages(t *testing.T) {
	number := func(value int64) *int64 { return &value }

	for _, tc := range []struct {
		counters []*TimeCounters
		want     string
	}{
		{nil, "{}"},
		{
			[]*TimeCounters{
				{Bandwidth: 5, Hits: 4, Pages: number(3), Visits: number(2), UniqueVisitors: number(1)},
				{Pages: number(0), Visits: number(0), UniqueVisitors: number(0)},
				{Bandwidth: 6, Hits: 3, Pages: number(2), Visits: number(0), UniqueVisitors: number(0)},
			},
			`{"bandwidth":3.66,"hits":2.33,"pages":1.66,"unique_visitors":0.33,"visits":0.66}`,
		},
		{[]*TimeCounters{{Bandwidth: 5, Hits: 4}}, `{"bandwidth":5,"hits":4}`},
		{
			[]*TimeCounters{{Bandwidth: math.MaxInt64}, {Bandwidth: math.MaxInt64}},
			`{"bandwidth":9223372036854776000,"hits":0}`,
		},
	} {
		if got, err := json.Marshal(timeAverages(tc.counters)); err != nil || string(got) != tc.want {
			t.Errorf("the averages of %d counters are %s, %v, want %s", len(tc.counters), got, err, tc.want)
		}
	}
}

// Averages in JSON leave out each part with no value. If a day of the week has one, the others keep their places.
func TestAveragesJSON(t *testing.T) {
	zero := new(float64(0))

	for _, tc := range []struct {
		averages Averages
		want     string
	}{
		{Averages{}, "{}"},
		{
			Averages{Daily: TimeAverages{Hits: zero}, Weekdays: [7]TimeAverages{1: {Hits: zero}}},
			`{"daily":{"hits":0},"weekdays":[{},{"hits":0},{},{},{},{},{}]}`,
		},
		{Averages{Monthly: TimeAverages{Pages: zero}}, `{"monthly":{"pages":0}}`},
	} {
		if got, err := json.Marshal(tc.averages); err != nil || string(got) != tc.want {
			t.Errorf("JSON of averages is %s, %v, want %s", got, err, tc.want)
		}
	}
}
