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
	"errors"
	"testing"
)

// Checks which of the six classes every audience and status counts.
func TestFilterHas(t *testing.T) {
	human := func(g int) class { return newClass(false, g) }
	bot := func(g int) class { return newClass(true, g) }

	for _, tc := range []struct {
		f    Filter
		want []class
	}{
		{Filter{}, []class{human(groupCorrect)}},
		{Filter{Status: Errors}, []class{human(groupError)}},
		{Filter{Status: AllStatuses}, []class{human(groupCorrect), human(groupOther), human(groupError)}},
		{Filter{Audience: Bots}, []class{bot(groupCorrect)}},
		{Filter{Audience: Bots, Status: Errors}, []class{bot(groupError)}},
		{Filter{Audience: Bots, Status: AllStatuses}, []class{bot(groupCorrect), bot(groupOther), bot(groupError)}},
		{Filter{Audience: AllAudiences}, []class{human(groupCorrect), bot(groupCorrect)}},
		{Filter{Audience: AllAudiences, Status: Errors}, []class{human(groupError), bot(groupError)}},
		{Filter{Audience: AllAudiences, Status: AllStatuses}, []class{0, 1, 2, 3, 4, 5}},
	} {
		var got []class

		for c := range class(numClasses) {
			if tc.f.has(c) {
				got = append(got, c)
			}
		}

		if !sameClasses(got, tc.want) {
			t.Errorf("%+v counts %v, want %v", tc.f, got, tc.want)
		}
	}
}

// Reports whether got and want hold the same classes, in any order.
func sameClasses(got, want []class) bool {
	if len(got) != len(want) {
		return false
	}

	seen := map[class]bool{}
	for _, trafficClass := range got {
		seen[trafficClass] = true
	}

	for _, trafficClass := range want {
		if !seen[trafficClass] {
			return false
		}
	}

	return true
}

// A filter adds up its classes and keeps the part of its kind: visits count under the page kind and not the file kind,
// even in a tally of visits alone, as an entry page's.
func TestFilterSum(t *testing.T) {
	mixed := tally{
		{newClass(false, groupCorrect), Counts{HitBandwidth: 100, Hits: 10, PageBandwidth: 60, Pages: 4, Visits: 3}},
		{newClass(false, groupError), Counts{HitBandwidth: 7, Hits: 1, PageBandwidth: 7, Pages: 1}},
		{newClass(true, groupCorrect), Counts{HitBandwidth: 50, Hits: 5, PageBandwidth: 20, Pages: 2, Visits: 1}},
	}
	entered := tally{{newClass(false, groupCorrect), Counts{Visits: 1}}}

	for _, tc := range []struct {
		counters tally
		filter   Filter
		want     Counts
	}{
		{mixed, Filter{}, Counts{HitBandwidth: 100, Hits: 10, PageBandwidth: 60, Pages: 4, Visits: 3}},
		{mixed, Filter{Kind: PageKind}, Counts{HitBandwidth: 60, Hits: 4, PageBandwidth: 60, Pages: 4, Visits: 3}},
		{mixed, Filter{Kind: FileKind}, Counts{HitBandwidth: 40, Hits: 6}},
		{mixed, Filter{Audience: Bots}, Counts{HitBandwidth: 50, Hits: 5, PageBandwidth: 20, Pages: 2, Visits: 1}},
		{mixed, Filter{Status: Errors}, Counts{HitBandwidth: 7, Hits: 1, PageBandwidth: 7, Pages: 1}},
		{
			mixed,
			Filter{Audience: AllAudiences, Status: AllStatuses},
			Counts{HitBandwidth: 157, Hits: 16, PageBandwidth: 87, Pages: 7, Visits: 4},
		},
		{mixed, Filter{Audience: Bots, Status: Errors}, Counts{}},
		{entered, Filter{Kind: PageKind}, Counts{Visits: 1}},
		{entered, Filter{Kind: FileKind}, Counts{}},
	} {
		if got := tc.filter.sum(tc.counters); got != tc.want {
			t.Errorf("%+v of %+v: sum = %+v, want %+v", tc.filter, tc.counters, got, tc.want)
		}
	}
}

// A filter of known values is valid, and one with an unknown audience, kind or status is refused.
func TestFilterCheck(t *testing.T) {
	for audience := range AllAudiences + 1 {
		for kind := range FileKind + 1 {
			for status := range AllStatuses + 1 {
				if err := (Filter{audience, kind, status}).check(); err != nil {
					t.Errorf("Filter{%d, %d, %d}: %v", audience, kind, status, err)
				}
			}
		}
	}

	for _, filter := range []Filter{{Audience: AllAudiences + 1}, {Kind: FileKind + 1}, {Status: AllStatuses + 1}} {
		if err := filter.check(); !errors.Is(err, errBadFilter) {
			t.Errorf("%+v: err = %v, want errBadFilter", filter, err)
		}
	}
}
