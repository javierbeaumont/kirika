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

package query

import "github.com/javierbeaumont/kirika/internal/kvstore"

// Counters are the counters of anything counted. One that does not apply is nil, which the JSON leaves out.
type Counters struct {
	Bandwidth int64  `json:"bandwidth"`
	Hits      int64  `json:"hits"`
	Pages     *int64 `json:"pages,omitempty"`
	Visits    *int64 `json:"visits,omitempty"`
}

// TimeCounters are the counters of a period or of an hour of the day.
type TimeCounters struct {
	Counters

	UniqueVisitors *int64 `json:"unique_visitors,omitempty"`
}

// Returns the counters of counts that apply under f.
func (f Filter) counters(counts kvstore.Counts) Counters {
	counters := Counters{Bandwidth: counts.HitBandwidth, Hits: counts.Hits}

	if f.countsPages() {
		counters.Pages = &counts.Pages
	}

	if f.countsVisits() {
		counters.Visits = &counts.Visits
	}

	return counters
}

// Returns the counters of counts that apply under f to a row or the total of a list of a dimension's values, which have
// no visits. For URLs, where visits apply, counts goes on with those of their entries and then of their exits.
func (f Filter) listCounters(counts ...kvstore.Counts) ListCounters {
	counters := ListCounters{Counters: f.counters(counts[0])}
	counters.Visits = nil

	if len(counts) > 1 {
		counters.Entries, counters.Exits = new(counts[1].Visits), new(counts[2].Visits)
	}

	return counters
}

// Reports whether pages apply under f: files have none.
func (f Filter) countsPages() bool {
	return f.Kind != kvstore.FileKind
}

// Reports whether unique visitors apply under f over period: only pages make them, and the store keeps them by month.
func (f Filter) countsUnique(period Period) bool {
	return f.countsPages() && period.Day == 0
}

// Reports whether visits apply under f: only correct pages make them.
func (f Filter) countsVisits() bool {
	return f.countsPages() && f.Status != kvstore.Errors
}

// Returns the bandwidth, the hits and the pages of whole that part does not count.
func remainder(whole, part kvstore.Counts) kvstore.Counts {
	return kvstore.Counts{
		// The bytes of files are a difference of capped counters, so a part can hold more than the whole.
		HitBandwidth: max(0, whole.HitBandwidth-part.HitBandwidth),
		Hits:         whole.Hits - part.Hits,
		Pages:        whole.Pages - part.Pages,
	}
}
