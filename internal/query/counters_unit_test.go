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
	"testing"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// Files have no pages, files and errors have no visits, and a counter that applies is 0 when nothing is counted.
func TestCounters(t *testing.T) {
	const (
		every    = `{"bandwidth":1,"hits":2,"pages":4,"visits":5}`
		noPages  = `{"bandwidth":1,"hits":2}`
		noVisits = `{"bandwidth":1,"hits":2,"pages":4}`
	)

	counts := kvstore.Counts{HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}

	for _, tc := range []struct {
		filter Filter
		counts kvstore.Counts
		want   string
	}{
		{Filter{}, counts, every},
		{Filter{}, kvstore.Counts{}, `{"bandwidth":0,"hits":0,"pages":0,"visits":0}`},
		{Filter{Audience: kvstore.Bots}, counts, every},
		{Filter{Kind: kvstore.FileKind}, counts, noPages},
		{Filter{Kind: kvstore.FileKind, Status: kvstore.Errors}, counts, noPages},
		{Filter{Kind: kvstore.PageKind}, counts, every},
		{Filter{Status: kvstore.AllStatuses}, counts, every},
		{Filter{Status: kvstore.Errors}, counts, noVisits},
	} {
		got, err := json.Marshal(tc.filter.counters(tc.counts))
		if err != nil || string(got) != tc.want {
			t.Errorf("counters of %+v under %+v are %s, %v, want %s", tc.counts, tc.filter, got, err, tc.want)
		}
	}
}

// Counters in JSON hold by name every counter that applies, 0 included.
func TestCountersJSON(t *testing.T) {
	zero, one, two := int64(0), int64(1), int64(2)

	for _, tc := range []struct {
		counters Counters
		want     string
	}{
		{Counters{Bandwidth: 4, Hits: 3}, `{"bandwidth":4,"hits":3}`},
		{Counters{Pages: &zero, Visits: &zero}, `{"bandwidth":0,"hits":0,"pages":0,"visits":0}`},
		{Counters{Bandwidth: 4, Hits: 3, Pages: &two, Visits: &one}, `{"bandwidth":4,"hits":3,"pages":2,"visits":1}`},
	} {
		got, err := json.Marshal(tc.counters)
		if err != nil || string(got) != tc.want {
			t.Errorf("JSON of %+v is %s, %v, want %s", tc.counters, got, err, tc.want)
		}
	}
}
