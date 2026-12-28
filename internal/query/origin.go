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

// Origin is the traffic of a period that no external referrer sent: Direct is what the store holds with no referrer,
// and OwnPages comes from each host's own pages. Neither has visits.
type Origin struct {
	Direct   Counters `json:"direct"`
	OwnPages Counters `json:"own_pages"`
}

// Returns the origin of totals under f, read being what a read of the referrers counts.
func (f Filter) origin(totals kvstore.Counts, read readCounts) *Origin {
	referred := read.listed[0]
	referred.Add(read.ownPages)

	return &Origin{
		Direct:   f.listCounters(remainder(totals, referred)).Counters,
		OwnPages: f.listCounters(read.ownPages).Counters,
	}
}
