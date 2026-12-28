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

// Direct traffic has no negative bandwidth when capped counters leave the referrers more bytes than the totals.
func TestOriginCapped(t *testing.T) {
	const want = `{"direct":{"bandwidth":0,"hits":1,"pages":null,"visits":null},` +
		`"own_pages":{"bandwidth":20,"hits":1,"pages":null,"visits":null}}`

	origin := Filter{Kind: kvstore.FileKind}.origin(kvstore.Counts{HitBandwidth: 49, Hits: 4}, readCounts{
		listed: []kvstore.Counts{{HitBandwidth: 30, Hits: 2}}, ownPages: kvstore.Counts{HitBandwidth: 20, Hits: 1},
	})

	if got, err := json.Marshal(origin); err != nil || string(got) != want {
		t.Errorf("the origin is %s, %v, want %s", got, err, want)
	}
}
