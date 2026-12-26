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
)

// Counters in JSON hold every counter by its name, and null for one that does not apply.
func TestCountersJSON(t *testing.T) {
	one, two := int64(1), int64(2)

	for _, tc := range []struct {
		counters Counters
		want     string
	}{
		{Counters{Bandwidth: 4, Hits: 3}, `{"bandwidth":4,"hits":3,"pages":null,"visits":null}`},
		{Counters{Bandwidth: 4, Hits: 3, Pages: &two, Visits: &one}, `{"bandwidth":4,"hits":3,"pages":2,"visits":1}`},
	} {
		got, err := json.Marshal(tc.counters)
		if err != nil || string(got) != tc.want {
			t.Errorf("JSON of %+v is %s, %v, want %s", tc.counters, got, err, tc.want)
		}
	}
}
