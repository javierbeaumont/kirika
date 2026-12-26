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

// A list in JSON holds its order and its page beside its rows, null for a counter that does not apply and "" for the
// key of a row that has none.
func TestListMarshalJSON(t *testing.T) {
	entries, exits, pages, visits := int64(2), int64(3), int64(5), int64(6)

	list := List{
		Order:    Order{Column: Pages, Direction: Descending},
		Page:     Page{Limit: 7, Offset: 8},
		RowCount: 9,
		Rows:     []Row{{Key: "/", ListCounters: ListCounters{Counters: Counters{Bandwidth: 10, Hits: 11}}}, {}},
		Total: ListCounters{
			Counters: Counters{Bandwidth: 1, Hits: 4, Pages: &pages, Visits: &visits}, Entries: &entries, Exits: &exits,
		},
	}

	want := `{"sort":"pages","dir":"desc","limit":7,"offset":8,"row_count":9,` +
		`"rows":[{"key":"/","bandwidth":10,"hits":11,"pages":null,"visits":null,"entries":null,"exits":null},` +
		`{"key":"","bandwidth":0,"hits":0,"pages":null,"visits":null,"entries":null,"exits":null}],` +
		`"total":{"bandwidth":1,"hits":4,"pages":5,"visits":6,"entries":2,"exits":3}}`

	got, err := json.Marshal(list)
	if err != nil || string(got) != want {
		t.Errorf("JSON %s, %v, want %s", got, err, want)
	}
}

// A list with no rows holds an empty array in JSON, whether its rows are nil or empty.
func TestListMarshalJSONNoRows(t *testing.T) {
	const want = `{"sort":"","dir":"","limit":0,"offset":0,"row_count":0,"rows":[],` +
		`"total":{"bandwidth":0,"hits":0,"pages":null,"visits":null,"entries":null,"exits":null}}`

	for _, list := range []List{{}, {Rows: []Row{}}} {
		got, err := json.Marshal(list)
		if err != nil || string(got) != want {
			t.Errorf("JSON of a list with rows %#v is %s, %v, want %s", list.Rows, got, err, want)
		}
	}
}
