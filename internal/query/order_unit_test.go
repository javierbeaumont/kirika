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
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Each parser of an order, with the names of the columns that order each of its paged lists.
var orderParsers = map[string]struct {
	parse   func(list, sort, dir string) (Order, error)
	columns map[string][]string
}{
	"ParseHostOrder": {ParseHostOrder, map[string][]string{
		"referrers": {"bandwidth", "hits", "key", "pages"},
		"urls":      {"bandwidth", "entries", "exits", "hits", "key", "pages"},
	}},
	"ParseOverviewOrder": {ParseOverviewOrder, map[string][]string{
		"hosts":     {"bandwidth", "hits", "key", "pages", "unique_visitors", "visits"},
		"referrers": {"bandwidth", "hits", "key", "pages"},
		"urls":      {"bandwidth", "entries", "exits", "hits", "host", "key", "pages"},
	}},
}

// Each parser reads each column of its lists in each direction. For no name it takes the list's default column, pages,
// and as the direction asc for the key and the host and desc for a counter.
func TestParseOrder(t *testing.T) {
	for name, parser := range orderParsers {
		for list, columns := range parser.columns {
			for dir, direction := range map[string]Direction{"": "desc", "asc": "asc", "desc": "desc"} {
				want := Order{"pages", direction}

				if got, err := parser.parse(list, "", dir); err != nil || got != want {
					t.Errorf("%s(%q, \"\", %q) = %v, %v, want %v", name, list, dir, got, err, want)
				}
			}

			for _, sort := range columns {
				suited := Direction("desc")
				if sort == "host" || sort == "key" {
					suited = "asc"
				}

				for dir, direction := range map[string]Direction{"": suited, "asc": "asc", "desc": "desc"} {
					want := Order{Column(sort), direction}

					if got, err := parser.parse(list, sort, dir); err != nil || got != want {
						t.Errorf("%s(%q, %q, %q) = %v, %v, want %v", name, list, sort, dir, got, err, want)
					}
				}
			}
		}
	}
}

// Each parser refuses a column that is not the list's, any other list's included, and a direction other than asc or
// desc, with or without the other parameter, and says what the parameter can be; with both refused, it names the
// column.
func TestParseOrderRefuses(t *testing.T) {
	for name, parser := range orderParsers {
		for list, columns := range parser.columns {
			refuses := func(sort, dir, want string) {
				got, err := parser.parse(list, sort, dir)
				if !errors.Is(err, ErrBadParameter) || err.Error() != want || got != (Order{}) {
					t.Errorf("%s(%q, %q, %q) = %v, %v, want the zero order, %s", name, list, sort, dir, got, err, want)
				}
			}

			badSort := func(sort string) string {
				return fmt.Sprintf("query: bad parameter: sort %s, want one of %v", echoed(sort), columns)
			}

			for _, sort := range []string{
				"x", "Hits", " ", "bandwidth ", "entries", "exits", "host", "unique_visitors", "visits",
				strings.Repeat("hits", 9),
			} {
				if slices.Contains(columns, sort) {
					continue
				}

				refuses(sort, "", badSort(sort))
				refuses(sort, "asc", badSort(sort))
			}

			for _, dir := range []string{"x", "ASC", "descending", " ", "asc ", strings.Repeat("desc", 9)} {
				want := "query: bad parameter: dir " + echoed(dir) + ", want asc or desc"

				refuses("", dir, want)
				refuses("key", dir, want)
			}

			refuses("x", "y", badSort("x"))
		}
	}
}

// Each parser tells a list that is none of its paged ones from a bad parameter, whatever the other parameters are.
func TestParseOrderUnknownList(t *testing.T) {
	for name, parser := range orderParsers {
		for _, list := range []string{
			"", "x", "URLs", "urls ", "clients", "hosts", "status", strings.Repeat("urls", 9),
		} {
			if parser.columns[list] != nil {
				continue
			}

			want := "query: unknown list: " + echoed(list)

			for _, named := range [][2]string{{"", ""}, {"x", "y"}, {"hits", "asc"}} {
				got, err := parser.parse(list, named[0], named[1])
				if !errors.Is(err, ErrUnknownList) || err.Error() != want || got != (Order{}) {
					t.Errorf("%s(%q, %q, %q) = %v, %v, want the zero order, %s", name, list, named[0], named[1], got,
						err, want)
				}
			}
		}
	}
}

// An order in JSON is an object of its column as sort and its direction as dir.
func TestOrderJSON(t *testing.T) {
	order := Order{Pages, Descending}

	got, err := json.Marshal(order)
	if want := `{"sort":"pages","dir":"desc"}`; err != nil || string(got) != want {
		t.Errorf("JSON of %+v is %s, %v, want %s", order, got, err, want)
	}
}

// Rows compare by the first order that tells them apart, each in its direction, and are equal when none does. A row
// ties with any by a host or a counter it does not have.
func TestCompareRows(t *testing.T) {
	row := func(key string, hits int64) Row {
		return Row{Key: key, Hits: hits}
	}

	paged := func(key string, pages int64) Row {
		return Row{Key: key, Pages: &pages}
	}

	visited := func(key string, entries, exits int64) Row {
		return Row{Key: key, Entries: &entries, Exits: &exits}
	}

	hosted := func(host, key string) Row {
		return Row{Host: &host, Key: key}
	}

	hostRow := func(key string, unique, visits int64) Row {
		return Row{Key: key, UniqueVisitors: &unique, Visits: &visits}
	}

	byHits, byKey, byPages := Order{Hits, Descending}, Order{Key, Ascending}, Order{Pages, Descending}
	byHost := Order{Host, Ascending}

	for _, tc := range []struct {
		left, right Row
		orders      []Order
		want        int
	}{
		{row("a", 1), row("b", 2), []Order{byKey}, -1},
		{row("a", 1), row("b", 2), []Order{byHits, byKey}, 1},
		{row("a", 2), row("b", 2), []Order{byHits, byKey}, -1},
		{row("a", 1), row("b", 2), []Order{{Hits, Ascending}, byKey}, -1},
		{row("a", 2), row("b", 2), []Order{{Hits, Ascending}, {Key, Descending}}, 1},
		{row("a", 2), row("b", 2), []Order{byHits}, 0},
		{row("a", 2), row("a", 2), []Order{byHits, byKey}, 0},
		{row("", 1), row("200", 1), []Order{byKey}, -1},
		{paged("a", 1), paged("b", 3), []Order{byPages, byKey}, 1},
		{paged("a", 1), row("b", 2), []Order{byPages, byHits}, 1},
		{paged("a", 2), paged("b", 2), []Order{byPages, byKey}, -1},
		{row("a", 1), row("b", 2), []Order{byPages, byHits}, 1},
		{Row{Key: "a", Bandwidth: 1}, Row{Key: "b", Bandwidth: 2}, []Order{{Bandwidth, Descending}, byKey}, 1},
		{hosted("a", "2"), hosted("b", "1"), []Order{byHost, byKey}, -1},
		{hosted("a", "2"), hosted("b", "1"), []Order{{Host, Descending}, byKey}, 1},
		{hosted("a", "1"), hosted("b", "1"), []Order{byKey, byHost}, -1},
		{hosted("a", "2"), hosted("a", "1"), []Order{byHost, byKey}, 1},
		{hosted("b", "1"), row("2", 0), []Order{byHost, byKey}, -1},
		{visited("a", 1, 2), visited("b", 2, 1), []Order{{Entries, Descending}, byKey}, 1},
		{visited("a", 2, 1), visited("b", 1, 2), []Order{{Exits, Descending}, byKey}, 1},
		{visited("a", 1, 1), row("b", 1), []Order{{Entries, Descending}, {Exits, Descending}, byKey}, -1},
		{hostRow("a", 1, 2), hostRow("b", 2, 1), []Order{{UniqueVisitors, Descending}, byKey}, 1},
		{hostRow("a", 2, 1), hostRow("b", 1, 2), []Order{{Visits, Descending}, byKey}, 1},
		{hostRow("a", 1, 1), row("b", 1), []Order{{UniqueVisitors, Ascending}, {Visits, Ascending}, byKey}, -1},
	} {
		got, back := compareRows(tc.left, tc.right, tc.orders), compareRows(tc.right, tc.left, tc.orders)
		if got != tc.want || back != -tc.want {
			t.Errorf("compareRows(%s %d, %s %d) by %v = %d and %d the other way, want %d and %d", tc.left.Key,
				tc.left.Hits, tc.right.Key, tc.right.Hits, tc.orders, got, back, tc.want, -tc.want)
		}
	}
}
