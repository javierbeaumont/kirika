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
	"fmt"
	"slices"
	"testing"
)

// The first rows are those a sort of every row puts first, in its order, whatever the order they come in and each time
// they are asked for. They hold up to one row under twice the limit.
func TestFirstRows(t *testing.T) {
	orders := []Order{{Hits, Descending}, {Key, Ascending}}

	for _, count := range []int{0, 1, 2, 3, 5, 6, 7, 100} {
		var rows []Row
		for number := range count {
			rows = append(rows, Row{Key: fmt.Sprintf("/%03d", number), Hits: int64(number * 7 % 10)})
		}

		best := slices.SortedFunc(slices.Values(rows), func(left, right Row) int {
			return compareRows(left, right, orders)
		})
		worst := slices.Clone(best)
		slices.Reverse(worst)

		for _, limit := range []int{1, 2, 3, 100} {
			want := best[:min(limit, count)]

			for name, added := range map[string][]Row{"by key": rows, "first to last": best, "last to first": worst} {
				first := firstRows{limit: limit, orders: orders}

				held := 0

				for _, row := range added {
					first.add(row)

					held = max(held, len(first.rows))
				}

				if most := min(count, 2*limit-1); held != most {
					t.Errorf("the first %d of %d rows added %s hold %d at most, want %d", limit, count, name, held,
						most)
				}

				for range 2 {
					if got := first.sorted(); !slices.Equal(got, want) {
						t.Errorf("the first %d of %d rows added %s are %v, want %v", limit, count, name, got, want)
					}
				}
			}
		}
	}
}

// Once the first rows are sorted, a row after the last of them is not held.
func TestFirstRowsSkips(t *testing.T) {
	first := firstRows{limit: 2, orders: []Order{{Key, Ascending}}}

	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		first.add(Row{Key: key})
	}

	if want := []Row{{Key: "a"}, {Key: "b"}}; !slices.Equal(first.rows, want) {
		t.Errorf("the first 2 rows of 7 hold %v, want %v", first.rows, want)
	}
}
