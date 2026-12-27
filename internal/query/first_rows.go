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

import "slices"

// The first rows of a list by its orders, limit at most. It holds up to twice as many, so that it sorts them only once
// in every limit rows it takes.
type firstRows struct {
	full   bool // the first limit of rows are sorted
	limit  int
	orders []Order
	rows   []Row
}

// Adds a row, unless a sort has left limit rows that come before it.
func (f *firstRows) add(row Row) {
	if f.full && compareRows(row, f.rows[f.limit-1], f.orders) > 0 {
		return
	}

	f.rows = append(f.rows, row)

	if len(f.rows) == 2*f.limit {
		f.sorted()
		f.full = true
	}
}

// Returns the first rows, in order, and drops the rest.
func (f *firstRows) sorted() []Row {
	slices.SortFunc(f.rows, func(left, right Row) int { return compareRows(left, right, f.orders) })

	f.rows = slices.Delete(f.rows, min(f.limit, len(f.rows)), len(f.rows))

	return f.rows
}
