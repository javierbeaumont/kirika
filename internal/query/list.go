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

import "encoding/json"

// ListCounters are what a row of a list or its total counts.
type ListCounters struct {
	Counters

	Entries *int64 `json:"entries"`
	Exits   *int64 `json:"exits"`
}

// Row is a value of a list with its counters.
type Row struct {
	Key string `json:"key"`

	ListCounters
}

// List is a page of a list's rows in an order, with the total and the number of all the list's rows.
type List struct {
	Order
	Page

	RowCount int          `json:"row_count"`
	Rows     []Row        `json:"rows"`
	Total    ListCounters `json:"total"`
}

// MarshalJSON writes l with an empty array for no rows, which a nil slice would leave null.
func (l List) MarshalJSON() ([]byte, error) {
	type fields List

	if l.Rows == nil {
		l.Rows = []Row{}
	}

	return json.Marshal(fields(l))
}
