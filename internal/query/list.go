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

import (
	"encoding/json"
	"slices"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The dimension of each paged list of a host.
var listDimensions = map[string]kvstore.Dimension{
	"referrers": kvstore.Referrers,
	"urls":      kvstore.URLs,
}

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

// Returns the kinds of client of host over period under filter.
func clients(store Store, host string, period Period, filter Filter) (*List, error) {
	rows, total, err := everyRow(store, host, period, filter, kvstore.ClientKinds)
	if err != nil {
		return nil, err
	}

	return wholeList("clients", rows, filter.listCounters(total)), nil
}

// Returns the status codes of host over period under filter. The lines with no status, which totals count and no code
// does, are a row with no key.
func statusCodes(store Store, host string, period Period, filter Filter, totals kvstore.Counts) (*List, error) {
	rows, counted, err := everyRow(store, host, period, filter, kvstore.StatusCodes)
	if err != nil {
		return nil, err
	}

	if hits := totals.Hits - counted.Hits; hits != 0 {
		// The bytes of files are a difference of capped counters, so the codes can hold more than the totals.
		bandwidth := max(0, totals.HitBandwidth-counted.HitBandwidth)
		rest := kvstore.Counts{HitBandwidth: bandwidth, Hits: hits, Pages: totals.Pages - counted.Pages}
		rows = append(rows, Row{ListCounters: filter.listCounters(rest)})
	}

	return wholeList("status", rows, filter.listCounters(totals)), nil
}

// Returns the first page of the list called name of host over period under filter, at most limit rows in its default
// order.
func firstPage(store Store, host string, period Period, filter Filter, name string, limit int) (*List, error) {
	orders := defaultOrders[name]
	first := firstRows{limit: limit, orders: orders}
	count := 0

	total, err := breakdown(store, host, period, filter, listDimensions[name], func(row Row) {
		count++

		first.add(row)
	})
	if err != nil {
		return nil, err
	}

	return &List{
		Order: orders[0], Limit: limit, RowCount: count, Rows: first.sorted(), Total: filter.listCounters(total),
	}, nil
}

// Returns the rows breakdown yields and the sum of their counts.
func everyRow(
	store Store, host string, period Period, filter Filter, dimension kvstore.Dimension,
) (rows []Row, total kvstore.Counts, err error) {
	total, err = breakdown(store, host, period, filter, dimension, func(row Row) { rows = append(rows, row) })

	return rows, total, err
}

// Calls yield with a row for each value of dimension that counts something for host over period under filter, and
// returns the sum of their counts.
func breakdown(
	store Store, host string, period Period, filter Filter, dimension kvstore.Dimension, yield func(row Row),
) (kvstore.Counts, error) {
	var total kvstore.Counts

	err := store.Breakdown(host, period.String(), kvstore.Filter(filter), func(value string, counts []kvstore.Counts) {
		yield(Row{Key: value, ListCounters: filter.listCounters(counts[0])})
		total.Add(counts[0])
	}, dimension)

	return total, err
}

// Returns a list of all of rows in the default order of the list called name.
func wholeList(name string, rows []Row, total ListCounters) *List {
	orders := defaultOrders[name]

	slices.SortFunc(rows, func(left, right Row) int { return compareRows(left, right, orders) })

	return &List{Order: orders[0], Limit: len(rows), RowCount: len(rows), Rows: rows, Total: total}
}
