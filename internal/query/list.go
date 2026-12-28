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
	"fmt"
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

// ListView is the host, the period and the filter of a list, and a page of it.
type ListView struct {
	Filter Filter `json:"filter"`
	Host   string `json:"host"`
	List   *List  `json:"list"`
	Period Period `json:"period"`
}

// HostList returns page of the list called name, referrers or urls, of host over period under filter, ordered by order
// and then by the list's default order. Any other list is ErrUnknownList, and a day, which has no lists, is
// ErrBadParameter. The referrers leave out the host's own pages, which only a valid host has. The host is matched as in
// HostView. Order and page are as ParseOrder and ParsePage return them.
func HostList(
	store Store, host, name string, period Period, filter Filter, order Order, page Page,
) (ListView, error) {
	if _, ok := listDimensions[name]; !ok {
		return ListView{}, fmt.Errorf("%w: %s", ErrUnknownList, echoed(name))
	}

	if period.Day != 0 {
		return ListView{}, fmt.Errorf("%w: period %s, want a year or a month", ErrBadParameter, echoed(period.String()))
	}

	known, err := knownHost(store, host)
	if err != nil {
		return ListView{}, err
	}

	list, _, err := pagedList(store, known, period, filter, name, order, page)
	if err != nil {
		return ListView{}, err
	}

	return ListView{Filter: filter, Host: known, List: list, Period: period}, nil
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

	if rest := remainder(totals, counted); rest.Hits != 0 {
		rows = append(rows, Row{ListCounters: filter.listCounters(rest)})
	}

	return wholeList("status", rows, filter.listCounters(totals)), nil
}

// Returns the first page of the list called name of host over period under filter, at most limit rows in its default
// order, and what a read of the list counts.
func firstPage(
	store Store, host string, period Period, filter Filter, name string, limit int,
) (list *List, counted readCounts, err error) {
	return pagedList(store, host, period, filter, name, defaultOrders[name][0], Page{Limit: limit})
}

// Returns page of the list called name of host over period under filter, by order and then by the list's default order,
// and what a read of the list counts.
func pagedList(
	store Store, host string, period Period, filter Filter, name string, order Order, page Page,
) (list *List, counted readCounts, err error) {
	read := func(yield func(row Row)) (kvstore.Counts, error) {
		counted, err = breakdown(store, host, period, filter, listDimensions[name], yield)

		return counted.listed, err
	}

	rows, count, total, err := pageRows(read, slices.Concat([]Order{order}, defaultOrders[name]), page)
	if err != nil {
		return nil, readCounts{}, err
	}

	list = &List{Order: order, Page: page, RowCount: count, Rows: rows, Total: filter.listCounters(total)}

	return list, counted, nil
}

// Returns the rows breakdown yields and the sum of their counts.
func everyRow(
	store Store, host string, period Period, filter Filter, dimension kvstore.Dimension,
) (rows []Row, total kvstore.Counts, err error) {
	counted, err := breakdown(store, host, period, filter, dimension, func(row Row) { rows = append(rows, row) })

	return rows, counted.listed, err
}

// The sums of what a read of a dimension counts: the values listed, and the host's own pages, which the referrers leave
// out.
type readCounts struct {
	listed, ownPages kvstore.Counts
}

// Calls yield with a row for each value of dimension that counts something for host over period under filter, but for
// the host's own pages among the referrers, and returns the sums of both.
func breakdown(
	store Store, host string, period Period, filter Filter, dimension kvstore.Dimension, yield func(row Row),
) (readCounts, error) {
	var sums readCounts

	site := withoutPort(host)

	err := store.Breakdown(host, period.String(), kvstore.Filter(filter), func(value string, counts []kvstore.Counts) {
		if dimension == kvstore.Referrers && ownPage(value, site) {
			sums.ownPages.Add(counts[0])

			return
		}

		yield(Row{Key: value, ListCounters: filter.listCounters(counts[0])})
		sums.listed.Add(counts[0])
	}, dimension)

	return sums, err
}

// Returns a list of all of rows in the default order of the list called name.
func wholeList(name string, rows []Row, total ListCounters) *List {
	orders := defaultOrders[name]

	slices.SortFunc(rows, func(left, right Row) int { return compareRows(left, right, orders) })

	return &List{Order: orders[0], Limit: len(rows), RowCount: len(rows), Rows: rows, Total: total}
}
