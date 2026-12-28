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

// The dimensions of each paged list but the hosts, in the order listCounters takes their counters: the one whose values
// are the rows, then those that count only visits.
var listDimensions = map[string][]kvstore.Dimension{
	"referrers": {kvstore.Referrers},
	"urls":      {kvstore.URLs, kvstore.Entries, kvstore.Exits},
}

// ListCounters are what a row of a list or its total counts. Entries and Exits are the visits that began and that ended
// at a URL. An open visit has no exit yet. Only the row of a host has UniqueVisitors.
type ListCounters struct {
	Counters

	Entries        *int64 `json:"entries,omitempty"`
	Exits          *int64 `json:"exits,omitempty"`
	UniqueVisitors *int64 `json:"unique_visitors,omitempty"`
}

// Row is a value of a list with its counters and, only among the URLs of every host, its host.
type Row struct {
	Host *string `json:"host,omitempty"`
	Key  string  `json:"key"`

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

// ListView is the host, the period and the filter of a list, and a page of it. A list of the overview has no host.
type ListView struct {
	Filter Filter  `json:"filter"`
	Host   *string `json:"host,omitempty"`
	List   *List   `json:"list"`
	Period Period  `json:"period"`
}

// HostList returns page of the list called name, referrers or urls, of host over period under filter, ordered by order
// and then by the list's default order. Any other list is ErrUnknownList, and a day, which has no lists, is
// ErrBadParameter. The referrers leave out the host's own pages, which only a valid host has. The host is matched as in
// HostView. Order and page are as ParseHostOrder and ParsePage return them.
func HostList(
	store Store, host, name string, period Period, filter Filter, order Order, page Page,
) (ListView, error) {
	if err := checkBreakdown(name, period); err != nil {
		return ListView{}, err
	}

	known, err := knownHost(store, host)
	if err != nil {
		return ListView{}, err
	}

	list, _, err := pagedList(store, []string{known}, period, filter, name, breakdown, order, page)
	if err != nil {
		return ListView{}, err
	}

	return ListView{Filter: filter, Host: &known, List: list, Period: period}, nil
}

// OverviewList returns page of the list called name, hosts, referrers or urls, of every host together over period under
// filter, ordered by order and then by the list's default order. Any other list is ErrUnknownList, and a day, for any
// but the hosts, is ErrBadParameter. The rows are as in Overview. Order and page are as ParseOverviewOrder and
// ParsePage return them.
func OverviewList(store Store, name string, period Period, filter Filter, order Order, page Page) (ListView, error) {
	if name != "hosts" {
		if err := checkBreakdown(name, period); err != nil {
			return ListView{}, err
		}
	}

	hosts, err := hostsOver(store, period)
	if err != nil {
		return ListView{}, err
	}

	var list *List

	switch name {
	case "hosts":
		list, _, err = pagedHosts(store, hosts, period, filter, order, page)
	case "urls":
		list, _, err = pagedList(store, hosts, period, filter, name, breakdownByHost, order, page)
	default:
		list, _, err = pagedList(store, hosts, period, filter, name, breakdown, order, page)
	}

	if err != nil {
		return ListView{}, err
	}

	return ListView{Filter: filter, List: list, Period: period}, nil
}

// Returns ErrUnknownList unless name is referrers or urls, and ErrBadParameter for a day, which has neither.
func checkBreakdown(name string, period Period) error {
	if _, ok := listDimensions[name]; !ok {
		return fmt.Errorf("%w: %s", ErrUnknownList, echoed(name))
	}

	if period.Day != 0 {
		return fmt.Errorf("%w: period %s, want a year or a month", ErrBadParameter, echoed(period.String()))
	}

	return nil
}

// Returns the kinds of client of hosts over period under filter.
func clients(store Store, hosts []string, period Period, filter Filter) (*List, error) {
	rows, total, err := everyRow(store, hosts, period, filter, kvstore.ClientKinds)
	if err != nil {
		return nil, err
	}

	return wholeList("clients", rows, filter.listCounters(total)), nil
}

// Returns the status codes of hosts over period under filter. The lines with no status, which totals count and no code
// does, are a row with no key.
func statusCodes(store Store, hosts []string, period Period, filter Filter, totals kvstore.Counts) (*List, error) {
	rows, counted, err := everyRow(store, hosts, period, filter, kvstore.StatusCodes)
	if err != nil {
		return nil, err
	}

	if rest := remainder(totals, counted); rest.Hits != 0 {
		rows = append(rows, Row{ListCounters: filter.listCounters(rest)})
	}

	return wholeList("status", rows, filter.listCounters(totals)), nil
}

// Returns page of the list of hosts over period under filter, by order and then by the default order, and what all of
// them count. The unique visitors, slow to read, are read only for the rows returned unless they order the list.
func pagedHosts(
	store Store, hosts []string, period Period, filter Filter, order Order, page Page,
) (list *List, counted kvstore.Counts, err error) {
	unique := make([]*int64, len(hosts)) // of each host, kept from one read to the next

	read := func(yield func(row Row)) error {
		var sum kvstore.Counts

		for place, host := range hosts {
			counts, err := store.Totals(host, period.String(), kvstore.Filter(filter))
			if err != nil {
				return err
			}

			sum.Add(counts)

			if counts == (kvstore.Counts{}) {
				continue
			}

			row := Row{Key: host, Counters: filter.counters(counts)}

			if order.Column == UniqueVisitors && unique[place] == nil {
				if unique[place], err = uniqueVisitors(store, period, filter, host); err != nil {
					return err
				}
			}

			row.UniqueVisitors = unique[place]

			yield(row)
		}

		counted = sum

		return nil
	}

	rows, count, err := pageRows(read, slices.Concat([]Order{order}, defaultOrders["hosts"]), page)
	if err != nil {
		return nil, kvstore.Counts{}, err
	}

	for place, row := range rows {
		if row.UniqueVisitors != nil {
			continue
		}

		if rows[place].UniqueVisitors, err = uniqueVisitors(store, period, filter, row.Key); err != nil {
			return nil, kvstore.Counts{}, err
		}
	}

	total := ListCounters{Counters: filter.counters(counted)}

	return &List{Order: order, Page: page, RowCount: count, Rows: rows, Total: total}, counted, nil
}

// Returns the first page of the list called name of hosts over period under filter, at most limit rows in its default
// order, and what a read of the list counts.
func firstPage(
	store Store, hosts []string, period Period, filter Filter, name string, readRows rowReader, limit int,
) (list *List, counted readCounts, err error) {
	return pagedList(store, hosts, period, filter, name, readRows, defaultOrders[name][0], Page{Limit: limit})
}

// Returns page of the list called name of hosts over period under filter, by order and then by the list's default
// order, and what a read of the list counts.
func pagedList(
	store Store, hosts []string, period Period, filter Filter, name string, readRows rowReader, order Order, page Page,
) (list *List, counted readCounts, err error) {
	dimensions := listDimensions[name]
	if !filter.countsVisits() {
		dimensions = dimensions[:1]
	}

	read := func(yield func(row Row)) error {
		counted, err = readRows(store, hosts, period, filter, yield, dimensions...)

		return err
	}

	rows, count, err := pageRows(read, slices.Concat([]Order{order}, defaultOrders[name]), page)
	if err != nil {
		return nil, readCounts{}, err
	}

	list = &List{Order: order, Page: page, RowCount: count, Rows: rows, Total: filter.listCounters(counted.listed...)}

	return list, counted, nil
}

// Returns, in no order, a row for each value that dimension counts for hosts together over period under filter, and the
// sum of all.
func everyRow(
	store Store, hosts []string, period Period, filter Filter, dimension kvstore.Dimension,
) (rows []Row, total kvstore.Counts, err error) {
	sums := map[string]kvstore.Counts{}

	add := func(value, _ string, counts []kvstore.Counts) {
		sum := sums[value]
		sum.Add(counts[0])
		sums[value] = sum

		total.Add(counts[0])
	}

	for _, host := range hosts {
		err := store.Breakdown([]string{host}, period.String(), kvstore.Filter(filter), add, dimension)
		if err != nil {
			return nil, kvstore.Counts{}, err
		}
	}

	for value, sum := range sums {
		rows = append(rows, Row{Key: value, ListCounters: filter.listCounters(sum)})
	}

	return rows, total, nil
}

// The sums of what a read counts: the values read, in each dimension, and apart, each host's own pages, which the
// referrers leave out.
type readCounts struct {
	listed   []kvstore.Counts
	ownPages kvstore.Counts
}

// A reader of a list's rows: breakdown or breakdownByHost.
type rowReader func(
	store Store, hosts []string, period Period, filter Filter, yield func(row Row), dimensions ...kvstore.Dimension,
) (readCounts, error)

// Calls yield with a row for each value that the first of dimensions counts for hosts together over period under
// filter, but for each host's own pages among the referrers. Returns the sums of both, with the values that only the
// other dimensions count.
func breakdown(
	store Store, hosts []string, period Period, filter Filter, yield func(row Row), dimensions ...kvstore.Dimension,
) (readCounts, error) {
	var (
		last, site string // the host read last, with its port and without it
		key        string // the value being added up
		sum        []kvstore.Counts
	)

	sums := readCounts{listed: make([]kvstore.Counts, len(dimensions))}

	finish := func() {
		addCounts(sums.listed, sum)

		// A visit open when the store's zone changed can have its exit in a month that does not count its last page.
		if len(sum) != 0 && sum[0] != (kvstore.Counts{}) {
			yield(Row{Key: key, ListCounters: filter.listCounters(sum...)})
		}
	}

	add := func(value, host string, counts []kvstore.Counts) {
		if host != last {
			last, site = host, withoutPort(host)
		}

		if dimensions[0] == kvstore.Referrers && ownPage(value, site) {
			sums.ownPages.Add(counts[0])

			return
		}

		if value != key {
			finish()

			key, sum = value, sum[:0]
		}

		if len(sum) == 0 {
			sum = append(sum, counts...)
		} else {
			addCounts(sum, counts)
		}
	}

	err := store.Breakdown(hosts, period.String(), kvstore.Filter(filter), add, dimensions...)
	if err != nil {
		return readCounts{}, err
	}

	finish()

	return sums, nil
}

// Does for the URLs what breakdown does, with each host's paths in rows of their own, which carry the host. Reading one
// host at a time takes less time and memory than all together.
func breakdownByHost(
	store Store, hosts []string, period Period, filter Filter, yield func(row Row), dimensions ...kvstore.Dimension,
) (readCounts, error) {
	sums := readCounts{listed: make([]kvstore.Counts, len(dimensions))}

	for _, host := range hosts {
		yieldOfHost := func(row Row) {
			row.Host = &host
			yield(row)
		}

		counted, err := breakdown(store, []string{host}, period, filter, yieldOfHost, dimensions...)
		if err != nil {
			return readCounts{}, err
		}

		addCounts(sums.listed, counted.listed)
	}

	return sums, nil
}

// Adds each of counts to the one of sums in its place.
func addCounts(sums, counts []kvstore.Counts) {
	for place, one := range counts {
		sums[place].Add(one)
	}
}

// Returns a list of all of rows in the default order of the list called name.
func wholeList(name string, rows []Row, total ListCounters) *List {
	orders := defaultOrders[name]

	slices.SortFunc(rows, func(left, right Row) int { return compareRows(left, right, orders) })

	return &List{Order: orders[0], Limit: len(rows), RowCount: len(rows), Rows: rows, Total: total}
}
