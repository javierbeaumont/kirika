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
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ErrUnknownList is the error of a list that is none of the paged ones.
var ErrUnknownList = errors.New("query: unknown list")

// Column is what orders a list: the host or the key of its rows, or one of their counters.
type Column string

// Columns.
const (
	Bandwidth      Column = "bandwidth"
	Entries        Column = "entries"
	Exits          Column = "exits"
	Hits           Column = "hits"
	Host           Column = "host"
	Key            Column = "key"
	Pages          Column = "pages"
	UniqueVisitors Column = "unique_visitors"
	Visits         Column = "visits"
)

// Direction is the way a column orders a list.
type Direction string

// Directions.
const (
	Ascending  Direction = "asc"
	Descending Direction = "desc"
)

// Order is the column that orders a list and its direction.
type Order struct {
	Column    Column    `json:"sort"`
	Direction Direction `json:"dir"`
}

// The columns a request can order each paged list of a host by.
var hostColumns = map[string][]Column{
	"referrers": {Bandwidth, Hits, Key, Pages},
	"urls":      {Bandwidth, Entries, Exits, Hits, Key, Pages},
}

// The columns a request can order each paged list of the overview by.
var overviewColumns = map[string][]Column{
	"hosts":     {Bandwidth, Hits, Key, Pages, UniqueVisitors, Visits},
	"referrers": hostColumns["referrers"],
	"urls":      {Bandwidth, Entries, Exits, Hits, Host, Key, Pages},
}

// The default orders of each list, each breaking the ties of the one before.
var defaultOrders = map[string][]Order{
	"clients":   {{Hits, Descending}, {Key, Ascending}},
	"hosts":     {{Pages, Descending}, {Hits, Descending}, {Key, Ascending}},
	"referrers": {{Pages, Descending}, {Hits, Descending}, {Key, Ascending}},
	"status":    {{Key, Ascending}},
	"urls":      {{Pages, Descending}, {Hits, Descending}, {Key, Ascending}, {Host, Ascending}},
}

// ParseHostOrder returns the order of a paged list of HostList that sort and dir name: one of the list's columns, and
// asc or desc. "" names the list's default column, and as the direction asc for the key and desc for a counter. Any
// other list is ErrUnknownList.
func ParseHostOrder(list, sort, dir string) (Order, error) {
	return parseOrder(hostColumns, list, sort, dir)
}

// ParseOverviewOrder does for the paged lists of OverviewList what ParseHostOrder does for those of HostList. With no
// dir, the host ascends too.
func ParseOverviewOrder(list, sort, dir string) (Order, error) {
	return parseOrder(overviewColumns, list, sort, dir)
}

// Returns the order of the list called list, one of listColumns, that sort and dir name.
func parseOrder(listColumns map[string][]Column, list, sort, dir string) (Order, error) {
	columns, ok := listColumns[list]
	if !ok {
		return Order{}, fmt.Errorf("%w: %s", ErrUnknownList, echoed(list))
	}

	order := defaultOrders[list][0]

	switch {
	case sort == "":
	case slices.Contains(columns, Column(sort)):
		order.Column = Column(sort)
	default:
		return Order{}, fmt.Errorf("%w: sort %s, want one of %v", ErrBadParameter, echoed(sort), columns)
	}

	switch Direction(dir) {
	case "":
		if order.Column == Host || order.Column == Key {
			order.Direction = Ascending
		}
	case Ascending, Descending:
		order.Direction = Direction(dir)
	default:
		return Order{}, fmt.Errorf("%w: dir %s, want %s or %s", ErrBadParameter, echoed(dir), Ascending, Descending)
	}

	return order, nil
}

// Compares two rows by the first of orders that tells them apart.
func compareRows(left, right Row, orders []Order) int {
	for _, order := range orders {
		var compared int

		switch order.Column {
		case Bandwidth:
			compared = cmp.Compare(left.Bandwidth, right.Bandwidth)
		case Entries:
			compared = compareOptional(left.Entries, right.Entries)
		case Exits:
			compared = compareOptional(left.Exits, right.Exits)
		case Hits:
			compared = cmp.Compare(left.Hits, right.Hits)
		case Host:
			compared = compareOptional(left.Host, right.Host)
		case Pages:
			compared = compareOptional(left.Pages, right.Pages)
		case UniqueVisitors:
			compared = compareOptional(left.UniqueVisitors, right.UniqueVisitors)
		case Visits:
			compared = compareOptional(left.Visits, right.Visits)
		default:
			compared = strings.Compare(left.Key, right.Key)
		}

		if order.Direction == Descending {
			compared = -compared
		}

		if compared != 0 {
			return compared
		}
	}

	return 0
}

// Compares two values. Nil ties with any.
func compareOptional[Value cmp.Ordered](left, right *Value) int {
	if left == nil || right == nil {
		return 0
	}

	return cmp.Compare(*left, *right)
}
