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

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// Returns the key and the hits of each row of list, in order.
func keysAndHits(list *List) string {
	rows := make([]string, len(list.Rows))
	for place, row := range list.Rows {
		rows[place] = fmt.Sprint(row.Key, " ", row.Hits)
	}

	return strings.Join(rows, ", ")
}

// A list in JSON holds its order and its page beside its rows, null for a counter that does not apply and "" for the
// key of a row that has none.
func TestListMarshalJSON(t *testing.T) {
	entries, exits, pages, visits := int64(2), int64(3), int64(5), int64(6)

	list := List{
		Column: Pages, Direction: Descending, Limit: 7, Offset: 8, RowCount: 9,
		Rows:  []Row{{Key: "/", Bandwidth: 10, Hits: 11}, {}},
		Total: ListCounters{Bandwidth: 1, Hits: 4, Pages: &pages, Visits: &visits, Entries: &entries, Exits: &exits},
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

// The clients come by hits, the most first, and ties by kind. Their total is the sum of their counters, and neither it
// nor a row has visits.
func TestClients(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{kvstore.ClientKinds: {
		{"mobile", kvstore.Counts{HitBandwidth: 100, Hits: 2, Pages: 2, Visits: 9}},
		{"desktop", kvstore.Counts{HitBandwidth: 10, Hits: 5, Pages: 3, Visits: 9}},
		{"bot", kvstore.Counts{HitBandwidth: 1, Hits: 2, Pages: 1, Visits: 9}},
	}}}

	list, err := clients(store, site, monthOf(base), Filter{})
	if err != nil {
		t.Fatal(err)
	}

	want := `{"sort":"hits","dir":"desc","limit":3,"offset":0,"row_count":3,"rows":[` +
		`{"key":"desktop","bandwidth":10,"hits":5,"pages":3,"visits":null,"entries":null,"exits":null},` +
		`{"key":"bot","bandwidth":1,"hits":2,"pages":1,"visits":null,"entries":null,"exits":null},` +
		`{"key":"mobile","bandwidth":100,"hits":2,"pages":2,"visits":null,"entries":null,"exits":null}],` +
		`"total":{"bandwidth":111,"hits":9,"pages":6,"visits":null,"entries":null,"exits":null}}`

	if got, err := json.Marshal(list); err != nil || string(got) != want {
		t.Errorf("the clients are %s, %v, want %s", got, err, want)
	}
}

// The status codes come in order, after a row with no key for the hits of the totals that no code has, if any. Its
// bandwidth is never negative, and a difference of only bytes, as capped counters give, is no row.
func TestStatusCodes(t *testing.T) {
	codes := []valueCounts{
		{"200", kvstore.Counts{HitBandwidth: 10, Hits: 2, PageBandwidth: 5, Pages: 1}},
		{"404", kvstore.Counts{HitBandwidth: 20, Hits: 3}},
	}

	const (
		codeRows = `{"key":"200","bandwidth":10,"hits":2,"pages":1,"visits":null,"entries":null,"exits":null},` +
			`{"key":"404","bandwidth":20,"hits":3,"pages":0,"visits":null,"entries":null,"exits":null}`
		head = `{"sort":"key","dir":"asc","limit":%d,"offset":0,"row_count":%[1]d,"rows":[%s],` +
			`"total":{"bandwidth":%d,"hits":%d,"pages":%d,"visits":null,"entries":null,"exits":null}}`
		noKey = `{"key":"","bandwidth":%d,"hits":%d,"pages":%d,"visits":null,"entries":null,"exits":null}`
	)

	for _, tc := range []struct {
		codes  []valueCounts
		totals kvstore.Counts
		want   string
	}{
		{
			codes,
			kvstore.Counts{HitBandwidth: 30, Hits: 5, PageBandwidth: 5, Pages: 1, Visits: 1},
			fmt.Sprintf(head, 2, codeRows, 30, 5, 1),
		},
		{
			codes,
			kvstore.Counts{HitBandwidth: 37, Hits: 9, PageBandwidth: 8, Pages: 3, Visits: 1},
			fmt.Sprintf(head, 3, fmt.Sprintf(noKey, 7, 4, 2)+","+codeRows, 37, 9, 3),
		},
		{
			codes,
			kvstore.Counts{HitBandwidth: 31, Hits: 5, PageBandwidth: 5, Pages: 1},
			fmt.Sprintf(head, 2, codeRows, 31, 5, 1),
		},
		{
			codes,
			kvstore.Counts{HitBandwidth: 29, Hits: 6, PageBandwidth: 5, Pages: 1},
			fmt.Sprintf(head, 3, fmt.Sprintf(noKey, 0, 1, 0)+","+codeRows, 29, 6, 1),
		},
		{nil, kvstore.Counts{Hits: 4}, fmt.Sprintf(head, 1, fmt.Sprintf(noKey, 0, 4, 0), 0, 4, 0)},
		{nil, kvstore.Counts{}, fmt.Sprintf(head, 0, "", 0, 0, 0)},
	} {
		store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{kvstore.StatusCodes: tc.codes}}

		list, err := statusCodes(store, site, monthOf(base), Filter{}, tc.totals)
		if err != nil {
			t.Fatal(err)
		}

		if got, err := json.Marshal(list); err != nil || string(got) != tc.want {
			t.Errorf("the status codes of the totals %+v are %s, %v, want %s", tc.totals, got, err, tc.want)
		}
	}
}

// Files have no pages in a row or in the total.
func TestStatusCodesOfFiles(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{
		kvstore.StatusCodes: {{"200", kvstore.Counts{Hits: 1}}},
	}}

	list, err := statusCodes(store, site, monthOf(base), Filter{Kind: kvstore.FileKind}, kvstore.Counts{Hits: 2})
	if err != nil {
		t.Fatal(err)
	}

	for place, counters := range []ListCounters{list.Rows[0].ListCounters, list.Rows[1].ListCounters, list.Total} {
		if want := (ListCounters{Hits: []int64{1, 1, 2}[place]}); counters != want {
			t.Errorf("counters %d of the status codes of files are %+v, want %+v", place, counters, want)
		}
	}
}

// The first page of the referrers or the URLs has the rows with the most pages, ties by hits and then by key, at most
// as many as asked. Its total and its row count are those of every row.
func TestFirstPage(t *testing.T) {
	values := []valueCounts{
		{"a", kvstore.Counts{HitBandwidth: 1, Hits: 9}},
		{"c", kvstore.Counts{HitBandwidth: 10, Hits: 2, Pages: 2, Visits: 9}},
		{"b", kvstore.Counts{HitBandwidth: 100, Hits: 2, Pages: 2, Visits: 9}},
		{"d", kvstore.Counts{HitBandwidth: 1000, Hits: 3, Pages: 2}},
	}

	const (
		head = `{"sort":"pages","dir":"desc","limit":%d,"offset":0,"row_count":4,"rows":[%s],` +
			`"total":{"bandwidth":1111,"hits":16,"pages":6,"visits":null,"entries":null,"exits":null}}`
		noPages   = `{"key":"a","bandwidth":1,"hits":9,"pages":0,"visits":null,"entries":null,"exits":null}`
		tiedFirst = `{"key":"b","bandwidth":100,"hits":2,"pages":2,"visits":null,"entries":null,"exits":null}`
		tiedLast  = `{"key":"c","bandwidth":10,"hits":2,"pages":2,"visits":null,"entries":null,"exits":null}`
		mostHits  = `{"key":"d","bandwidth":1000,"hits":3,"pages":2,"visits":null,"entries":null,"exits":null}`
	)

	for name, dimension := range map[string]kvstore.Dimension{
		"referrers": kvstore.Referrers, "urls": kvstore.URLs,
	} {
		store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{dimension: values}}

		for limit, rows := range map[int]string{
			1: mostHits,
			3: mostHits + "," + tiedFirst + "," + tiedLast,
			5: mostHits + "," + tiedFirst + "," + tiedLast + "," + noPages,
		} {
			list, _, err := firstPage(store, site, monthOf(base), Filter{}, name, limit)
			if err != nil {
				t.Fatal(err)
			}

			want := fmt.Sprintf(head, limit, rows)
			if got, err := json.Marshal(list); err != nil || string(got) != want {
				t.Errorf("the first %d %s are %s, %v, want %s", limit, name, got, err, want)
			}
		}
	}
}

// The first page of files has no pages in a row or in the total, so its rows come by hits. It still names the default
// order.
func TestFirstPageOfFiles(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{kvstore.URLs: {
		{"/a.css", kvstore.Counts{Hits: 1, Pages: 9}}, {"/b.css", kvstore.Counts{Hits: 2}},
	}}}

	list, _, err := firstPage(store, site, monthOf(base), Filter{Kind: kvstore.FileKind}, "urls", 2)
	if err != nil {
		t.Fatal(err)
	}

	if order := (Order{Pages, Descending}); list.Order != order {
		t.Errorf("the first files say they come by %v, want the default order, %v", list.Order, order)
	}

	want := []Row{{Key: "/b.css", Hits: 2}, {Key: "/a.css", Hits: 1}}
	if total := (ListCounters{Hits: 3}); !slices.Equal(list.Rows, want) || list.Total != total {
		t.Errorf("the first files are %+v of %+v, want %+v of %+v", list.Rows, list.Total, want, total)
	}
}

// A list comes by the order asked, either way, and ties by its default order. By a counter that does not apply, every
// row ties. The answer names the order and the page asked.
func TestPagedList(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{kvstore.URLs: {
		{"/a", kvstore.Counts{HitBandwidth: 30, Hits: 2, Pages: 1}},
		{"/b", kvstore.Counts{HitBandwidth: 10, Hits: 5, Pages: 2}},
		{"/c", kvstore.Counts{HitBandwidth: 30, Hits: 5, Pages: 1}},
		{"/d", kvstore.Counts{HitBandwidth: 20, Hits: 9}},
	}}}

	for order, want := range map[Order]string{
		{Bandwidth, Ascending}:  "/b 5, /d 9, /c 5, /a 2",
		{Bandwidth, Descending}: "/c 5, /a 2, /d 9, /b 5",
		{Entries, Descending}:   "/b 5, /c 5, /a 2, /d 9",
		{Exits, Ascending}:      "/b 5, /c 5, /a 2, /d 9",
		{Hits, Ascending}:       "/a 2, /b 5, /c 5, /d 9",
		{Hits, Descending}:      "/d 9, /b 5, /c 5, /a 2",
		{Key, Ascending}:        "/a 2, /b 5, /c 5, /d 9",
		{Key, Descending}:       "/d 9, /c 5, /b 5, /a 2",
		{Pages, Ascending}:      "/d 9, /c 5, /a 2, /b 5",
		{Pages, Descending}:     "/b 5, /c 5, /a 2, /d 9",
	} {
		rows := strings.Split(want, ", ")

		for offset := range 5 {
			page := Page{Limit: 2, Offset: offset}

			list, _, err := pagedList(store, site, monthOf(base), Filter{}, "urls", order, page)
			if err != nil {
				t.Fatal(err)
			}

			part := strings.Join(rows[offset:min(offset+2, 4)], ", ")
			if got := keysAndHits(list); got != part || list.Order != order || list.Page != page ||
				list.RowCount != 4 || list.Total.Hits != 21 {
				t.Errorf("%+v by %v is %s in %+v, want %s of 4 rows and 21 hits", page, order, got, list, part)
			}
		}
	}
}

// The referrers leave the host's own pages out of their rows, row count and total. The URLs keep them.
func TestPagedListOwnPages(t *testing.T) {
	values := []valueCounts{
		{"http://www.example.com/", kvstore.Counts{HitBandwidth: 50, Hits: 5, Pages: 5}},
		{"https://example.com/a", kvstore.Counts{HitBandwidth: 40, Hits: 4, Pages: 4}},
		{"https://example.org/", kvstore.Counts{HitBandwidth: 30, Hits: 3, Pages: 1}},
	}
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{kvstore.Referrers: values, kvstore.URLs: values}}

	for _, tc := range []struct {
		name, rows string
		count      int
		total      string
	}{
		{
			"referrers", "https://example.org/ 3", 1,
			`{"bandwidth":30,"hits":3,"pages":1,"visits":null,"entries":null,"exits":null}`,
		},
		{
			"urls", "http://www.example.com/ 5, https://example.com/a 4, https://example.org/ 3", 3,
			`{"bandwidth":120,"hits":12,"pages":10,"visits":null,"entries":null,"exits":null}`,
		},
	} {
		order, page := Order{Bandwidth, Descending}, Page{Limit: 9}

		list, _, err := pagedList(store, site+":8443", monthOf(base), Filter{}, tc.name, order, page)
		if err != nil {
			t.Fatal(err)
		}

		total, err := json.Marshal(list.Total)
		if got := keysAndHits(list); got != tc.rows || list.RowCount != tc.count || string(total) != tc.total {
			t.Errorf("the %s are %s, %d rows of %s, %v, want %s, %d rows of %s", tc.name, got, list.RowCount, total,
				err, tc.rows, tc.count, tc.total)
		}
	}
}

// HostList matches the host in any case, reads its list over the period under the filter and returns both with the page
// asked.
func TestHostList(t *testing.T) {
	filter := Filter{Audience: kvstore.Bots, Status: kvstore.AllStatuses}
	order, page := Order{Key, Descending}, Page{Limit: 1, Offset: 1}

	for name, dimension := range map[string]kvstore.Dimension{
		"referrers": kvstore.Referrers, "urls": kvstore.URLs,
	} {
		for period, text := range map[Period]string{yearOf(base): "2000", monthOf(base): "2000-01"} {
			store := &fixedStore{hosts: []string{"example.org", site}, values: map[kvstore.Dimension][]valueCounts{
				dimension: {
					{"a", kvstore.Counts{Hits: 1}}, {"b", kvstore.Counts{Hits: 2}}, {"c", kvstore.Counts{Hits: 3}},
				},
			}}

			got, err := HostList(store, "Example.COM", name, period, filter, order, page)
			if err != nil {
				t.Fatal(err)
			}

			if rows := keysAndHits(got.List); rows != "b 2" || got.List.Order != order || got.List.Page != page ||
				got.Filter != filter || got.Host != site || got.Period != period {
				t.Errorf("HostList of the %s over %s = %+v with the rows %s, want b 2 and what was asked", name, text,
					got, rows)
			}

			want := storeRead{
				method: "Breakdown", host: site, period: text, filter: kvstore.Filter(filter), dimension: dimension,
			}
			if read := store.asked[len(store.asked)-1]; len(store.asked) != 2 || read != want {
				t.Errorf("HostList of the %s over %s asked %+v, want the hosts and %+v", name, text, store.asked, want)
			}
		}
	}
}

// HostList refuses a list that is none of a host's paged ones and then a day, before it reads the store, and then a
// host the store has no data of.
func TestHostListRefuses(t *testing.T) {
	for _, tc := range []struct {
		host, name string
		period     Period
		kind       error
		want       string
		reads      int
	}{
		{site, "", monthOf(base), ErrUnknownList, `query: unknown list: ""`, 0},
		{site, "clients", monthOf(base), ErrUnknownList, `query: unknown list: "clients"`, 0},
		{"x", "hosts", dayOf(base), ErrUnknownList, `query: unknown list: "hosts"`, 0},
		{
			"x", "urls", dayOf(base), ErrBadParameter,
			`query: bad parameter: period "2000-01-01", want a year or a month`, 0,
		},
		{"x", "urls", yearOf(base), ErrUnknownHost, `query: unknown host: "x"`, 1},
	} {
		store := &fixedStore{hosts: []string{site}}

		got, err := HostList(store, tc.host, tc.name, tc.period, Filter{}, Order{Pages, Descending}, Page{Limit: 1})
		if !errors.Is(err, tc.kind) || err.Error() != tc.want || got != (ListView{}) || len(store.asked) != tc.reads {
			t.Errorf("HostList of %q of %s = %+v, %v after %d reads, want %s after %d", tc.name, tc.host, got, err,
				len(store.asked), tc.want, tc.reads)
		}
	}
}

// HostList returns the failure of any of its reads of the store as it is, and no list.
func TestHostListFails(t *testing.T) {
	for failing := 1; failing <= 2; failing++ {
		store := &fixedStore{failing: failing, hosts: []string{site}}

		got, err := HostList(store, site, "urls", yearOf(base), Filter{}, Order{Pages, Descending}, Page{Limit: 1})
		if err != errStore || got != (ListView{}) {
			t.Errorf("HostList whose read %d fails = %+v, %v, want only %v", failing, got, err, errStore)
		}
	}
}

// A list's view in JSON holds each of its parts by name.
func TestListViewJSON(t *testing.T) {
	view := ListView{Host: site, List: &List{RowCount: 2}, Period: monthOf(base)}

	want := `{"filter":{"audience":"humans","kind":"all","status":"correct"},"host":"example.com",` +
		`"list":{"sort":"","dir":"","limit":0,"offset":0,"row_count":2,"rows":[],` +
		`"total":{"bandwidth":0,"hits":0,"pages":null,"visits":null,"entries":null,"exits":null}},"period":"2000-01"}`

	if got, err := json.Marshal(view); err != nil || string(got) != want {
		t.Errorf("JSON of %+v is %s, %v, want %s", view, got, err, want)
	}
}

// A failed read of a first page gives its error, no list and no counts.
func TestFirstPageFails(t *testing.T) {
	store := &fixedStore{failing: 1, values: map[kvstore.Dimension][]valueCounts{
		kvstore.URLs: {{"/", kvstore.Counts{Hits: 1}}},
	}}

	got, counted, err := firstPage(store, site, monthOf(base), Filter{}, "urls", 1)
	if err != errStore || got != nil || counted != (readCounts{}) {
		t.Errorf("a first page whose read fails = %+v, %+v, %v, want only %v", got, counted, err, errStore)
	}
}

// A failed read of the clients gives its error and no list.
func TestClientsFails(t *testing.T) {
	store := &fixedStore{failing: 1, values: map[kvstore.Dimension][]valueCounts{
		kvstore.ClientKinds: {{"bot", kvstore.Counts{Hits: 1}}},
	}}

	if got, err := clients(store, site, monthOf(base), Filter{}); err != errStore || got != nil {
		t.Errorf("clients whose read fails = %+v, %v, want only %v", got, err, errStore)
	}
}

// A failed read of the status codes gives its error and no list.
func TestStatusCodesFails(t *testing.T) {
	store := &fixedStore{failing: 1, values: map[kvstore.Dimension][]valueCounts{
		kvstore.StatusCodes: {{"200", kvstore.Counts{Hits: 1}}},
	}}

	got, err := statusCodes(store, site, monthOf(base), Filter{}, kvstore.Counts{})
	if err != errStore || got != nil {
		t.Errorf("status codes whose read fails = %+v, %v, want only %v", got, err, errStore)
	}
}
