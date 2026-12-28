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
	"reflect"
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

// A list in JSON holds its order and its page beside its rows, and "" for the key of a row that has none. A row leaves
// out the host and the counters it does not have.
func TestListMarshalJSON(t *testing.T) {
	entries, exits, pages, visits := int64(2), int64(3), int64(5), int64(6)

	list := List{
		Column: Pages, Direction: Descending, Limit: 7, Offset: 8, RowCount: 9,
		Rows:  []Row{{Host: new(site), Key: "/", Bandwidth: 10, Hits: 11}, {}},
		Total: ListCounters{Bandwidth: 1, Hits: 4, Pages: &pages, Visits: &visits, Entries: &entries, Exits: &exits},
	}

	want := `{"sort":"pages","dir":"desc","limit":7,"offset":8,"row_count":9,` +
		`"rows":[{"host":"example.com","key":"/","bandwidth":10,"hits":11},{"key":"","bandwidth":0,"hits":0}],` +
		`"total":{"bandwidth":1,"hits":4,"pages":5,"visits":6,"entries":2,"exits":3}}`

	got, err := json.Marshal(list)
	if err != nil || string(got) != want {
		t.Errorf("JSON %s, %v, want %s", got, err, want)
	}
}

// A list with no rows holds an empty array in JSON, whether its rows are nil or empty.
func TestListMarshalJSONNoRows(t *testing.T) {
	const want = `{"sort":"","dir":"","limit":0,"offset":0,"row_count":0,"rows":[],` +
		`"total":{"bandwidth":0,"hits":0}}`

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

	list, err := clients(store, []string{site}, monthOf(base), Filter{})
	if err != nil {
		t.Fatal(err)
	}

	want := `{"sort":"hits","dir":"desc","limit":3,"offset":0,"row_count":3,"rows":[` +
		`{"key":"desktop","bandwidth":10,"hits":5,"pages":3},` +
		`{"key":"bot","bandwidth":1,"hits":2,"pages":1},` +
		`{"key":"mobile","bandwidth":100,"hits":2,"pages":2}],` +
		`"total":{"bandwidth":111,"hits":9,"pages":6}}`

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
		codeRows = `{"key":"200","bandwidth":10,"hits":2,"pages":1},` +
			`{"key":"404","bandwidth":20,"hits":3,"pages":0}`
		head = `{"sort":"key","dir":"asc","limit":%d,"offset":0,"row_count":%[1]d,"rows":[%s],` +
			`"total":{"bandwidth":%d,"hits":%d,"pages":%d}}`
		noKey = `{"key":"","bandwidth":%d,"hits":%d,"pages":%d}`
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

		list, err := statusCodes(store, []string{site}, monthOf(base), Filter{}, tc.totals)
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

	files := Filter{Kind: kvstore.FileKind}

	list, err := statusCodes(store, []string{site}, monthOf(base), files, kvstore.Counts{Hits: 2})
	if err != nil {
		t.Fatal(err)
	}

	for place, counters := range []ListCounters{list.Rows[0].ListCounters, list.Rows[1].ListCounters, list.Total} {
		if want := (ListCounters{Hits: []int64{1, 1, 2}[place]}); counters != want {
			t.Errorf("counters %d of the status codes of files are %+v, want %+v", place, counters, want)
		}
	}
}

// The first hosts have the most pages, ties by hits and then by name. A host that counts nothing is no row, and one
// with only bytes is. The total is that of every host. The unique visitors are read only for the rows, and only where
// they apply. Every read is of the period and the filter.
func TestFirstHosts(t *testing.T) {
	hosts := []string{"a", "b", "c", "d", "e", "f"}
	store := &fixedStore{
		hostTotals: map[string]kvstore.Counts{
			"a": {HitBandwidth: 1, Hits: 5, Pages: 1, Visits: 1},
			"b": {},
			"f": {HitBandwidth: 16},
			"c": {HitBandwidth: 2, Hits: 3, Pages: 2, Visits: 1},
			"d": {HitBandwidth: 4, Hits: 3, Pages: 2, Visits: 2},
			"e": {HitBandwidth: 8, Hits: 4, Pages: 2},
		},
		hostUnique: map[string]uint64{"a": 1, "c": 3, "d": 4, "e": 5, "f": 6},
	}

	for _, tc := range []struct {
		filter      Filter
		limit       int
		rows, total string
		unique      string // the hosts whose unique visitors are read
	}{
		{
			Filter{},
			3,
			`{"key":"e","bandwidth":8,"hits":4,"pages":2,"visits":0,"unique_visitors":5},` +
				`{"key":"c","bandwidth":2,"hits":3,"pages":2,"visits":1,"unique_visitors":3},` +
				`{"key":"d","bandwidth":4,"hits":3,"pages":2,"visits":2,"unique_visitors":4}`,
			`{"bandwidth":31,"hits":15,"pages":7,"visits":4}`, "ecd",
		},
		{
			Filter{Status: kvstore.Errors},
			1, `{"key":"e","bandwidth":8,"hits":4,"pages":2,"unique_visitors":5}`,
			`{"bandwidth":31,"hits":15,"pages":7}`, "e",
		},
		{
			Filter{Kind: kvstore.FileKind},
			9,
			`{"key":"a","bandwidth":1,"hits":5},{"key":"e","bandwidth":8,"hits":4},` +
				`{"key":"c","bandwidth":2,"hits":3},{"key":"d","bandwidth":4,"hits":3},` +
				`{"key":"f","bandwidth":16,"hits":0}`,
			`{"bandwidth":31,"hits":15}`, "",
		},
	} {
		store.asked = nil

		list, counted, err := firstHosts(store, hosts, monthOf(base), tc.filter, tc.limit)
		if want := (kvstore.Counts{HitBandwidth: 31, Hits: 15, Pages: 7, Visits: 4}); err != nil || counted != want {
			t.Fatalf("the first hosts under %+v count %+v, %v, want %+v", tc.filter, counted, err, want)
		}

		want := fmt.Sprintf(`{"sort":"pages","dir":"desc","limit":%d,"offset":0,"row_count":5,"rows":[%s],"total":%s}`,
			tc.limit, tc.rows, tc.total)
		if got, err := json.Marshal(list); err != nil || string(got) != want {
			t.Errorf("the first hosts under %+v are %s, %v, want %s", tc.filter, got, err, want)
		}

		unique := ""

		for _, read := range store.asked {
			if read.method == "Unique" {
				unique += read.host
			}

			if read.period != "2000-01" || read.filter != kvstore.Filter(tc.filter) {
				t.Errorf("the first hosts under %+v asked the store %+v", tc.filter, read)
			}
		}

		if unique != tc.unique {
			t.Errorf("the first hosts under %+v read the unique visitors of %q, want %q", tc.filter, unique, tc.unique)
		}
	}
}

// The first page of the referrers or the URLs has the rows with the most pages, ties by hits and then by key, at most
// as many as asked. Its total and its row count are those of every row. Only the URLs have entries and exits.
func TestFirstPage(t *testing.T) {
	values := []valueCounts{
		{"a", kvstore.Counts{HitBandwidth: 1, Hits: 9}},
		{"c", kvstore.Counts{HitBandwidth: 10, Hits: 2, Pages: 2, Visits: 9}},
		{"b", kvstore.Counts{HitBandwidth: 100, Hits: 2, Pages: 2, Visits: 9}},
		{"d", kvstore.Counts{HitBandwidth: 1000, Hits: 3, Pages: 2}},
	}

	const (
		head = `{"sort":"pages","dir":"desc","limit":%d,"offset":0,"row_count":4,"rows":[%s],` +
			`"total":{"bandwidth":1111,"hits":16,"pages":6<visits>}}`
		noPages   = `{"key":"a","bandwidth":1,"hits":9,"pages":0<visits>}`
		tiedFirst = `{"key":"b","bandwidth":100,"hits":2,"pages":2<visits>}`
		tiedLast  = `{"key":"c","bandwidth":10,"hits":2,"pages":2<visits>}`
		mostHits  = `{"key":"d","bandwidth":1000,"hits":3,"pages":2<visits>}`
	)

	for name, visits := range map[string]string{"referrers": "", "urls": `,"entries":0,"exits":0`} {
		store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{
			kvstore.Referrers: values, kvstore.URLs: values,
		}}

		for limit, rows := range map[int]string{
			1: mostHits,
			3: mostHits + "," + tiedFirst + "," + tiedLast,
			5: mostHits + "," + tiedFirst + "," + tiedLast + "," + noPages,
		} {
			list, _, err := firstPage(store, []string{site}, monthOf(base), Filter{}, name, breakdown, limit)
			if err != nil {
				t.Fatal(err)
			}

			want := strings.ReplaceAll(fmt.Sprintf(head, limit, rows), "<visits>", visits)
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

	filter := Filter{Kind: kvstore.FileKind}

	list, _, err := firstPage(store, []string{site}, monthOf(base), filter, "urls", breakdown, 2)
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

// A list comes by the order asked, either way, and ties by its default order. The answer names the order and the page
// asked.
func TestPagedList(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{
		kvstore.URLs: {
			{"/a", kvstore.Counts{HitBandwidth: 30, Hits: 2, Pages: 1}},
			{"/b", kvstore.Counts{HitBandwidth: 10, Hits: 5, Pages: 2}},
			{"/c", kvstore.Counts{HitBandwidth: 30, Hits: 5, Pages: 1}},
			{"/d", kvstore.Counts{HitBandwidth: 20, Hits: 9}},
		},
		kvstore.Entries: {{"/a", kvstore.Counts{Visits: 3}}, {"/c", kvstore.Counts{Visits: 1}}},
		kvstore.Exits:   {{"/a", kvstore.Counts{Visits: 1}}, {"/b", kvstore.Counts{Visits: 2}}},
	}}

	for order, want := range map[Order]string{
		{Bandwidth, Ascending}:  "/b 5, /d 9, /c 5, /a 2",
		{Bandwidth, Descending}: "/c 5, /a 2, /d 9, /b 5",
		{Entries, Ascending}:    "/b 5, /d 9, /c 5, /a 2",
		{Entries, Descending}:   "/a 2, /c 5, /b 5, /d 9",
		{Exits, Ascending}:      "/c 5, /d 9, /a 2, /b 5",
		{Exits, Descending}:     "/b 5, /a 2, /c 5, /d 9",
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

			list, _, err := pagedList(store, []string{site}, monthOf(base), Filter{}, "urls", breakdown, order, page)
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

// Where visits apply, the URLs come with those that began and that ended at each, zero for none. Elsewhere both are
// nil, the store is not asked for them and every row ties by them.
func TestPagedListVisits(t *testing.T) {
	values := map[kvstore.Dimension][]valueCounts{
		kvstore.URLs:    {{"/a", kvstore.Counts{Hits: 1}}, {"/b", kvstore.Counts{Hits: 2}}},
		kvstore.Entries: {{"/a", kvstore.Counts{Visits: 5}}, {"/b", kvstore.Counts{Visits: 1}}},
		kvstore.Exits:   {{"/a", kvstore.Counts{Visits: 4}}},
	}

	for _, tc := range []struct {
		filter kvstore.Filter
		read   readDimensions
		want   []string // the key, entries and exits of each row, then of the total
	}{
		{
			kvstore.Filter{},
			readDimensions{kvstore.URLs, kvstore.Entries, kvstore.Exits},
			[]string{"/a 5 4", "/b 1 0", " 6 4"},
		},
		{
			kvstore.Filter{Status: kvstore.AllStatuses, Kind: kvstore.PageKind},
			readDimensions{kvstore.URLs, kvstore.Entries, kvstore.Exits},
			[]string{"/a 5 4", "/b 1 0", " 6 4"},
		},
		{
			kvstore.Filter{Status: kvstore.Errors},
			readDimensions{kvstore.URLs},
			[]string{"/b null null", "/a null null", " null null"},
		},
		{
			kvstore.Filter{Kind: kvstore.FileKind},
			readDimensions{kvstore.URLs},
			[]string{"/b null null", "/a null null", " null null"},
		},
	} {
		store := &fixedStore{values: values}
		filter, order, page := Filter(tc.filter), Order{Entries, Descending}, Page{Limit: 2}

		list, _, err := pagedList(store, []string{site}, monthOf(base), filter, "urls", breakdown, order, page)
		if err != nil {
			t.Fatal(err)
		}

		got := []string{}

		for _, row := range append(list.Rows, Row{ListCounters: list.Total}) {
			visits, err := json.Marshal([]*int64{row.Entries, row.Exits})
			if err != nil {
				t.Fatal(err)
			}

			got = append(got, row.Key+" "+strings.ReplaceAll(strings.Trim(string(visits), "[]"), ",", " "))
		}

		if !slices.Equal(got, tc.want) {
			t.Errorf("the entries and exits of the URLs under %+v are %q, want %q", tc.filter, got, tc.want)
		}

		want := []storeRead{{"Breakdown", site, "2000-01", tc.filter, 0, tc.read}}
		if !slices.Equal(store.asked, want) {
			t.Errorf("the URLs under %+v asked %+v, want %+v", tc.filter, store.asked, want)
		}
	}
}

// A URL with only an exit is no row, but the total has its exit. One with only bytes is a row.
func TestPagedListRows(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{
		kvstore.URLs:  {{"/a", kvstore.Counts{Hits: 1}}, {"/c", kvstore.Counts{HitBandwidth: 1}}},
		kvstore.Exits: {{"/a", kvstore.Counts{Visits: 2}}, {"/b", kvstore.Counts{Visits: 3}}},
	}}

	order, page := Order{Key, Ascending}, Page{Limit: 3}

	list, _, err := pagedList(store, []string{site}, monthOf(base), Filter{}, "urls", breakdown, order, page)
	if err != nil {
		t.Fatal(err)
	}

	if got := keysAndHits(list); got != "/a 1, /c 0" || list.RowCount != 2 || *list.Total.Exits != 5 {
		t.Errorf("the URLs are %s, %d rows with %d exits, want /a 1, /c 0, 2 rows with 5", got, list.RowCount,
			*list.Total.Exits)
	}
}

// The row of a value and the sums have what each dimension counts for all the hosts.
func TestBreakdown(t *testing.T) {
	store := &fixedStore{values: map[kvstore.Dimension][]valueCounts{ // of each host
		kvstore.URLs:    {{"/a", kvstore.Counts{Hits: 1}}},
		kvstore.Entries: {{"/a", kvstore.Counts{Visits: 2}}},
		kvstore.Exits:   {{"/a", kvstore.Counts{Visits: 3}}},
	}}

	hosts := []string{site, "example.org"}

	var rows []Row

	add := func(row Row) { rows = append(rows, row) }

	counted, err := breakdown(store, hosts, monthOf(base), Filter{}, add, listDimensions["urls"]...)
	if err != nil {
		t.Fatal(err)
	}

	sums := []kvstore.Counts{{Hits: 2}, {Visits: 4}, {Visits: 6}}
	if !reflect.DeepEqual(counted, readCounts{listed: sums}) {
		t.Errorf("a URL of two hosts gives the sums %+v, want %+v", counted, sums)
	}

	const want = `[{"key":"/a","bandwidth":0,"hits":2,"pages":0,"entries":4,"exits":6}]`

	if got, err := json.Marshal(rows); err != nil || string(got) != want {
		t.Errorf("a URL of two hosts gives the rows %s, %v, want %s", got, err, want)
	}
}

// The URLs of several hosts have a row for each path of each host, with what that host counts, and break their last
// ties by host, whatever the order the hosts are read in. A path with only an exit in a host is no row, but the total
// of all the hosts has that exit.
func TestPagedListHosts(t *testing.T) {
	store := &fixedStore{hostValues: map[string]map[kvstore.Dimension][]valueCounts{
		"a.example": {
			kvstore.URLs:    {{"/", kvstore.Counts{Hits: 1}}, {"/a", kvstore.Counts{Hits: 2}}},
			kvstore.Entries: {{"/", kvstore.Counts{Visits: 3}}},
			kvstore.Exits:   {{"/a", kvstore.Counts{Visits: 4}}, {"/b", kvstore.Counts{Visits: 5}}},
		},
		"b.example": {
			kvstore.URLs:    {{"/", kvstore.Counts{Hits: 1}}, {"/b", kvstore.Counts{Hits: 7}}},
			kvstore.Entries: {{"/b", kvstore.Counts{Visits: 8}}},
		},
		"c.example": {kvstore.URLs: {{"/", kvstore.Counts{Hits: 2}}, {"/b", kvstore.Counts{Hits: 9}}}},
	}}

	for order, want := range map[Order][]string{
		{Hits, Descending}: {
			"c.example/b 9 0 0", "b.example/b 7 8 0", "c.example/ 2 0 0", "a.example/a 2 0 4", "a.example/ 1 3 0",
			"b.example/ 1 0 0",
		},
		{Host, Ascending}: {
			"a.example/a 2 0 4", "a.example/ 1 3 0", "b.example/b 7 8 0", "b.example/ 1 0 0", "c.example/b 9 0 0",
			"c.example/ 2 0 0",
		},
		{Host, Descending}: {
			"c.example/b 9 0 0", "c.example/ 2 0 0", "b.example/b 7 8 0", "b.example/ 1 0 0", "a.example/a 2 0 4",
			"a.example/ 1 3 0",
		},
		{Key, Ascending}: {
			"c.example/ 2 0 0", "a.example/ 1 3 0", "b.example/ 1 0 0", "a.example/a 2 0 4", "c.example/b 9 0 0",
			"b.example/b 7 8 0",
		},
	} {
		for _, hosts := range [][]string{
			{"a.example", "b.example", "c.example"},
			{"c.example", "b.example", "a.example"},
		} {
			asked, page := slices.Clone(hosts), Page{Limit: 9}

			list, _, err := pagedList(store, asked, monthOf(base), Filter{}, "urls", breakdownByHost, order, page)
			if err != nil {
				t.Fatal(err)
			}

			clear(asked) // no row points into it

			got := make([]string, len(list.Rows))
			for place, row := range list.Rows {
				got[place] = fmt.Sprint(*row.Host, row.Key, " ", row.Hits, " ", *row.Entries, " ", *row.Exits)
			}

			total := fmt.Sprint(list.Total.Hits, " ", *list.Total.Entries, " ", *list.Total.Exits)
			if !slices.Equal(got, want) || total != "22 11 9" || list.RowCount != len(want) {
				t.Errorf("the URLs of %v by %v are %q, total %s, row count %d, want %q, total 22 11 9", hosts, order,
					got, total, list.RowCount, want)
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
			`{"bandwidth":30,"hits":3,"pages":1}`,
		},
		{
			"urls", "http://www.example.com/ 5, https://example.com/a 4, https://example.org/ 3", 3,
			`{"bandwidth":120,"hits":12,"pages":10,"entries":0,"exits":0}`,
		},
	} {
		hosts, order, page := []string{site + ":8443"}, Order{Bandwidth, Descending}, Page{Limit: 9}

		list, _, err := pagedList(store, hosts, monthOf(base), Filter{}, tc.name, breakdown, order, page)
		if err != nil {
			t.Fatal(err)
		}

		if got := store.asked[len(store.asked)-1].host; got != site+":8443" {
			t.Errorf("the %s are read of the host %s, want %s:8443", tc.name, got, site)
		}

		total, err := json.Marshal(list.Total)
		if got := keysAndHits(list); got != tc.rows || list.RowCount != tc.count || string(total) != tc.total {
			t.Errorf("the %s are %s, %d rows of %s, %v, want %s, %d rows of %s", tc.name, got, list.RowCount, total,
				err, tc.rows, tc.count, tc.total)
		}
	}
}

// The referrers of several hosts are added up in one read without each host's own pages, even one between two hosts it
// is external to. An empty referrer counts as any other.
func TestFirstPageHosts(t *testing.T) {
	store := &fixedStore{hostValues: map[string]map[kvstore.Dimension][]valueCounts{
		site: {kvstore.Referrers: {
			{"", kvstore.Counts{Hits: 1}},
			{"https://example.com/", kvstore.Counts{Hits: 6}},
			{"https://news.example/", kvstore.Counts{Hits: 2}},
			{"https://www.example.org/", kvstore.Counts{Hits: 4}},
		}},
		"example.org": {kvstore.Referrers: {
			{"https://example.com/", kvstore.Counts{Hits: 3}},
			{"https://news.example/", kvstore.Counts{Hits: 3}},
			{"https://www.example.org/", kvstore.Counts{Hits: 8}},
		}},
		"site.example": {kvstore.Referrers: {{"https://www.example.org/", kvstore.Counts{Hits: 2}}}},
	}}
	hosts := []string{site, "example.org", "site.example"}

	list, counted, err := firstPage(store, hosts, monthOf(base), Filter{}, "referrers", breakdown, 9)
	if err != nil {
		t.Fatal(err)
	}

	const want = "https://www.example.org/ 6, https://news.example/ 5, https://example.com/ 3,  1"
	if got := keysAndHits(list); got != want || list.RowCount != 4 {
		t.Errorf("the referrers of the hosts are %q, %d rows, want %q, 4 rows", got, list.RowCount, want)
	}

	if total, ownPages := list.Total.Hits, counted.ownPages.Hits; total != 15 || ownPages != 14 {
		t.Errorf("the referrers of the hosts have %d hits and own pages %d, want 15 and 14", total, ownPages)
	}

	if len(store.asked) != 1 || store.asked[0].host != strings.Join(hosts, " ") {
		t.Errorf("the referrers of the hosts ask %+v, want one read of all", store.asked)
	}
}

// HostList matches the host in any case, reads its list over the period under the filter and returns both with the page
// asked. No row repeats the host.
func TestHostList(t *testing.T) {
	filter := Filter{Audience: kvstore.Bots, Status: kvstore.AllStatuses}
	order, page := Order{Key, Descending}, Page{Limit: 1, Offset: 1}

	for name, dimensions := range map[string]readDimensions{
		"referrers": {kvstore.Referrers}, "urls": {kvstore.URLs, kvstore.Entries, kvstore.Exits},
	} {
		for period, text := range map[Period]string{yearOf(base): "2000", monthOf(base): "2000-01"} {
			store := &fixedStore{hosts: []string{"example.org", site}, values: map[kvstore.Dimension][]valueCounts{
				dimensions[0]: {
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

			if host := got.List.Rows[0].Host; host != nil {
				t.Errorf("a row of HostList of the %s over %s has the host %s, want none", name, text, *host)
			}

			want := storeRead{
				method: "Breakdown", host: site, period: text, filter: kvstore.Filter(filter),
				dimensions: dimensions,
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
		`"total":{"bandwidth":0,"hits":0}},"period":"2000-01"}`

	if got, err := json.Marshal(view); err != nil || string(got) != want {
		t.Errorf("JSON of %+v is %s, %v, want %s", view, got, err, want)
	}
}

// A failed read of a first page gives its error, no list and no counts.
func TestFirstPageFails(t *testing.T) {
	store := &fixedStore{failing: 1, values: map[kvstore.Dimension][]valueCounts{
		kvstore.URLs: {{"/", kvstore.Counts{Hits: 1}}},
	}}

	got, counted, err := firstPage(store, []string{site}, monthOf(base), Filter{}, "urls", breakdown, 1)
	if err != errStore || got != nil || !reflect.DeepEqual(counted, readCounts{}) {
		t.Errorf("a first page whose read fails = %+v, %+v, %v, want only %v", got, counted, err, errStore)
	}
}

// A failed read of the hosts' totals or unique visitors gives its error, no list and no counts.
func TestFirstHostsFails(t *testing.T) {
	for failing := 1; failing <= 2; failing++ {
		store := &fixedStore{failing: failing, totals: map[string]kvstore.Counts{"2000-01": {Hits: 1}}}

		got, counted, err := firstHosts(store, []string{site}, monthOf(base), Filter{}, 1)
		if err != errStore || got != nil || counted != (kvstore.Counts{}) {
			t.Errorf("the first hosts when read %d fails = %+v, %+v, %v, want only %v", failing, got, counted, err,
				errStore)
		}
	}
}

// A failed read of the clients gives its error and no list.
func TestClientsFails(t *testing.T) {
	store := &fixedStore{failing: 1, values: map[kvstore.Dimension][]valueCounts{
		kvstore.ClientKinds: {{"bot", kvstore.Counts{Hits: 1}}},
	}}

	if got, err := clients(store, []string{site}, monthOf(base), Filter{}); err != errStore || got != nil {
		t.Errorf("clients whose read fails = %+v, %v, want only %v", got, err, errStore)
	}
}

// A failed read of the status codes gives its error and no list.
func TestStatusCodesFails(t *testing.T) {
	store := &fixedStore{failing: 1, values: map[kvstore.Dimension][]valueCounts{
		kvstore.StatusCodes: {{"200", kvstore.Counts{Hits: 1}}},
	}}

	got, err := statusCodes(store, []string{site}, monthOf(base), Filter{}, kvstore.Counts{})
	if err != errStore || got != nil {
		t.Errorf("status codes whose read fails = %+v, %v, want only %v", got, err, errStore)
	}
}
