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

//go:build integration

package query

import (
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
	"github.com/javierbeaumont/kirika/internal/logparse"
)

// Returns a store with one flush of events.
func storeOf(t *testing.T, events ...logparse.Event) *kvstore.DB {
	t.Helper()

	db, err := kvstore.Open(filepath.Join(t.TempDir(), "kirika.db"), time.Second, "UTC")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	batch := db.NewBatch(kvstore.DefaultOptions())
	for _, event := range events {
		batch.Apply(event)
	}

	if _, _, err := db.Flush(batch); err != nil {
		t.Fatal(err)
	}

	return db
}

// A view of a store holds the host in lowercase, as the store keeps it, whatever the case of the log and the request.
// It counts a page in its totals, averages, hour, day and month, and a file not found in the traffic its filter leaves
// out, and holds nothing still to come.
func TestViewOfStore(t *testing.T) {
	now := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC).Add(17 * time.Hour)

	db := storeOf(t,
		logparse.Event{ClientIP: "192.0.2.1", Host: "EXAMPLE.com", Path: "/", Size: 3, Status: 200, Time: now},
		logparse.Event{ClientIP: "192.0.2.1", Host: "EXAMPLE.com", Path: "/gone.css", Size: 5, Status: 404, Time: now},
	)

	err := db.View(func(snapshot *kvstore.Snapshot) error {
		view, err := HostView(snapshot, "Example.COM", Period{Year: 2000}, Filter{}, 25, MomentOf(now, db.Location()))
		if err != nil {
			return err
		}

		for _, tc := range []struct {
			name string
			got  any
			want string
		}{
			{"the host", view.Host, `"example.com"`},
			{"the hour 16", view.Hours[16], `{"bandwidth":0,"hits":0,"pages":0,"visits":0}`},
			{"the hour 17", view.Hours[17], `{"bandwidth":3,"hits":1,"pages":1,"visits":1}`},
			{"the hour 18", view.Hours[18], "null"},
			{"the day 1", view.Days[0], `{"bandwidth":3,"hits":1,"pages":1,"visits":1}`},
			{"the day 2", view.Days[1], "null"},
			{"the month 1", view.Months[0], `{"bandwidth":3,"hits":1,"pages":1,"visits":1,"unique_visitors":1}`},
			{"the month 2", view.Months[1], "null"},
			{"the traffic left out", view.LeftOut, `{"bandwidth":5,"hits":1,"pages":0}`},
			{
				"the average of a month", view.Averages.Monthly,
				`{"bandwidth":3,"hits":1,"pages":1,"unique_visitors":1,"visits":1}`,
			},
			{
				"the average of a Saturday", view.Averages.Weekdays[5],
				`{"bandwidth":3,"hits":1,"pages":1,"visits":1}`,
			},
			{"the totals", view.Totals, `{"bandwidth":3,"hits":1,"pages":1,"visits":1,"unique_visitors":1}`},
		} {
			if got, err := json.Marshal(tc.got); err != nil || string(got) != tc.want {
				t.Errorf("%s of the view: %s, %v, want %s", tc.name, got, err, tc.want)
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The overview of a store adds up its hosts, each client kind and status code in one row. A client that visits two
// hosts is one unique visitor, in the totals and in the month. A page of one host is an own page to it and an external
// referrer to the other.
func TestOverviewOfStore(t *testing.T) {
	now := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

	db := storeOf(t,
		logparse.Event{
			ClientIP: "192.0.2.1", Host: "example.com", Path: "/", Referer: "https://example.org/", Size: 3,
			Status: 200, Time: now,
		},
		logparse.Event{
			ClientIP: "192.0.2.1", Host: "example.org", Path: "/", Referer: "https://example.org/", Size: 5,
			Status: 200, Time: now,
		},
	)

	err := db.View(func(snapshot *kvstore.Snapshot) error {
		view, err := Overview(snapshot, Period{Year: 2000}, Filter{}, 25, MomentOf(now, db.Location()))
		if err != nil {
			return err
		}

		for _, tc := range []struct {
			name string
			got  any
			want string
		}{
			{
				"the hosts", view.Hosts.Rows,
				`[{"key":"example.com","bandwidth":3,"hits":1,"pages":1,"visits":1,"unique_visitors":1},` +
					`{"key":"example.org","bandwidth":5,"hits":1,"pages":1,"visits":1,"unique_visitors":1}]`,
			},
			{
				"the clients", view.Clients.Rows,
				`[{"key":"unknown","bandwidth":8,"hits":2,"pages":2}]`,
			},
			{
				"the status codes", view.Status.Rows,
				`[{"key":"200","bandwidth":8,"hits":2,"pages":2}]`,
			},
			{
				"the origin", view.Origin,
				`{"direct":{"bandwidth":0,"hits":0,"pages":0},"own_pages":{"bandwidth":5,"hits":1,"pages":1}}`,
			},
			{
				"the referrers", view.Referrers.Rows,
				`[{"key":"https://example.org/","bandwidth":3,"hits":1,"pages":1}]`,
			},
			{
				"the URLs", view.URLs.Rows,
				`[{"host":"example.com","key":"/","bandwidth":3,"hits":1,"pages":1,"entries":1,"exits":0},` +
					`{"host":"example.org","key":"/","bandwidth":5,"hits":1,"pages":1,"entries":1,"exits":0}]`,
			},
			{"the totals", view.Totals, `{"bandwidth":8,"hits":2,"pages":2,"visits":2,"unique_visitors":1}`},
			{"the month 1", view.Months[0], `{"bandwidth":8,"hits":2,"pages":2,"visits":2,"unique_visitors":1}`},
			{"the day 1", view.Days[0], `{"bandwidth":8,"hits":2,"pages":2,"visits":2}`},
			{"the hour 0", view.Hours[0], `{"bandwidth":8,"hits":2,"pages":2,"visits":2}`},
		} {
			if got, err := json.Marshal(tc.got); err != nil || string(got) != tc.want {
				t.Errorf("%s of the overview: %s, %v, want %s", tc.name, got, err, tc.want)
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The lists of a view of a store hold the hits of each key under each status filter. Each list adds up to the view's
// totals, the referrers with the view's origin. A line with no status is an error with a row of its own among the
// status codes.
func TestListsOfStore(t *testing.T) {
	now := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

	var events []logparse.Event
	for _, line := range []struct {
		path, referrer string
		status         int
	}{
		{"/gone", "https://a.example/", 404},
		{"/", "https://b.example/", 200},
		{"/", "http://WWW.example.com:80/", 0},
		{"/", "https://b.example/", 200},
		{"/", "", 200},
	} {
		events = append(events, logparse.Event{
			ClientIP: "192.0.2.1", Host: "example.com", Path: line.path, Referer: line.referrer, Size: 3,
			Status: line.status, Time: now,
		})
	}

	db := storeOf(t, events...)

	for _, tc := range []struct {
		filter                           Filter
		clients, referrers, status, urls map[string]int64 // the hits of each key
		direct, ownPages                 int64            // hits
	}{
		{
			Filter{},
			map[string]int64{"unknown": 3},
			map[string]int64{"https://b.example/": 2},
			map[string]int64{"200": 3},
			map[string]int64{"/": 3},
			1, 0,
		},
		{
			Filter{Status: kvstore.AllStatuses},
			map[string]int64{"unknown": 5},
			map[string]int64{"https://a.example/": 1, "https://b.example/": 2},
			map[string]int64{"": 1, "200": 3, "404": 1},
			map[string]int64{"/": 4, "/gone": 1},
			1, 1,
		},
		{
			Filter{Status: kvstore.Errors},
			map[string]int64{"unknown": 2},
			map[string]int64{"https://a.example/": 1},
			map[string]int64{"": 1, "404": 1},
			map[string]int64{"/": 1, "/gone": 1},
			0, 1,
		},
	} {
		err := db.View(func(snapshot *kvstore.Snapshot) error {
			moment := MomentOf(now, db.Location())

			view, err := HostView(snapshot, "example.com", Period{Year: 2000}, tc.filter, 25, moment)
			if err != nil {
				return err
			}

			if view.Origin.Direct.Hits != tc.direct || view.Origin.OwnPages.Hits != tc.ownPages {
				t.Errorf("the origin under %+v is %d direct hits and %d of own pages, want %d and %d", tc.filter,
					view.Origin.Direct.Hits, view.Origin.OwnPages.Hits, tc.direct, tc.ownPages)
			}

			for _, list := range []struct {
				name  string
				got   *List
				want  map[string]int64
				total int64
			}{
				{"clients", view.Clients, tc.clients, view.Totals.Hits},
				{"referrers", view.Referrers, tc.referrers, view.Totals.Hits - tc.direct - tc.ownPages},
				{"status codes", view.Status, tc.status, view.Totals.Hits},
				{"URLs", view.URLs, tc.urls, view.Totals.Hits},
			} {
				hits := map[string]int64{}
				for _, row := range list.got.Rows {
					hits[row.Key] = row.Hits
				}

				if !maps.Equal(hits, list.want) || list.got.Total.Hits != list.total {
					t.Errorf("the hits of the %s under %+v are %v of %d, want %v of %d", list.name, tc.filter, hits,
						list.got.Total.Hits, list.want, list.total)
				}
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// The URLs of a store come with the visits that began and that ended at each. An open visit has no exit.
func TestVisitsOfURLs(t *testing.T) {
	start := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

	var events []logparse.Event
	for _, line := range []struct {
		path string
		hour int
	}{{"/in", 0}, {"/out", 0}, {"/in", 5}} {
		events = append(events, logparse.Event{
			ClientIP: "192.0.2.1", Host: "example.com", Path: line.path, Status: 200,
			Time: start.Add(time.Duration(line.hour) * time.Hour).Add(time.Duration(len(events)) * time.Minute),
		})
	}

	err := storeOf(t, events...).View(func(snapshot *kvstore.Snapshot) error {
		view, err := HostList(snapshot, "example.com", "urls", Period{Year: 2000}, Filter{}, Order{Exits, Descending},
			Page{Limit: 9})
		if err != nil {
			return err
		}

		const want = `[{"key":"/out","bandwidth":0,"hits":1,"pages":1,"entries":0,"exits":1},` +
			`{"key":"/in","bandwidth":0,"hits":2,"pages":2,"entries":2,"exits":0}] ` +
			`{"bandwidth":0,"hits":3,"pages":3,"entries":2,"exits":1}`

		rows, err := json.Marshal(view.List.Rows)
		if err != nil {
			return err
		}

		total, err := json.Marshal(view.List.Total)
		if got := string(rows) + " " + string(total); err != nil || got != want {
			t.Errorf("the URLs are %s, %v, want %s", got, err, want)
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The hosts of a store come by their unique visitors, which count a client of two months once in the year, and over a
// day, which has none, by the default order. The URLs come by host.
func TestOverviewListOfStore(t *testing.T) {
	start := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

	var events []logparse.Event
	for _, line := range []struct {
		host, client string
		month        int
	}{
		{"a.example", "192.0.2.1", 0},
		{"a.example", "192.0.2.2", 0},
		{"b.example", "192.0.2.1", 0},
		{"b.example", "192.0.2.1", 0},
		{"b.example", "192.0.2.1", 1},
	} {
		events = append(events, logparse.Event{
			ClientIP: line.client, Host: line.host, Path: "/", Status: 200, Time: start.AddDate(0, line.month, 0),
		})
	}

	err := storeOf(t, events...).View(func(snapshot *kvstore.Snapshot) error {
		for _, tc := range []struct {
			name   string
			period Period
			order  Order
			want   string
		}{
			{
				"hosts",
				Period{Year: 2000},
				Order{UniqueVisitors, Descending},
				`[{"key":"a.example","bandwidth":0,"hits":2,"pages":2,"visits":2,"unique_visitors":2},` +
					`{"key":"b.example","bandwidth":0,"hits":3,"pages":3,"visits":2,"unique_visitors":1}]`,
			},
			{
				"hosts",
				Period{Day: 1, Month: 1, Year: 2000},
				Order{UniqueVisitors, Ascending},
				`[{"key":"a.example","bandwidth":0,"hits":2,"pages":2,"visits":2},` +
					`{"key":"b.example","bandwidth":0,"hits":2,"pages":2,"visits":1}]`,
			},
			{
				"urls",
				Period{Year: 2000},
				Order{Host, Descending},
				`[{"host":"b.example","key":"/","bandwidth":0,"hits":3,"pages":3,"entries":2,"exits":1},` +
					`{"host":"a.example","key":"/","bandwidth":0,"hits":2,"pages":2,"entries":2,"exits":0}]`,
			},
		} {
			view, err := OverviewList(snapshot, tc.name, tc.period, Filter{}, tc.order, Page{Limit: 9})
			if err != nil {
				return err
			}

			if got, err := json.Marshal(view.List.Rows); err != nil || string(got) != tc.want {
				t.Errorf("the %s over %s are %s, %v, want %s", tc.name, tc.period, got, err, tc.want)
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The pages of a list of a store, near its start and far from it, follow one another to its end. A far one by entries
// has the entries of its rows.
func TestHostListOfStore(t *testing.T) {
	const count = 9000

	now := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

	events := make([]logparse.Event, count)
	for place := range events {
		events[place] = logparse.Event{
			ClientIP: "192.0.2.1", Host: "example.com", Path: fmt.Sprintf("/%04d", place), Status: 200, Time: now,
		}
	}

	db := storeOf(t, events...)

	err := db.View(func(snapshot *kvstore.Snapshot) error {
		next := 0

		for offset := 0; offset <= count; offset += 700 {
			view, err := HostList(snapshot, "Example.COM", "urls", Period{Year: 2000}, Filter{}, Order{Key, Ascending},
				Page{Limit: 700, Offset: offset})
			if err != nil {
				return err
			}

			if view.List.RowCount != count || view.List.Total.Hits != count {
				t.Errorf("the page at %d is of %d rows and %d hits, want %d and %[4]d", offset, view.List.RowCount,
					view.List.Total.Hits, count)
			}

			for _, row := range view.List.Rows {
				if want := fmt.Sprintf("/%04d", next); row.Key != want {
					t.Fatalf("row %d of the list is %s, want %s", next, row.Key, want)
				}

				next++
			}
		}

		if next != count {
			t.Errorf("the pages have %d rows, want %d", next, count)
		}

		// The only visit began at the first URL, the last one by entries.
		view, err := HostList(snapshot, "example.com", "urls", Period{Year: 2000}, Filter{}, Order{Entries, Ascending},
			Page{Limit: 1, Offset: count - 1})
		if err != nil {
			return err
		}

		if row := view.List.Rows[0]; row.Key != "/0000" || *row.Entries != 1 || *view.List.Total.Entries != 1 {
			t.Errorf("the last URL by entries is %s with %d of %d entries, want /0000 with 1 of 1", row.Key,
				*row.Entries, *view.List.Total.Entries)
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
