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

package kvstore

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/javierbeaumont/kirika/internal/logparse"
)

// Returns every host with data, as Hosts lists them.
func hosts(db *DB) ([]Host, error) {
	return viewed(db, (*Snapshot).Hosts)
}

// Returns a host's counters over a period under filter, failing the test on error.
func totals(t *testing.T, db *DB, host, period string, filter Filter) Counts {
	t.Helper()

	sum, err := viewed(db, func(snapshot *Snapshot) (Counts, error) { return snapshot.Totals(host, period, filter) })
	if err != nil {
		t.Fatalf("Totals(%q, %q, %+v): %v", host, period, filter, err)
	}

	return sum
}

// Returns a host's counters per step over a period under filter, failing the test on error.
func series(t *testing.T, db *DB, host string, step Step, period string, filter Filter) []TimePoint {
	t.Helper()

	points, err := viewed(db, func(snapshot *Snapshot) ([]TimePoint, error) {
		return snapshot.Series(host, step, period, filter)
	})
	if err != nil {
		t.Fatalf("Series(%q, %q, %q, %+v): %v", host, stepTags[step], period, filter, err)
	}

	return points
}

// Returns a store with what the tests of Totals, Series and Breakdown read: requests of the host a.example in two days
// of January and one of February, and one of an empty host.
func readStore(t *testing.T) *DB {
	t.Helper()

	db := openStore(t)
	referred := page("a.example", "/", 200, 10, at(1, 10))
	referred.Referer = "https://r.example/"
	mobile := page("a.example", "/", 200, 10, at(1, 10))
	mobile.UserAgent = mobileUA
	flush(t, db,
		referred,
		mobile,
		page("a.example", "/logo.png", 304, 0, at(1, 11)),
		page("a.example", "/blog", 200, 20, at(2, 0)),
		page("", "/", 200, 5, at(2, 0)),
		page("a.example", "/", 200, 7, at(1, 0).AddDate(0, 1, 0)),
	)

	return db
}

// Totals reads what a flush stored: a host's counters over a year, a month or a day. An empty host reads as (none).
func TestTotals(t *testing.T) {
	db := readStore(t)
	day := func(dayOfMonth int) string { return at(dayOfMonth, 0).Format("2006-01-02") }

	for _, tc := range []struct {
		host, period string
		want         Counts
	}{
		{"a.example", "2000", Counts{HitBandwidth: 47, Hits: 5, PageBandwidth: 47, Pages: 4}},
		{"a.example", "2000-01", Counts{HitBandwidth: 40, Hits: 4, PageBandwidth: 40, Pages: 3}},
		{"a.example", "2000-01-01", Counts{HitBandwidth: 20, Hits: 3, PageBandwidth: 20, Pages: 2}},
		{"a.example", day(3), Counts{}},
		{"(none)", "2000-01", pageCounts(1, 5)},
		{"", "2000-01", pageCounts(1, 5)},
		{"b.example", "2000", Counts{}},
	} {
		if got := totals(t, db, tc.host, tc.period, Filter{}); got != tc.want {
			t.Errorf("Totals(%q, %q) = %+v, want %+v", tc.host, tc.period, got, tc.want)
		}
	}
}

// Series reads what a flush stored: a host's days or hours over a period, in date order.
func TestSeries(t *testing.T) {
	db := readStore(t)

	wantDays := []TimePoint{
		{at(1, 0).Format("20060102"), Counts{HitBandwidth: 20, Hits: 3, PageBandwidth: 20, Pages: 2}},
		{at(2, 0).Format("20060102"), pageCounts(1, 20)},
		{at(1, 0).AddDate(0, 1, 0).Format("20060102"), pageCounts(1, 7)},
	}
	if got := series(t, db, "a.example", Days, "2000", Filter{}); !reflect.DeepEqual(got, wantDays) {
		t.Errorf("day series = %+v, want %+v", got, wantDays)
	}

	wantHours := []TimePoint{
		{at(1, 10).Format("2006010215"), pageCounts(2, 20)},
		{at(1, 11).Format("2006010215"), Counts{Hits: 1}},
	}
	if got := series(t, db, "a.example", Hours, "2000-01-01", Filter{}); !reflect.DeepEqual(got, wantHours) {
		t.Errorf("hour series = %+v, want %+v", got, wantHours)
	}
}

// Returns a store for the tests of a filter: a human's page and file of one day, and a bot's missing file of the next.
func filterStore(t *testing.T) *DB {
	t.Helper()

	db := openStore(t)
	bot := page("h", "/missing.png", 404, 3, at(2, 0))
	bot.UserAgent = botUA
	flush(t, db, page("h", "/", 200, 10, at(1, 0)), page("h", "/logo.png", 200, 4, at(1, 0)), bot)

	return db
}

// Totals counts only what its filter picks.
func TestTotalsFilters(t *testing.T) {
	db := filterStore(t)

	for _, tc := range []struct {
		filter Filter
		want   Counts
	}{
		{Filter{}, Counts{HitBandwidth: 14, Hits: 2, PageBandwidth: 10, Pages: 1}},
		{Filter{Kind: PageKind}, pageCounts(1, 10)},
		{Filter{Kind: FileKind}, Counts{HitBandwidth: 4, Hits: 1}},
		{Filter{Audience: Bots, Status: Errors}, Counts{HitBandwidth: 3, Hits: 1}},
		{
			Filter{Audience: AllAudiences, Status: AllStatuses},
			Counts{HitBandwidth: 17, Hits: 3, PageBandwidth: 10, Pages: 1},
		},
	} {
		if got := totals(t, db, "h", "2000", tc.filter); got != tc.want {
			t.Errorf("Totals(%+v) = %+v, want %+v", tc.filter, got, tc.want)
		}
	}
}

// Series leaves out a bucket that counts nothing under its filter.
func TestSeriesFilters(t *testing.T) {
	db := filterStore(t)
	day1, day2 := at(1, 0).Format("20060102"), at(2, 0).Format("20060102")

	for _, tc := range []struct {
		filter Filter
		want   []string
	}{
		{Filter{}, []string{day1}},
		{Filter{Audience: Bots, Status: Errors}, []string{day2}},
		{Filter{Audience: AllAudiences, Status: AllStatuses}, []string{day1, day2}},
		{Filter{Audience: AllAudiences, Kind: PageKind, Status: AllStatuses}, []string{day1}},
	} {
		var got []string
		for _, point := range series(t, db, "h", Days, "2000", tc.filter) {
			got = append(got, point.At)
		}

		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("Series(%+v) days = %v, want %v", tc.filter, got, tc.want)
		}
	}
}

// A read of 28 keys allocates as often as a read of one: of days for Totals, and of values its filter leaves out for
// Breakdown.
func TestReadAllocs(t *testing.T) {
	db := openStore(t)
	events := []logparse.Event{page("one", "/", 200, 1, at(1, 0))}

	for day := range 28 {
		events = append(events, page("many", fmt.Sprintf("/%d", day), 200, 1, at(day+1, 0)))
	}

	flush(t, db, events...)

	err := db.View(func(snapshot *Snapshot) error {
		for name, read := range map[string]func(host string) error{
			"Totals": func(host string) error {
				_, err := snapshot.Totals(host, "2000", Filter{})

				return err
			},
			"Breakdown": func(host string) error {
				return snapshot.Breakdown([]string{host}, "2000", Filter{Audience: Bots}, discard, URLs)
			},
		} {
			var allocs [2]float64

			for place, host := range []string{"one", "many"} {
				allocs[place] = testing.AllocsPerRun(100, func() {
					if err := read(host); err != nil {
						t.Fatalf("%s: %v", name, err)
					}
				})
			}

			if allocs[0] != allocs[1] {
				t.Errorf("%s allocates %v times for one key and %v for 28, want the same", name, allocs[0], allocs[1])
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A request that counts nothing, as a 206 past byte 0 with no body, lists no value, bucket or host.
func TestReadNothingCounted(t *testing.T) {
	db := openStore(t)
	flush(t, db, page("h", "/v.mp4", 206, 0, at(1, 0)))

	if got, err := hosts(db); err != nil || len(got) != 0 {
		t.Errorf("Hosts = %+v, %v; want none", got, err)
	}

	if got := breakdown(t, db, "h", URLs, "2000", Filter{}); len(got) != 0 {
		t.Errorf("Breakdown = %+v, want no value", got)
	}

	if got := series(t, db, "h", Days, "2000", Filter{}); len(got) != 0 {
		t.Errorf("Series = %+v, want no bucket", got)
	}
}

// A request that counts only its bytes, as a 206 past byte 0, lists its value and bucket.
func TestReadBytesOnly(t *testing.T) {
	db := openStore(t)
	flush(t, db, page("h", "/v.mp4", 206, 5, at(1, 0)))

	want := map[string]Counts{"/v.mp4": {HitBandwidth: 5}}
	if got := breakdown(t, db, "h", URLs, "2000", Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown = %+v, want %+v", got, want)
	}

	wantDays := []TimePoint{{at(1, 0).Format("20060102"), Counts{HitBandwidth: 5}}}
	if got := series(t, db, "h", Days, "2000", Filter{}); !reflect.DeepEqual(got, wantDays) {
		t.Errorf("Series = %+v, want %+v", got, wantDays)
	}
}

// Totals, Breakdown and Series read a host in any letter case, clip a long one, and never read another host whose name
// starts with it.
func TestReadsHost(t *testing.T) {
	db := openStore(t)
	long := strings.Repeat("h", 40*maxValueLen)
	flush(t, db,
		page("ab", "/", 200, 1, base),
		page("Example.COM", "/", 200, 1, base),
		page("example.com", "/", 200, 1, base),
		page(long, "/", 200, 1, base),
	)

	for host, hits := range map[string]int64{"a": 0, "ab": 1, "EXAMPLE.com": 2, long: 1, long[:maxValueLen]: 1} {
		if got := totals(t, db, host, "2000", Filter{}).Hits; got != hits {
			t.Errorf("Totals of %.20q (%d bytes): %d hits, want %d", host, len(host), got, hits)
		}

		if got := breakdown(t, db, host, URLs, "2000", Filter{})["/"].Hits; got != hits {
			t.Errorf("Breakdown of %.20q (%d bytes): %d hits of /, want %d", host, len(host), got, hits)
		}

		var got int64
		for _, p := range series(t, db, host, Days, "2000", Filter{}) {
			got += p.Hits
		}

		if got != hits {
			t.Errorf("Series of %.20q (%d bytes): %d hits, want %d", host, len(host), got, hits)
		}
	}
}

// Hosts lists each host once, in name order, with its first and last days.
func TestHostList(t *testing.T) {
	db := openStore(t)

	if got, err := hosts(db); err != nil || len(got) != 0 {
		t.Fatalf("Hosts of an empty store = %+v, %v; want none", got, err)
	}

	early, late := base.AddDate(0, -2, 0), base.AddDate(0, 2, 0)
	flush(t, db,
		page("zz", "/", 200, 1, base),
		page("aaa", "/", 200, 1, late),
		page("aaa", "/", 200, 1, base),
		page("zz", "/", 200, 1, early),
	)

	want := []Host{{"aaa", day(base), day(late)}, {"zz", day(early), day(base)}}

	if got, err := hosts(db); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Hosts = %+v, %v; want %+v", got, err, want)
	}
}

// A day key of another shape fails Hosts.
func TestHostListCorrupt(t *testing.T) {
	db := openStore(t)
	putRaw(t, db, bktAgg, append(encKey(tagDay), 0x80), nil)

	if _, err := hosts(db); !errors.Is(err, errBadKey) {
		t.Errorf("Hosts: err = %v, want errBadKey", err)
	}
}

// Hosts reads the last day key of a host with no key after it.
func TestHostListLastKey(t *testing.T) {
	db := openStore(t)
	late := base.AddDate(0, 2, 0)

	for _, key := range [][]byte{
		timeKey(tagDay, "a", base.Format("20060102")), timeKey(tagDay, "h", base.Format("20060102")),
		timeKey(tagDay, "h", late.Format("20060102")),
	} {
		putRaw(t, db, bktAgg, key, nil)
	}

	want := []Host{{"a", "2000-01-01", "2000-01-01"}, {"h", "2000-01-01", late.Format("2006-01-02")}}
	if got, err := hosts(db); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Hosts = %+v, %v; want %+v", got, err, want)
	}
}

// A last day key of another shape, or whose day does not exist, fails Hosts.
func TestHostListCorruptLast(t *testing.T) {
	for _, date := range []string{"200001019", "20001301"} {
		db := openStore(t)
		putRaw(t, db, bktAgg, timeKey(tagDay, "h", "20000101"), nil)
		putRaw(t, db, bktAgg, timeKey(tagDay, "h", date), nil)

		if _, err := hosts(db); !errors.Is(err, errBadKey) {
			t.Errorf("Hosts with last date %q: err = %v, want errBadKey", date, err)
		}
	}
}

// Hosts reads a day key whose host length is encoded in more bytes than it needs.
func TestHostListLongLength(t *testing.T) {
	db := openStore(t)
	putRaw(t, db, bktAgg, append(encKey(tagDay), 0x81, 0x00, 'h', '2', '0', '0', '0', '0', '1', '0', '1'), nil)

	want := []Host{{"h", "2000-01-01", "2000-01-01"}}
	if got, err := hosts(db); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Hosts = %+v, %v; want %+v", got, err, want)
	}
}

// A corrupt stored value fails Totals.
func TestTotalsCorrupt(t *testing.T) {
	db := corruptStore(t)

	err := db.View(func(snapshot *Snapshot) error {
		if _, err := snapshot.Totals("bad", "2000", Filter{}); !errors.Is(err, errBadValue) {
			t.Errorf("Totals: err = %v, want errBadValue", err)
		}

		return nil
	})
	if err != nil {
		t.Errorf("View: %v", err)
	}
}

// A corrupt stored value fails Series.
func TestSeriesCorrupt(t *testing.T) {
	db := corruptStore(t)

	err := db.View(func(snapshot *Snapshot) error {
		if _, err := snapshot.Series("bad", Days, "2000", Filter{}); !errors.Is(err, errBadValue) {
			t.Errorf("Series: err = %v, want errBadValue", err)
		}

		return nil
	})
	if err != nil {
		t.Errorf("View: %v", err)
	}
}
