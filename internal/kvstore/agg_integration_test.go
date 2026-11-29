// kirika: private analytics from HTTP access logs
//
// Copyright (C) 2026 Javier Beaumont <javierbeaumont@users.noreply.github.com>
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
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/logparse"
	bolt "go.etcd.io/bbolt"
)

// Returns a store in a fresh directory, closed when the test ends.
func openStore(t *testing.T) *DB {
	t.Helper()

	db, err := Open(filepath.Join(t.TempDir(), "kirika.db"), time.Second, "UTC")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(func() { closeStore(t, db) })

	return db
}

// Applies evs in one batch with the default options and flushes it.
func flush(t *testing.T, db *DB, evs ...logparse.Event) {
	t.Helper()

	b := db.NewBatch(DefaultOptions())
	for _, ev := range evs {
		b.Apply(ev)
	}

	if _, err := db.Flush(b); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// Returns what read gives from a snapshot of db.
func viewed[T any](db *DB, read func(*Snapshot) (T, error)) (T, error) {
	var got T

	err := db.View(func(snapshot *Snapshot) error {
		var err error

		got, err = read(snapshot)

		return err
	})

	return got, err
}

func hosts(db *DB) ([]Host, error) {
	return viewed(db, (*Snapshot).Hosts)
}

func totals(t *testing.T, db *DB, host, period string, filter Filter) Counts {
	t.Helper()

	sum, err := viewed(db, func(snapshot *Snapshot) (Counts, error) { return snapshot.Totals(host, period, filter) })
	if err != nil {
		t.Fatalf("Totals(%q, %q, %+v): %v", host, period, filter, err)
	}

	return sum
}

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

func breakdown(t *testing.T, db *DB, host string, dimension Dimension, period string, filter Filter) map[string]Counts {
	t.Helper()

	byValue, err := viewed(db, func(snapshot *Snapshot) (map[string]Counts, error) {
		byValue := map[string]Counts{}

		return byValue, snapshot.Breakdown(host, period, filter, func(value string, counts []Counts) {
			byValue[value] = counts[0]
		}, dimension)
	})
	if err != nil {
		t.Fatalf("Breakdown(%q, %q, %q, %+v): %v", host, dimensionTags[dimension], period, filter, err)
	}

	return byValue
}

// Stores a raw value under key in a bucket.
func putRaw(t *testing.T, db *DB, bkt, key, v []byte) {
	t.Helper()

	err := db.file.Update(func(tx *bolt.Tx) error { return tx.Bucket(bkt).Put(key, v) })
	if err != nil {
		t.Fatalf("put: %v", err)
	}
}

// Returns c with v visits.
func withVisits(c Counts, v int64) Counts {
	c.Visits = v

	return c
}

// Totals, Series and Breakdown read what a flush stored: a host's counters over a year, a month or a day, its days or
// hours in date order, and a month's values of each dimension. An empty host reads as (none).
func TestReads(t *testing.T) {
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

	day := func(d int) string { return at(d, 0).Format("2006-01-02") }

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

	for _, tc := range []struct {
		dimension Dimension
		want      map[string]Counts
	}{
		{ClientKinds, map[string]Counts{
			"desktop": {HitBandwidth: 30, Hits: 3, PageBandwidth: 30, Pages: 2},
			"mobile":  pageCounts(1, 10),
		}},
		{Referrers, map[string]Counts{"https://r.example/": pageCounts(1, 10)}},
		{StatusCodes, map[string]Counts{"200": pageCounts(3, 40), "304": {Hits: 1}}},
		{URLs, map[string]Counts{"/": pageCounts(2, 20), "/logo.png": {Hits: 1}, "/blog": pageCounts(1, 20)}},
	} {
		if got := breakdown(t, db, "a.example", tc.dimension, "2000-01", Filter{}); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("Breakdown(%q, January) = %+v, want %+v", dimensionTags[tc.dimension], got, tc.want)
		}
	}
}

// Every read counts only what its filter picks, and leaves out a bucket or a value that counts nothing under it.
func TestFilters(t *testing.T) {
	db := openStore(t)
	bot := page("h", "/missing.png", 404, 3, at(2, 0))
	bot.UserAgent = botUA
	flush(t, db, page("h", "/", 200, 10, at(1, 0)), page("h", "/logo.png", 200, 4, at(1, 0)), bot)

	bots := Filter{Audience: Bots, Status: Errors}
	all := Filter{Audience: AllAudiences, Status: AllStatuses}

	for _, tc := range []struct {
		f    Filter
		want Counts
	}{
		{Filter{}, Counts{HitBandwidth: 14, Hits: 2, PageBandwidth: 10, Pages: 1}},
		{Filter{Kind: PageKind}, pageCounts(1, 10)},
		{Filter{Kind: FileKind}, Counts{HitBandwidth: 4, Hits: 1}},
		{bots, Counts{HitBandwidth: 3, Hits: 1}},
		{all, Counts{HitBandwidth: 17, Hits: 3, PageBandwidth: 10, Pages: 1}},
	} {
		if got := totals(t, db, "h", "2000", tc.f); got != tc.want {
			t.Errorf("Totals(%+v) = %+v, want %+v", tc.f, got, tc.want)
		}
	}

	day1, day2 := at(1, 0).Format("20060102"), at(2, 0).Format("20060102")

	for _, tc := range []struct {
		f    Filter
		want []string
	}{
		{Filter{}, []string{day1}},
		{bots, []string{day2}},
		{all, []string{day1, day2}},
		{Filter{Audience: AllAudiences, Kind: PageKind, Status: AllStatuses}, []string{day1}},
	} {
		var got []string
		for _, p := range series(t, db, "h", Days, "2000", tc.f) {
			got = append(got, p.At)
		}

		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("Series(%+v) days = %v, want %v", tc.f, got, tc.want)
		}
	}

	for _, tc := range []struct {
		f    Filter
		want int
	}{{Filter{}, 2}, {Filter{Kind: PageKind}, 1}, {Filter{Kind: FileKind}, 1}, {bots, 1}, {all, 3}} {
		if got := breakdown(t, db, "h", URLs, "2000", tc.f); len(got) != tc.want {
			t.Errorf("Breakdown(%+v) = %+v, want %d values", tc.f, got, tc.want)
		}
	}
}

// A request that counts nothing, as a 206 past byte 0 with no body, lists no value, bucket or host.
func TestNothingCounted(t *testing.T) {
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
func TestBytesOnly(t *testing.T) {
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

// A year merges its months.
func TestBreakdownPeriods(t *testing.T) {
	db := openStore(t)
	flush(t, db,
		page("h", "/", 200, 1, at(1, 0)),
		page("h", "/", 200, 1, at(1, 0).AddDate(0, 5, 0)),
		page("h", "/", 200, 1, at(1, 0).AddDate(1, 0, 0)),
	)

	for period, hits := range map[string]int64{
		"2000":    2,
		"2000-01": 1,
		at(1, 0).AddDate(0, 1, 0).Format("2006-01"): 0,
	} {
		if got := breakdown(t, db, "h", URLs, period, Filter{})["/"].Hits; got != hits {
			t.Errorf("Breakdown(%q) hits of / = %d, want %d", period, got, hits)
		}
	}
}

// Returns each call a breakdown makes of its yield, as the value and its counters in each dimension.
func rows(t *testing.T, db *DB, period string, filter Filter, dimensions ...Dimension) []string {
	t.Helper()

	got, err := viewed(db, func(snapshot *Snapshot) ([]string, error) {
		var got []string

		err := snapshot.Breakdown("h", period, filter, func(value string, counts []Counts) {
			got = append(got, fmt.Sprintf("%s %+v", value, counts))
		}, dimensions...)

		return got, err
	})
	if err != nil {
		t.Fatalf("Breakdown(%q, %+v, %d): %v", period, filter, dimensions, err)
	}

	return got
}

// A year's values come in value order whichever month holds them, each once with its months added.
func TestBreakdownOrder(t *testing.T) {
	db := openStore(t)
	flush(t, db,
		page("h", "/c", 200, 1, at(1, 0)),
		page("h", "/a/b", 200, 1, at(1, 0)),
		page("h", "/a", 200, 1, at(1, 0).AddDate(0, 1, 0)),
		page("h", "/b", 200, 1, at(1, 0)),
		page("h", "/b", 200, 1, at(1, 0).AddDate(0, 2, 0)),
		page("h", "/Z", 200, 1, at(1, 0).AddDate(0, 11, 0)),
		page("other", "/0", 200, 1, at(1, 0)),
	)

	one, two := []Counts{pageCounts(1, 1)}, []Counts{pageCounts(2, 2)}
	want := []string{
		fmt.Sprintf("/Z %+v", one), fmt.Sprintf("/a %+v", one), fmt.Sprintf("/a/b %+v", one),
		fmt.Sprintf("/b %+v", two), fmt.Sprintf("/c %+v", one),
	}

	if got := rows(t, db, "2000", Filter{}, URLs); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of the year = %q, want %q", got, want)
	}

	want = []string{want[2], fmt.Sprintf("/b %+v", one), want[4]}
	if got := rows(t, db, "2000-01", Filter{}, URLs); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of January = %q, want %q", got, want)
	}
}

// The values of twelve months and two dimensions come in order, each once, with the hits of its months in its dimension
// and none in the other.
func TestBreakdownMonths(t *testing.T) {
	db := openStore(t)
	want := map[string][2]int64{} // the hits as a referrer and as a URL

	var events []logparse.Event

	for value := range 60 {
		for month := range 12 {
			if (value*7+month*3)%4 > 1 {
				continue
			}

			event := page("h", fmt.Sprintf("/v%02d", value), 200, 1, base.AddDate(0, month, 0))
			event.Referer = fmt.Sprintf("https://r%02d.example/", (value*5+month)%40)
			events = append(events, event)

			referrer, url := want[event.Referer], want[event.Path]
			referrer[0]++
			url[1]++
			want[event.Referer], want[event.Path] = referrer, url
		}
	}

	flush(t, db, events...)

	var values []string

	got := map[string][2]int64{}

	err := db.View(func(snapshot *Snapshot) error {
		return snapshot.Breakdown("h", "2000", Filter{}, func(value string, counts []Counts) {
			values = append(values, value)
			got[value] = [2]int64{counts[0].Hits, counts[1].Hits}
		}, Referrers, URLs)
	})
	if err != nil {
		t.Fatalf("Breakdown: %v", err)
	}

	if !slices.IsSorted(values) || len(values) != len(want) {
		t.Errorf("values = %q, want the %d of the referrers and the URLs, each once and in order", values, len(want))
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("hits as a referrer and as a URL = %v, want %v", got, want)
	}
}

// A value comes once with its counters in each dimension, in the order asked and zero where it counts nothing. One that
// counts nothing in any is left out.
func TestBreakdownDimensions(t *testing.T) {
	db := openStore(t)
	flush(t, db,
		from(ip(0), page("h", "/in", 200, 1, at(1, 0))),
		from(ip(0), page("h", "/out", 200, 1, at(1, 0).Add(time.Minute))),
		from(ip(0), page("h", "/missing", 404, 1, at(1, 0).Add(time.Minute))),
		from(ip(1), page("h", "/late", 200, 1, at(2, 0))), // ends the visit of the first client
	)

	none, hit, visit := Counts{}, pageCounts(1, 1), Counts{Visits: 1}
	want := []string{
		fmt.Sprintf("/in %+v", []Counts{none, hit, visit}),
		fmt.Sprintf("/late %+v", []Counts{none, hit, visit}),
		fmt.Sprintf("/out %+v", []Counts{visit, hit, none}),
	}

	if got := rows(t, db, "2000", Filter{}, Exits, URLs, Entries); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown = %q, want %q", got, want)
	}

	want = slices.Insert(want, 2, fmt.Sprintf("/missing %+v", []Counts{none, hit, none}))
	if got := rows(t, db, "2000", Filter{Status: AllStatuses}, Exits, URLs, Entries); !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of every status = %q, want %q", got, want)
	}

	if got, want := rows(t, db, "2000", Filter{}, Entries, Entries), []string{
		fmt.Sprintf("/in %+v", []Counts{visit, visit}), fmt.Sprintf("/late %+v", []Counts{visit, visit}),
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("Breakdown of the entries twice = %q, want %q", got, want)
	}
}

// Every read of a snapshot shares one read transaction, and View returns the error of its function.
func TestView(t *testing.T) {
	db := openStore(t)
	before := db.file.Stats().TxN
	failed := errors.New("failed")

	err := db.View(func(snapshot *Snapshot) error {
		_, totalsErr := snapshot.Totals("h", "2000", Filter{})
		_, seriesErr := snapshot.Series("h", Days, "2000", Filter{})
		breakdownErr := snapshot.Breakdown("h", "2000", Filter{}, discard, URLs)
		_, hostsErr := snapshot.Hosts()
		_, uniqueErr := snapshot.Unique("2000", Filter{}, "h")

		if err := errors.Join(totalsErr, seriesErr, breakdownErr, hostsErr, uniqueErr); err != nil {
			t.Errorf("reads of a snapshot: %v", err)
		}

		return failed
	})
	if !errors.Is(err, failed) {
		t.Errorf("View: err = %v, want its function's", err)
	}

	if got := db.file.Stats().TxN - before; got != 1 {
		t.Errorf("a view with five reads started %d read transactions, want 1", got)
	}
}

// A read of a snapshot panics after its View returns.
func TestViewEnds(t *testing.T) {
	db := openStore(t)

	var kept *Snapshot

	err := db.View(func(snapshot *Snapshot) error {
		kept = snapshot

		return nil
	})
	if err != nil {
		t.Fatalf("View: %v", err)
	}

	defer func() {
		if got, want := recover(), "kvstore: snapshot read outside its View"; got != want {
			t.Errorf("Hosts after View panicked with %v, want %q", got, want)
		}
	}()

	_, _ = kept.Hosts()
}

// A host is read in any letter case, a long one is clipped, and a host never reads another whose name starts with it.
func TestHosts(t *testing.T) {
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

	day := func(when time.Time) string { return when.Format("2006-01-02") }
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

// Bandwidth is capped at math.MaxInt64 across flushes.
func TestBandwidthCappedAcrossFlushes(t *testing.T) {
	db := openStore(t)
	ev := page("h", "/", 200, math.MaxInt64, base)
	flush(t, db, ev)
	flush(t, db, ev)

	got := totals(t, db, "h", "2000", Filter{})
	if got.HitBandwidth != math.MaxInt64 || got.PageBandwidth != math.MaxInt64 {
		t.Errorf("bandwidth = %d, %d of pages; want math.MaxInt64 for both", got.HitBandwidth, got.PageBandwidth)
	}
}

// A breakdown caps at math.MaxInt64 the bandwidth it adds across a year's months.
func TestBreakdownCapped(t *testing.T) {
	db := openStore(t)
	flush(t, db, page("h", "/", 200, math.MaxInt64, base), page("h", "/", 200, math.MaxInt64, base.AddDate(0, 1, 0)))

	got := breakdown(t, db, "h", URLs, "2000", Filter{})["/"]
	if got.HitBandwidth != math.MaxInt64 || got.PageBandwidth != math.MaxInt64 || got.Hits != 2 {
		t.Errorf("counters of / = %+v, want 2 hits and math.MaxInt64 for both bandwidths", got)
	}
}

// A flush adds to the stored counters and empties the batch.
func TestFlushAdds(t *testing.T) {
	db := openStore(t)
	ev := from(ip(0), page("h", "/", 200, 3, base))

	b := db.NewBatch(DefaultOptions())
	b.Apply(ev)
	b.SetState("/a.log", LogState{Offset: 1})

	for range 2 {
		if _, err := db.Flush(b); err != nil {
			t.Fatalf("flush: %v", err)
		}

		if len(b.d) != 0 || len(b.uniques) != 0 || len(b.events) != 0 || len(b.state) != 0 {
			t.Fatalf("the batch keeps %d counters, clients of %d sketches, %d pages and %d log states after a flush",
				len(b.d), len(b.uniques), len(b.events), len(b.state))
		}

		if !b.newestPage.IsZero() || len(b.clientPages) != 0 {
			t.Fatalf("the batch keeps its newest page %v and the pages of %d years after a flush", b.newestPage,
				len(b.clientPages))
		}
	}

	flush(t, db, ev)
	flush(t, db)

	if got, want := totals(t, db, "h", "2000", Filter{}), withVisits(pageCounts(2, 6), 1); got != want {
		t.Errorf("Totals = %+v, want %+v", got, want)
	}
}

// A corrupt stored value fails every read of it, and a flush onto it writes nothing and keeps the batch.
func TestCorruptValue(t *testing.T) {
	db := openStore(t)
	putRaw(t, db, bktAgg, timeKey(tagDay, "bad", base.Format("20060102")), []byte{0})
	putRaw(t, db, bktAgg, dimKey(tagURL, "bad", base.Format("200601"), "/"), []byte{0})
	putRaw(t, db, bktAgg, dimKey(tagURL, "first", base.Format("200601"), "/"), []byte{0})

	for _, readable := range []string{"+", ","} {
		key := dimKey(tagURL, "bad", base.Format("200601"), readable)
		putRaw(t, db, bktAgg, key, encodeTally(tally{{0, Counts{Hits: 1}}}))
	}

	err := db.View(func(snapshot *Snapshot) error {
		if _, err := snapshot.Totals("bad", "2000", Filter{}); !errors.Is(err, errBadValue) {
			t.Errorf("Totals: err = %v, want errBadValue", err)
		}

		if _, err := snapshot.Series("bad", Days, "2000", Filter{}); !errors.Is(err, errBadValue) {
			t.Errorf("Series: err = %v, want errBadValue", err)
		}

		var yielded []string

		err := snapshot.Breakdown("bad", "2000", Filter{}, func(value string, _ []Counts) {
			yielded = append(yielded, value)
		}, URLs)
		if !errors.Is(err, errBadValue) || !reflect.DeepEqual(yielded, []string{"+"}) {
			t.Errorf("Breakdown: err = %v after %q, want errBadValue after the first value", err, yielded)
		}

		err = snapshot.Breakdown("first", "2000", Filter{}, func(string, []Counts) {
			t.Error("Breakdown of a month whose first value is corrupt called yield")
		}, URLs)
		if !errors.Is(err, errBadValue) {
			t.Errorf("Breakdown of a month whose first value is corrupt: err = %v, want errBadValue", err)
		}

		return nil
	})
	if err != nil {
		t.Errorf("View: %v", err)
	}

	batch := db.NewBatch(DefaultOptions())
	batch.Apply(from(ip(0), page("good", "/", 200, 1, base)))
	batch.Apply(page("bad", "/", 200, 1, base))
	batch.SetState("/a.log", LogState{Offset: 1})

	if _, err := db.Flush(batch); !errors.Is(err, errBadValue) {
		t.Fatalf("Flush: err = %v, want errBadValue", err)
	}

	if got := totals(t, db, "good", "2000", Filter{}); got != (Counts{}) {
		t.Errorf("Totals of good after the failed flush = %+v, want none", got)
	}

	if got := unique(t, db, "good", "2000", Filter{}); got != 0 {
		t.Errorf("unique visitors of good after the failed flush = %d, want 0", got)
	}

	if state, ok := logState(t, db, "/a.log"); ok {
		t.Errorf("log state after the failed flush = %+v, want none", state)
	}

	repaired := encodeTally(tally{{0, Counts{}}})
	putRaw(t, db, bktAgg, timeKey(tagDay, "bad", base.Format("20060102")), repaired)
	putRaw(t, db, bktAgg, dimKey(tagURL, "bad", base.Format("200601"), "/"), repaired)

	if _, err := db.Flush(batch); err != nil {
		t.Fatalf("Flush after the repair: %v", err)
	}

	if got := totals(t, db, "good", "2000", Filter{}).Hits; got != 1 {
		t.Errorf("hits of good after the repair = %d, want 1", got)
	}

	if got := unique(t, db, "good", "2000", Filter{}); got != 1 {
		t.Errorf("unique visitors of good after the repair = %d, want 1", got)
	}

	if got, ok := logState(t, db, "/a.log"); !ok || got != (LogState{Offset: 1}) {
		t.Errorf("log state after the repair = %+v, %v; want offset 1", got, ok)
	}
}
