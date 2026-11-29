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

//go:build unit

package kvstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/logparse"
	"github.com/javierbeaumont/kirika/internal/uaclass"
)

// A bucket in memory that records its puts in order and fails the put of failKey.
type fakeBucket struct {
	failKey string
	puts    []string
	stored  map[string][]byte
}

var errFakePut = errors.New("fake put")

func (bucket *fakeBucket) Get(key []byte) []byte {
	return bucket.stored[string(key)]
}

func (bucket *fakeBucket) Put(key, value []byte) error {
	if string(key) == bucket.failKey {
		return errFakePut
	}

	bucket.puts = append(bucket.puts, string(key))
	bucket.stored[string(key)] = value

	return nil
}

// Returns an empty batch, with no store, that counts by the rules of o in loc.
func batchIn(loc *time.Location, o Options) *Batch {
	return (&DB{location: loc}).NewBatch(o)
}

// Returns a batch in UTC with the default options and evs applied.
func applied(evs ...logparse.Event) *Batch {
	b := batchIn(time.UTC, DefaultOptions())
	for _, ev := range evs {
		b.Apply(ev)
	}

	return b
}

// Returns the counters of each key of the batch that starts with prefix and counts something under f, by the rest of
// the key.
func counted(b *Batch, prefix []byte, f Filter) map[string]Counts {
	out := map[string]Counts{}

	for k, t := range b.d {
		rest, found := strings.CutPrefix(k, string(prefix))
		if counts := f.sum(t); found && counts != (Counts{}) {
			out[rest] = counts
		}
	}

	return out
}

// A request counts in its host's hour and day, and in its month's path, status, referrer and client kind. An empty host
// counts under (none).
func TestApply(t *testing.T) {
	referred := page("a.example", "/", 200, 10, at(1, 10))
	referred.Referer = "https://r.example/"
	mobile := page("a.example", "/", 200, 10, at(1, 10))
	mobile.UserAgent = mobileUA
	jan, feb := at(1, 0), at(1, 0).AddDate(0, 1, 0)
	b := applied(
		referred,
		mobile,
		page("a.example", "/logo.png", 304, 0, at(1, 11)),
		page("a.example", "/blog", 200, 20, at(2, 0)),
		page("", "/", 200, 5, at(2, 0)),
		page("a.example", "/", 200, 7, feb),
	)

	hour := func(host string, tm time.Time) string { return string(timeKey(tagHour, host, tm.Format("2006010215"))) }
	day := func(host string, tm time.Time) string { return string(timeKey(tagDay, host, tm.Format("20060102"))) }
	dim := func(tag, host string, tm time.Time, v string) string {
		return string(dimKey(tag, host, tm.Format("200601"), v))
	}

	want := map[string]Counts{
		hour("a.example", at(1, 10)):                        pageCounts(2, 20),
		hour("a.example", at(1, 11)):                        {Hits: 1},
		hour("a.example", at(2, 0)):                         pageCounts(1, 20),
		hour("a.example", feb):                              pageCounts(1, 7),
		hour("(none)", at(2, 0)):                            pageCounts(1, 5),
		day("a.example", jan):                               {HitBandwidth: 20, Hits: 3, PageBandwidth: 20, Pages: 2},
		day("a.example", at(2, 0)):                          pageCounts(1, 20),
		day("a.example", feb):                               pageCounts(1, 7),
		day("(none)", at(2, 0)):                             pageCounts(1, 5),
		dim(tagURL, "a.example", jan, "/"):                  pageCounts(2, 20),
		dim(tagURL, "a.example", jan, "/logo.png"):          {Hits: 1},
		dim(tagURL, "a.example", jan, "/blog"):              pageCounts(1, 20),
		dim(tagURL, "a.example", feb, "/"):                  pageCounts(1, 7),
		dim(tagURL, "(none)", jan, "/"):                     pageCounts(1, 5),
		dim(tagStat, "a.example", jan, "200"):               pageCounts(3, 40),
		dim(tagStat, "a.example", jan, "304"):               {Hits: 1},
		dim(tagStat, "a.example", feb, "200"):               pageCounts(1, 7),
		dim(tagStat, "(none)", jan, "200"):                  pageCounts(1, 5),
		dim(tagRef, "a.example", jan, "https://r.example/"): pageCounts(1, 10),
		dim(tagCli, "a.example", jan, "desktop"):            {HitBandwidth: 30, Hits: 3, PageBandwidth: 30, Pages: 2},
		dim(tagCli, "a.example", jan, "mobile"):             pageCounts(1, 10),
		dim(tagCli, "a.example", feb, "desktop"):            pageCounts(1, 7),
		dim(tagCli, "(none)", jan, "desktop"):               pageCounts(1, 5),
	}

	got := counted(b, nil, Filter{})
	for k, c := range want {
		if got[k] != c {
			t.Errorf("%q = %+v, want %+v", k, got[k], c)
		}
	}

	for k, c := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("%q = %+v, want none", k, c)
		}
	}
}

// Checks the class each request is counted in, its client kind and its status.
func TestClasses(t *testing.T) {
	withUserAgent := func(event logparse.Event, userAgent string) logparse.Event {
		event.UserAgent = userAgent

		return event
	}
	withoutUserAgent := func(event logparse.Event) logparse.Event {
		event.HasUserAgent, event.UserAgent = false, ""

		return event
	}

	for _, tc := range []struct {
		name  string
		event logparse.Event
		bot   bool
		group int
	}{
		{"200", page("h", "/", 200, 1, base), false, groupCorrect},
		{"robots.txt escaped", page("h", "/robots%2Etxt", 200, 1, base), true, groupCorrect},
		{"206", page("h", "/", 206, 1, base), false, groupCorrect},
		{"304", page("h", "/", 304, 1, base), false, groupCorrect},
		{"100", page("h", "/", 100, 1, base), false, groupOther},
		{"204", page("h", "/", 204, 1, base), false, groupOther},
		{"301", page("h", "/", 301, 1, base), false, groupOther},
		{"399", page("h", "/", 399, 1, base), false, groupOther},
		{"400", page("h", "/", 400, 1, base), false, groupError},
		{"500", page("h", "/", 500, 1, base), false, groupError},
		{"999", page("h", "/", 999, 1, base), false, groupError},
		{"no status", page("h", "/", 0, 1, base), false, groupError},
		{"bot marker", withUserAgent(page("h", "/", 200, 1, base), botUA), true, groupCorrect},
		{"empty user agent", withUserAgent(page("h", "/", 404, 1, base), ""), true, groupError},
		{"no user agent in the log", withoutUserAgent(page("h", "/", 404, 1, base)), false, groupError},
		{"robots.txt", page("h", "/robots.txt", 200, 1, base), true, groupCorrect},
		{"robots.txt in any case", page("h", "/x/ROBOTS.TXT", 200, 1, base), true, groupCorrect},
		{"robots.txt as a prefix", page("h", "/robots.txt.bak", 200, 1, base), false, groupCorrect},
		{
			"robots.txt with no user agent in the log", withoutUserAgent(page("h", "/robots.txt", 200, 1, base)), true,
			groupCorrect,
		},
	} {
		batch := applied(tc.event)

		got := batch.d[string(timeKey(tagDay, "h", base.Format("20060102")))]
		if want := newClass(tc.bot, tc.group); len(got) != 1 || got[0].class != want {
			t.Errorf("%s: counted in %+v, want class %d only", tc.name, got, want)
		}

		clientKind := uaclass.Desktop

		switch {
		case tc.bot:
			clientKind = uaclass.Bot
		case !tc.event.HasUserAgent:
			clientKind = uaclass.Unknown
		}

		all := Filter{Audience: AllAudiences, Status: AllStatuses}
		month := base.Format("200601")

		if got := counted(batch, encKey(tagCli, "h", month), all); len(got) != 1 || got[clientKind].HitBandwidth != 1 {
			t.Errorf("%s: clients = %+v, want %s", tc.name, got, clientKind)
		}

		statuses := counted(batch, encKey(tagStat, "h", month), all)
		if want := strconv.Itoa(tc.event.Status); tc.event.Status == 0 && len(statuses) != 0 ||
			tc.event.Status != 0 && (len(statuses) != 1 || statuses[want].HitBandwidth != 1) {
			t.Errorf("%s: statuses = %+v, want %q only, or none without a status", tc.name, statuses, want)
		}
	}
}

// A 206 counts a hit only when it starts at byte 0, and its bytes always.
func TestPartialContent(t *testing.T) {
	first := page("h", "/v.mp4", 206, 100, base)
	first.FirstPart = true
	b := applied(
		first,
		page("h", "/v.mp4", 206, 50, base),
		page("h", "/doc", 206, 30, base),
		page("h", "/x.mp4", 200, 5, base),
	)

	want := map[string]Counts{base.Format("20060102"): {HitBandwidth: 185, Hits: 2, PageBandwidth: 30}}
	if got := counted(b, encKey(tagDay, "h"), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("days = %+v, want %+v", got, want)
	}
}

// A 206 past byte 0 with no body leaves no key in the batch.
func TestNothingApplied(t *testing.T) {
	if b := applied(page("h", "/v.mp4", 206, 0, base)); len(b.d) != 0 {
		t.Errorf("keys = %v, want none", b.d)
	}
}

// Hours, days and months are those of the batch's zone: the first instant of 2000 in each zone counts in its first hour
// of 2000. The zones lie behind and ahead of UTC, by whole hours or not, and one is on daylight saving time.
func TestZone(t *testing.T) {
	for _, tc := range []struct {
		zone   string
		offset time.Duration // from UTC, in January 2000
	}{
		{"America/New_York", -5 * time.Hour},
		{"UTC", 0},
		{"Europe/Madrid", time.Hour},
		{"Asia/Kolkata", 5*time.Hour + 30*time.Minute},
		{"Asia/Kathmandu", 5*time.Hour + 45*time.Minute},
		{"Pacific/Auckland", 13 * time.Hour},
	} {
		loc, err := time.LoadLocation(tc.zone)
		if err != nil {
			t.Fatalf("load %s: %v", tc.zone, err)
		}

		b := batchIn(loc, DefaultOptions())
		b.Apply(page("h", "/", 200, 1, base.Add(-tc.offset)))

		for _, c := range []struct {
			what   string
			prefix []byte
			want   string
		}{
			{"hours", encKey(tagHour, "h"), "2000010100"},
			{"days", encKey(tagDay, "h"), "20000101"},
			{"paths", encKey(tagURL, "h", "200001"), "/"},
		} {
			want := map[string]Counts{c.want: pageCounts(1, 1)}
			if got := counted(b, c.prefix, Filter{}); !reflect.DeepEqual(got, want) {
				t.Errorf("%s in %s = %+v, want %+v", c.what, tc.zone, got, want)
			}
		}
	}
}

// A daylight saving change merges two hours into one or leaves one empty. In Madrid, the clock goes back from 03:00 to
// 02:00 on the last Sunday of October, and forward from 02:00 to 03:00 on the last Sunday of March, both at 01:00 UTC.
func TestDaylightSaving(t *testing.T) {
	madrid, err := time.LoadLocation("Europe/Madrid")
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	b := batchIn(madrid, DefaultOptions())
	back, forward := base.AddDate(0, 9, 28), base.AddDate(0, 2, 25)

	for _, hour := range []time.Time{back, back.Add(time.Hour), forward, forward.Add(time.Hour)} {
		b.Apply(page("h", "/", 200, 1, hour.Add(30*time.Minute)))
	}

	for _, tc := range []struct {
		day   time.Time
		hours map[string]int64
	}{
		{back, map[string]int64{"02": 2}},
		{forward, map[string]int64{"01": 1, "03": 1}},
	} {
		got := map[string]int64{}
		for hour, c := range counted(b, timeKey(tagHour, "h", tc.day.Format("20060102")), Filter{}) {
			got[hour] = c.Hits
		}

		if !reflect.DeepEqual(got, tc.hours) {
			t.Errorf("hits per hour of %s = %v, want %v", tc.day.Format("January"), got, tc.hours)
		}
	}
}

// Check refuses options with no valid code, a valid code outside 100-999 or a visit timeout under a second or over 31
// days, and NewBatch panics with its error.
func TestCheck(t *testing.T) {
	for _, tc := range []struct {
		codes   []int
		timeout time.Duration
		want    string
	}{
		{nil, time.Hour, "kvstore: no valid status code"},
		{[]int{}, time.Hour, "kvstore: no valid status code"},
		{[]int{200, 0}, time.Hour, "kvstore: valid status code 0 is outside 100-999"},
		{[]int{99}, time.Hour, "kvstore: valid status code 99 is outside 100-999"},
		{[]int{1000}, time.Hour, "kvstore: valid status code 1000 is outside 100-999"},
		{[]int{200}, time.Second - time.Nanosecond, "kvstore: visit timeout 999.999999ms is under a second"},
		{[]int{200}, 0, "kvstore: visit timeout 0s is under a second"},
		{[]int{200}, -time.Second, "kvstore: visit timeout -1s is under a second"},
		{[]int{200}, abandonedAfter + time.Second, "kvstore: visit timeout 744h0m1s is over 31 days"},
		{[]int{100, 999}, time.Second, ""},
		{[]int{200}, abandonedAfter, ""},
	} {
		options := Options{ValidCodes: tc.codes, VisitTimeout: tc.timeout}

		got := ""
		if err := options.Check(); err != nil {
			got = err.Error()
		}

		if got != tc.want {
			t.Errorf("Check with codes %v and timeout %v = %q, want %q", tc.codes, tc.timeout, got, tc.want)
		}

		func() {
			defer func() {
				got := ""
				if panicked := recover(); panicked != nil {
					got = fmt.Sprint(panicked)
				}

				if got != tc.want {
					t.Errorf("NewBatch with codes %v and timeout %v panicked with %q, want %q", tc.codes, tc.timeout,
						got, tc.want)
				}
			}()

			batchIn(time.UTC, options)
		}()
	}
}

// The valid codes are an option: with only 200, a 304 is not correct.
func TestValidCodes(t *testing.T) {
	b := batchIn(time.UTC, Options{ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout})
	b.Apply(page("h", "/", 200, 1, base))
	b.Apply(page("h", "/", 304, 2, base))

	day := base.Format("20060102")

	if got := counted(b, encKey(tagDay, "h"), Filter{})[day]; got != pageCounts(1, 1) {
		t.Errorf("day = %+v, want the 200 only", got)
	}

	if got := counted(b, encKey(tagDay, "h"), Filter{Status: AllStatuses})[day]; got != pageCounts(2, 3) {
		t.Errorf("day of every status = %+v, want both", got)
	}
}

// An index page counts under its directory, with the default index pages or others, in any script, and a file never
// does.
func TestIndexPages(t *testing.T) {
	ym := base.Format("200601")
	b := applied(
		page("h", "/", 200, 1, base),
		page("h", "/index.html", 200, 1, base),
		page("h", "/blog/index.php", 200, 1, base),
		page("h", "/myindex.html", 200, 1, base),
	)

	want := map[string]Counts{"/": pageCounts(2, 2), "/blog/": pageCounts(1, 1), "/myindex.html": pageCounts(1, 1)}
	if got := counted(b, encKey(tagURL, "h", ym), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with the default index pages = %+v, want %+v", got, want)
	}

	b = batchIn(time.UTC, Options{
		IndexPages: []string{"default.htm", "index.png"}, ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout,
	})
	for _, path := range []string{"/default.htm", "/index.html", "/index.png"} {
		b.Apply(page("o", path, 200, 1, base))
	}

	want = map[string]Counts{
		"/":           pageCounts(1, 1),
		"/index.html": pageCounts(1, 1),
		"/index.png":  {HitBandwidth: 1, Hits: 1},
	}
	if got := counted(b, encKey(tagURL, "o", ym), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with default.htm and index.png = %+v, want %+v", got, want)
	}

	b = batchIn(time.UTC, Options{
		IndexPages: []string{"\u00edndice.html"}, ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout,
	})
	for _, path := range []string{"/docs/\u00edndice.html", "/docs/%c3%adndice.html"} {
		b.Apply(page("p", path, 200, 1, base))
	}

	if got := counted(b, encKey(tagURL, "p", ym), Filter{}); !reflect.DeepEqual(got, map[string]Counts{
		"/docs/": pageCounts(2, 2),
	}) {
		t.Errorf("paths with an index page in another script = %+v, want /docs/ twice", got)
	}
}

// A path and a referrer count once whichever way the log escapes them. A file escaped is still a file.
func TestOneSpelling(t *testing.T) {
	var evs []logparse.Event

	for _, spelling := range []string{"a%C3%B1o", "a%c3%b1o", "a\u00f1o"} {
		ev := page("h", "/"+spelling, 200, 1, base)
		ev.Referer = "https://r.example/" + spelling
		evs = append(evs, ev)
	}

	b := applied(evs...)
	month := base.Format("200601")

	if got := counted(b, encKey(tagURL, "h", month), Filter{}); !reflect.DeepEqual(got, map[string]Counts{
		"/a%C3%B1o": pageCounts(3, 3),
	}) {
		t.Errorf("paths = %+v, want /a%%C3%%B1o thrice", got)
	}

	if got := counted(b, encKey(tagRef, "h", month), Filter{}); !reflect.DeepEqual(got, map[string]Counts{
		"https://r.example/a%C3%B1o": pageCounts(3, 3),
	}) {
		t.Errorf("referrers = %+v, want https://r.example/a%%C3%%B1o thrice", got)
	}

	b = applied(page("h", "/logo%2epng", 200, 1, base))
	if got := counted(b, encKey(tagURL, "h", month), Filter{}); !reflect.DeepEqual(got, map[string]Counts{
		"/logo.png": {HitBandwidth: 1, Hits: 1},
	}) {
		t.Errorf("paths = %+v, want the file /logo.png", got)
	}
}

// A batch counts a NotPages type as a file and a Pages type as a page.
func TestPageLists(t *testing.T) {
	options := DefaultOptions()
	options.NotPages, options.Pages = []string{"action"}, []string{"json"}
	batch := batchIn(time.UTC, options)
	batch.Apply(page("h", "/save.action", 200, 1, base))
	batch.Apply(page("h", "/data.json", 200, 1, base))

	want := map[string]Counts{"/data.json": pageCounts(1, 1), "/save.action": {HitBandwidth: 1, Hits: 1}}
	if got := counted(batch, encKey(tagURL, "h", base.Format("200601")), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("paths = %+v, want %+v", got, want)
	}
}

// A referrer counts without its query, and not at all when nothing else is left.
func TestReferrerQuery(t *testing.T) {
	var evs []logparse.Event

	for _, ref := range []string{"https://r.example/p?q=1", "https://r.example/p", "?q=1"} {
		ev := page("h", "/", 200, 1, base)
		ev.Referer = ref
		evs = append(evs, ev)
	}

	b := applied(evs...)

	want := map[string]Counts{"https://r.example/p": pageCounts(2, 2)}
	if got := counted(b, encKey(tagRef, "h", base.Format("200601")), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers = %+v, want %+v", got, want)
	}
}

// A path and a referrer lose a fragment. A path loses it before it is checked for a page or an index page, and a
// referrer left empty counts nothing.
func TestFragment(t *testing.T) {
	month := base.Format("200601")
	css := page("h", "/app.css#v1", 200, 1, base)
	css.Referer = "#top"
	section := page("h", "/page#section-2", 200, 1, base)
	section.Referer = "https://r.example/p#top-1"
	batch := applied(css, section, page("h", "/index.html#top", 200, 1, base))

	want := map[string]Counts{"/": pageCounts(1, 1), "/app.css": {HitBandwidth: 1, Hits: 1}, "/page": pageCounts(1, 1)}
	if got := counted(batch, encKey(tagURL, "h", month), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("paths = %+v, want %+v", got, want)
	}

	want = map[string]Counts{"https://r.example/p": pageCounts(1, 1)}
	if got := counted(batch, encKey(tagRef, "h", month), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers = %+v, want %+v", got, want)
	}
}

// A query starts only at "?" by default, and also at an added separator, as the log wrote it. A path loses its query
// before it is checked for a page, an index page or robots.txt.
func TestQuerySeparators(t *testing.T) {
	ym := base.Format("200601")
	ev := page("h", "/app;s=1", 200, 1, base)
	ev.Referer = "https://r.example/p;s=1"
	b := applied(ev)

	want := map[string]Counts{"/app;s=1": pageCounts(1, 1)}
	if got := counted(b, encKey(tagURL, "h", ym), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("paths by default = %+v, want %+v", got, want)
	}

	want = map[string]Counts{"https://r.example/p;s=1": pageCounts(1, 1)}
	if got := counted(b, encKey(tagRef, "h", ym), Filter{}); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers by default = %+v, want %+v", got, want)
	}

	b = batchIn(time.UTC, Options{
		IndexPages:      []string{"index.html"},
		QuerySeparators: ";",
		ValidCodes:      []int{200},
		VisitTimeout:    DefaultVisitTimeout,
	})

	for _, path := range []string{"/app;s=1", "/index.html;s=1", "/logo.png;v=2", "/robots.txt;s=1"} {
		ev := page("o", path, 200, 1, base)
		ev.Referer = "https://r.example/p;s=1"
		b.Apply(ev)
	}

	all := Filter{Audience: AllAudiences}
	want = map[string]Counts{
		"/":           pageCounts(1, 1),
		"/app":        pageCounts(1, 1),
		"/logo.png":   {HitBandwidth: 1, Hits: 1},
		"/robots.txt": {HitBandwidth: 1, Hits: 1},
	}

	if got := counted(b, encKey(tagURL, "o", ym), all); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with ; = %+v, want %+v", got, want)
	}

	if got := counted(b, encKey(tagCli, "o", ym), all)["bot"].Hits; got != 1 {
		t.Errorf("bot hits with ; = %d, want 1 for robots.txt", got)
	}

	want = map[string]Counts{"https://r.example/p": {HitBandwidth: 4, Hits: 4, PageBandwidth: 2, Pages: 2}}
	if got := counted(b, encKey(tagRef, "o", ym), all); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers with ; = %+v, want %+v", got, want)
	}

	b = batchIn(time.UTC, Options{QuerySeparators: "|", ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout})
	ev = page("p", "/a|b", 200, 1, base)
	ev.Referer = "https://r.example/p|s=1"
	b.Apply(ev)

	want = map[string]Counts{"/a": pageCounts(1, 1)}
	if got := counted(b, encKey(tagURL, "p", ym), all); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with | = %+v, want /a: a query is cut before its spelling changes", got)
	}

	want = map[string]Counts{"https://r.example/p": pageCounts(1, 1)}
	if got := counted(b, encKey(tagRef, "p", ym), all); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers with | = %+v, want https://r.example/p", got)
	}
}

// A day key gives its host and day, whether the host's length takes one byte of it or two. A key of another shape or
// with a day that does not exist is refused.
func TestSplitDay(t *testing.T) {
	prefixLen := len(encKey(tagDay))
	when := base.AddDate(0, 1, 2)
	date := when.Format("20060102")

	for _, host := range []string{"h", strings.Repeat("h", 200)} {
		name, day, ok := splitDay(timeKey(tagDay, host, date)[prefixLen:])
		if want := when.Format("2006-01-02"); !ok || name != host || day != want {
			t.Errorf("splitDay of %.10q... = %.10q..., %q, %v; want %q", host, name, day, ok, want)
		}
	}

	good := timeKey(tagDay, "h", date)[prefixLen:]

	for name, rest := range map[string][]byte{
		"cut length":     bytes.Repeat([]byte{0x80}, 8),
		"wrapped length": binary.AppendUvarint(nil, math.MaxUint64-7),
		"long date":      append(bytes.Clone(good), '0'),
		"letter in date": timeKey(tagDay, "h", date[:7]+"x")[prefixLen:],
		"month 13":       timeKey(tagDay, "h", date[:4]+"13"+date[6:])[prefixLen:],
	} {
		if _, _, ok := splitDay(rest); ok {
			t.Errorf("%s %q: split", name, rest)
		}
	}
}

// Bandwidth is capped at math.MaxInt64 within a batch.
func TestBandwidthCapped(t *testing.T) {
	ev := page("h", "/", 200, math.MaxInt64, base)

	got := counted(applied(ev, ev), encKey(tagDay, "h"), Filter{})[base.Format("20060102")]
	if got.HitBandwidth != math.MaxInt64 || got.PageBandwidth != math.MaxInt64 {
		t.Errorf("bandwidth = %d, %d of pages; want math.MaxInt64 for both", got.HitBandwidth, got.PageBandwidth)
	}
}

// Apply panics on a negative size or on a year outside 0-9999 in the batch's zone.
func TestApplyPanics(t *testing.T) {
	zone := time.FixedZone("UTC+1", 3600)
	first0 := base.AddDate(-2000, 0, 0).Add(-time.Hour)    // the first instant of the year 0 in zone
	first10000 := base.AddDate(8000, 0, 0).Add(-time.Hour) // the first instant of the year 10000 in zone

	for _, tc := range []struct {
		name  string
		event logparse.Event
		want  string
	}{
		{"negative size", page("h", "/", 200, -1, base), "kvstore: event size -1 is negative"},
		{"year -1", page("h", "/", 200, 1, first0.Add(-time.Second)), "kvstore: event year -1 is outside 0-9999"},
		{"year 0", page("h", "/", 200, 1, first0), ""},
		{"year 9999", page("h", "/", 200, 1, first10000.Add(-time.Second)), ""},
		{"year 10000", page("h", "/", 200, 1, first10000), "kvstore: event year 10000 is outside 0-9999"},
	} {
		func() {
			defer func() {
				got := ""
				if panicked := recover(); panicked != nil {
					got = fmt.Sprint(panicked)
				}

				if got != tc.want {
					t.Errorf("Apply with %s panicked with %q, want %q", tc.name, got, tc.want)
				}
			}()

			batchIn(zone, DefaultOptions()).Apply(tc.event)
		}()
	}
}

func TestClip(t *testing.T) {
	ascii := "/" + strings.Repeat("x", 2*maxValueLen)

	for _, tc := range []struct {
		name, s string
		want    int
	}{
		{"ASCII", ascii, maxValueLen},
		{"a value at the limit", strings.Repeat("x", maxValueLen), maxValueLen},
		// After "/", byte maxValueLen is the second of a 2-byte character and the fourth of a 4-byte one. In the bytes
		// that are not UTF-8, the last "/" before it is 4 bytes back, too far to start a character that holds it.
		{"2-byte characters", "/" + strings.Repeat("\u00f1", maxValueLen), maxValueLen - 1},
		{"4-byte characters", "/" + strings.Repeat("\U0001F600", maxValueLen), maxValueLen - 3},
		{"bytes that are not UTF-8", strings.Repeat("/\x80\x80\x80\x80", maxValueLen), maxValueLen},
		// After "/", "/x" and "/xy", an escape starts at byte maxValueLen, 2 bytes before it and 1 byte before it.
		{"an escape after the cut", "/" + strings.Repeat("%C3%A9", maxValueLen), maxValueLen},
		{"a cut in an escape", "/x" + strings.Repeat("%C3%A9", maxValueLen), maxValueLen - 2},
		{"a cut after a percent sign", "/xy" + strings.Repeat("%C3%A9", maxValueLen), maxValueLen - 1},
	} {
		if got := clip(tc.s); got != tc.s[:tc.want] {
			t.Errorf("clip of %s is %d bytes, want %d", tc.name, len(got), tc.want)
		}
	}

	host := strings.Repeat("h", 2*maxValueLen)
	ev := page(host, ascii, 200, 1, base)
	ev.Referer = ascii
	b := applied(ev)
	short := host[:maxValueLen]

	if got := counted(b, encKey(tagDay, short), Filter{}); len(got) != 1 {
		t.Errorf("days of the clipped host = %+v, want one", got)
	}

	for _, tag := range []string{tagURL, tagRef} {
		if got := counted(b, encKey(tag, short, base.Format("200601")), Filter{}); got[ascii[:maxValueLen]].Hits != 1 {
			t.Errorf("values of %q = %d, want the clipped one", tag, len(got))
		}
	}
}

// A period is a year, a month or a day, returned without its dashes. Anything else is refused, and so is a filter with
// an unknown value.
func TestChecked(t *testing.T) {
	for period, want := range map[string]string{"2000": "2000", "2000-01": "200001", "2000-01-01": "20000101"} {
		if got, err := checked(period, Filter{}); got != want || err != nil {
			t.Errorf("checked(%q) = %q, %v; want %q", period, got, err, want)
		}
	}

	for _, period := range []string{
		"", "00", "200001", "2000/01", "20-00", "abcd", "2000-1", "2000-13", "2000-01-32", " 2000",
	} {
		if _, err := checked(period, Filter{}); !errors.Is(err, errBadPeriod) {
			t.Errorf("checked(%q): err = %v, want errBadPeriod", period, err)
		}
	}

	if _, err := checked("2000", Filter{Kind: FileKind + 1}); !errors.Is(err, errBadFilter) {
		t.Errorf("checked with an unknown kind: err = %v, want errBadFilter", err)
	}
}

// A year has its twelve months, and a month or a day only its own.
func TestMonths(t *testing.T) {
	var year []string
	for m := range 12 {
		year = append(year, base.AddDate(0, m, 0).Format("200601"))
	}

	for date, want := range map[string][]string{"2000": year, "200001": {"200001"}, "20000101": {"200001"}} {
		if got := months(date); !reflect.DeepEqual(got, want) {
			t.Errorf("months(%q) = %v, want %v", date, got, want)
		}
	}
}

// A batch keeps its newest page and the pages with a client of each year, both in the store's zone. A hit that is no
// page adds to neither, and a page with no client only to the newest page.
func TestNewestPage(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	newYear := base.AddDate(1, 0, 0).Add(-5 * time.Hour) // a new year in Kolkata, still the old one in UTC
	february := newYear.AddDate(0, 1, 0)                 // February in Kolkata, January in UTC

	b := batchIn(loc, DefaultOptions())
	b.Apply(page("h", "/", 200, 1, february))
	b.Apply(from("192.0.2.1", page("h", "/", 200, 1, newYear)))
	b.Apply(from("192.0.2.2", page("h", "/", 200, 1, newYear)))
	b.Apply(from("192.0.2.1", page("h", "/logo.png", 200, 1, february.AddDate(1, 0, 0))))

	if !b.newestPage.Equal(february) || b.newestPage.Month() != time.February {
		t.Errorf("newest page %v, want %v in the store's zone", b.newestPage, february.In(loc))
	}

	if want := map[int]int{newYear.In(loc).Year(): 2}; !reflect.DeepEqual(b.clientPages, want) {
		t.Errorf("pages with a client by year %v, want %v", b.clientPages, want)
	}
}

// The end of a prefix is the least key above every key that starts with it, and the prefix stays as it was.
func TestPrefixEnd(t *testing.T) {
	for prefix, want := range map[string]string{"a": "b", "ab": "ac", "a\xff": "b", "a\xff\xff": "b"} {
		in := []byte(prefix)
		if got := string(prefixEnd(in)); got != want || string(in) != prefix {
			t.Errorf("prefixEnd(%q) = %q and the prefix %q; want %q and the prefix unchanged", prefix, got, in, want)
		}
	}
}

// The tallies are put in key order, each added to the stored one, and a failed put stops the rest.
func TestWriteTallies(t *testing.T) {
	tallies := map[string]tally{}
	for i := range 64 {
		tallies[fmt.Sprintf("k%02d", i)] = tally{}.add(0, Counts{Hits: 1})
	}

	bucket := &fakeBucket{stored: map[string][]byte{"k05": encodeTally(tally{}.add(0, Counts{Hits: 2}))}}
	if err := writeTallies(bucket, tallies); err != nil {
		t.Fatalf("writeTallies: %v", err)
	}

	if len(bucket.puts) != 64 || !slices.IsSorted(bucket.puts) {
		t.Errorf("puts = %q, want the 64 keys in order", bucket.puts)
	}

	if got, err := decodeTally(bucket.stored["k05"]); err != nil || got[0].Hits != 3 {
		t.Errorf("k05 = %+v, %v; want 3 hits", got, err)
	}

	failing := &fakeBucket{failKey: "k10", stored: map[string][]byte{}}
	if err := writeTallies(failing, tallies); !errors.Is(err, errFakePut) || len(failing.puts) != 10 {
		t.Errorf("writeTallies = %v after %d puts, want errFakePut after 10", err, len(failing.puts))
	}
}

// Sinking a month puts it under the least of its children until neither is on a lesser value, and leaves an empty heap
// as it is.
func TestSink(t *testing.T) {
	for _, tc := range []struct{ name, heap, want string }{
		{"no month", "", ""},
		{"one month", "a", "a"},
		{"only a left child, lesser", "ba", "ab"},
		{"the right child the least", "cba", "abc"},
		{"the left child the least", "cab", "acb"},
		{"equal children", "baa", "aba"},
		{"already the least", "abc", "abc"},
		{"two levels down", "zbcdefg", "bdczefg"},
		{"down to a level with one child", "zbcd", "bdcz"},
	} {
		var heap []*monthCursor
		for _, value := range tc.heap {
			heap = append(heap, &monthCursor{value: []byte(string(value))})
		}

		sink(heap, 0)

		got := ""
		for _, month := range heap {
			got += string(month.value)
		}

		if got != tc.want {
			t.Errorf("%s: %q sunk = %q, want %q", tc.name, tc.heap, got, tc.want)
		}
	}
}

// Each read of a snapshot with no View panics.
func TestSnapshotOutsideView(t *testing.T) {
	snapshot := &Snapshot{}

	for name, read := range map[string]func(){
		"Totals":    func() { _, _ = snapshot.Totals("h", "2000", Filter{}) },
		"Series":    func() { _, _ = snapshot.Series("h", Days, "2000", Filter{}) },
		"Breakdown": func() { _ = snapshot.Breakdown("h", "2000", Filter{}, discard, URLs) },
		"Hosts":     func() { _, _ = snapshot.Hosts() },
		"Unique":    func() { _, _ = snapshot.Unique("2000", Filter{}, "h") },
	} {
		func() {
			defer func() {
				if got, want := fmt.Sprint(recover()), "kvstore: snapshot read outside its View"; got != want {
					t.Errorf("%s panicked with %q, want %q", name, got, want)
				}
			}()

			read()
		}()
	}
}

// Each read refuses a period that is not a year, a month or a day.
func TestBadPeriod(t *testing.T) {
	snapshot := &Snapshot{}
	period := "2000-13"

	if _, err := snapshot.Totals("h", period, Filter{}); !errors.Is(err, errBadPeriod) {
		t.Errorf("Totals(%q): err = %v, want errBadPeriod", period, err)
	}

	if _, err := snapshot.Series("h", Days, period, Filter{}); !errors.Is(err, errBadPeriod) {
		t.Errorf("Series(%q): err = %v, want errBadPeriod", period, err)
	}

	if err := snapshot.Breakdown("h", period, Filter{}, discard, URLs); !errors.Is(err, errBadPeriod) {
		t.Errorf("Breakdown(%q): err = %v, want errBadPeriod", period, err)
	}
}

func TestBadFilter(t *testing.T) {
	snapshot := &Snapshot{}
	bad := Filter{Kind: FileKind + 1}

	if _, err := snapshot.Totals("h", "2000", bad); !errors.Is(err, errBadFilter) {
		t.Errorf("Totals: err = %v, want errBadFilter", err)
	}

	if _, err := snapshot.Series("h", Days, "2000", bad); !errors.Is(err, errBadFilter) {
		t.Errorf("Series: err = %v, want errBadFilter", err)
	}

	if err := snapshot.Breakdown("h", "2000", bad, discard, URLs); !errors.Is(err, errBadFilter) {
		t.Errorf("Breakdown: err = %v, want errBadFilter", err)
	}
}

// Series refuses an unknown step, the zero value included.
func TestBadStep(t *testing.T) {
	snapshot := &Snapshot{}

	for _, step := range []Step{0, math.MaxUint8} {
		if _, err := snapshot.Series("h", step, "2000", Filter{}); !errors.Is(err, errBadStep) {
			t.Errorf("Series with step %d: err = %v, want errBadStep", step, err)
		}
	}
}

// Breakdown refuses an unknown dimension, the zero value included, even after a known one or with a bad period, and a
// call with none.
func TestBadDimension(t *testing.T) {
	snapshot := &Snapshot{}

	for _, dimension := range []Dimension{0, math.MaxUint8} {
		for _, dimensions := range [][]Dimension{{dimension}, {URLs, dimension}} {
			err := snapshot.Breakdown("h", "2000", Filter{}, discard, dimensions...)
			if !errors.Is(err, errBadDimension) {
				t.Errorf("Breakdown of dimensions %d: err = %v, want errBadDimension", dimensions, err)
			}
		}
	}

	if err := snapshot.Breakdown("h", "2000-13", Filter{}, discard, 0); !errors.Is(err, errBadDimension) {
		t.Errorf("Breakdown of an unknown dimension and a bad period: err = %v, want errBadDimension", err)
	}

	if err := snapshot.Breakdown("h", "2000", Filter{}, discard); !errors.Is(err, errNoDimension) {
		t.Errorf("Breakdown of no dimension: err = %v, want errNoDimension", err)
	}
}

// Breakdown refuses a day.
func TestBreakdownDay(t *testing.T) {
	snapshot := &Snapshot{}

	if err := snapshot.Breakdown("h", "2000-01-01", Filter{}, discard, URLs); !errors.Is(err, errDayBreakdown) {
		t.Errorf("Breakdown of a day: err = %v, want errDayBreakdown", err)
	}
}
