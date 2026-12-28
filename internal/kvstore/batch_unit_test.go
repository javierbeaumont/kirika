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

package kvstore

import (
	"bytes"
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

// A bucket in memory that records its puts and deletes in order and fails the put of failKey.
type fakeBucket struct {
	deletes []string
	failKey string
	puts    []string
	stored  map[string][]byte
}

var errFakePut = errors.New("fake put")

// The class of a bot's correct request.
var correctBot = newClass(true, groupCorrect)

// Returns the value stored under key, or nil.
func (bucket *fakeBucket) Get(key []byte) []byte {
	return bucket.stored[string(key)]
}

// Stores value under key and records the put, unless key is failKey.
func (bucket *fakeBucket) Put(key, value []byte) error {
	if string(key) == bucket.failKey {
		return errFakePut
	}

	bucket.puts = append(bucket.puts, string(key))
	bucket.stored[string(key)] = value

	return nil
}

// Deletes key and records the delete.
func (bucket *fakeBucket) Delete(key []byte) error {
	bucket.deletes = append(bucket.deletes, string(key))
	delete(bucket.stored, string(key))

	return nil
}

// Returns an empty batch, with no store, that counts by the rules of o in loc.
func batchIn(loc *time.Location, o Options) *Batch {
	return (&DB{location: loc}).NewBatch(o)
}

// A time key is its tag and its host, each after its length, then its date. The tags are written as a store holds them.
func TestTimeKey(t *testing.T) {
	for want, got := range map[string][]byte{
		"\x02td\x09h.example20000101":   timeKey(tagDay, "h.example", "20000101"),
		"\x02th\x09h.example2000010100": timeKey(tagHour, "h.example", "2000010100"),
	} {
		if string(got) != want {
			t.Errorf("timeKey = %q, want %q", got, want)
		}
	}
}

// A dimension key is its tag, its host and its month, each after its length, then its value as it is. The tags are
// written as a store holds them.
func TestDimKey(t *testing.T) {
	tags := map[string]string{"c": tagCli, "e": tagEntry, "r": tagRef, "s": tagStat, "u": tagURL, "x": tagExit}
	for letter, tag := range tags {
		want := "\x01" + letter + "\x01h\x06200001/a\x01b"
		if got := dimKey(tag, "h", "200001", "/a\x01b"); string(got) != want {
			t.Errorf("dimKey = %q, want %q", got, want)
		}
	}
}

// A batch counts each hit in its local hour, which a daylight saving change repeats or skips. In Madrid, the clock goes
// back from 03:00 to 02:00 on the last Sunday of October, and forward from 02:00 to 03:00 on the last Sunday of March,
// both at 01:00 UTC.
func TestApplyDaylightSaving(t *testing.T) {
	madrid, err := time.LoadLocation("Europe/Madrid")
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	batch := batchIn(madrid, DefaultOptions())
	back, forward := base.AddDate(0, 9, 28), base.AddDate(0, 2, 25)

	for _, hour := range []time.Time{back, back.Add(time.Hour), forward, forward.Add(time.Hour)} {
		batch.Apply(page("h", "/", 200, 1, hour.Add(30*time.Minute)))
	}

	for _, tc := range []struct {
		day   time.Time
		hours map[string]int64
	}{
		{back, map[string]int64{"02": 2}},
		{forward, map[string]int64{"01": 1, "03": 1}},
	} {
		got := map[string]int64{}
		for hour, counts := range countedIn(batch, timeKey(tagHour, "h", tc.day.Format("20060102")), correctHuman) {
			got[hour] = counts.Hits
		}

		if !reflect.DeepEqual(got, tc.hours) {
			t.Errorf("hits per hour of %s = %v, want %v", tc.day.Format("January"), got, tc.hours)
		}
	}
}

// Returns the counters the batch holds in trafficClass under each key that starts with prefix, by the rest of the key.
func countedIn(batch *Batch, prefix []byte, trafficClass class) map[string]Counts {
	counted := map[string]Counts{}

	for key, counters := range batch.counted {
		rest, found := strings.CutPrefix(key, string(prefix))
		if !found {
			continue
		}

		for _, entry := range counters {
			if entry.class == trafficClass {
				counted[rest] = entry.Counts
			}
		}
	}

	return counted
}

// Returns a batch in UTC with the default options and evs applied.
func applied(evs ...logparse.Event) *Batch {
	b := batchIn(time.UTC, DefaultOptions())
	for _, ev := range evs {
		b.Apply(ev)
	}

	return b
}

// A request counts in its host's hour and day, and in its month's path, status, referrer and client kind. An empty host
// counts under (none).
func TestApply(t *testing.T) {
	referred := page("a.example", "/", 200, 10, at(1, 10))
	referred.Referer = "https://r.example/"
	mobile := page("a.example", "/", 200, 10, at(1, 10))
	mobile.UserAgent = mobileUA
	january, february := at(1, 0), at(1, 0).AddDate(0, 1, 0)
	batch := applied(
		referred,
		mobile,
		page("a.example", "/logo.png", 304, 0, at(1, 11)),
		page("a.example", "/blog", 200, 20, at(2, 0)),
		page("", "/", 200, 5, at(2, 0)),
		page("a.example", "/", 200, 7, february),
	)

	hour := func(host string, when time.Time) string {
		return string(timeKey(tagHour, host, when.Format("2006010215")))
	}
	day := func(host string, when time.Time) string {
		return string(timeKey(tagDay, host, when.Format("20060102")))
	}
	dimension := func(tag, host string, when time.Time, value string) string {
		return string(dimKey(tag, host, when.Format("200601"), value))
	}

	firstDay := Counts{HitBandwidth: 20, Hits: 3, PageBandwidth: 20, Pages: 2}
	desktop := Counts{HitBandwidth: 30, Hits: 3, PageBandwidth: 30, Pages: 2}
	want := map[string]Counts{
		hour("a.example", at(1, 10)):                                  pageCounts(2, 20),
		hour("a.example", at(1, 11)):                                  {Hits: 1},
		hour("a.example", at(2, 0)):                                   pageCounts(1, 20),
		hour("a.example", february):                                   pageCounts(1, 7),
		hour("(none)", at(2, 0)):                                      pageCounts(1, 5),
		day("a.example", january):                                     firstDay,
		day("a.example", at(2, 0)):                                    pageCounts(1, 20),
		day("a.example", february):                                    pageCounts(1, 7),
		day("(none)", at(2, 0)):                                       pageCounts(1, 5),
		dimension(tagURL, "a.example", january, "/"):                  pageCounts(2, 20),
		dimension(tagURL, "a.example", january, "/logo.png"):          {Hits: 1},
		dimension(tagURL, "a.example", january, "/blog"):              pageCounts(1, 20),
		dimension(tagURL, "a.example", february, "/"):                 pageCounts(1, 7),
		dimension(tagURL, "(none)", january, "/"):                     pageCounts(1, 5),
		dimension(tagStat, "a.example", january, "200"):               pageCounts(3, 40),
		dimension(tagStat, "a.example", january, "304"):               {Hits: 1},
		dimension(tagStat, "a.example", february, "200"):              pageCounts(1, 7),
		dimension(tagStat, "(none)", january, "200"):                  pageCounts(1, 5),
		dimension(tagRef, "a.example", january, "https://r.example/"): pageCounts(1, 10),
		dimension(tagCli, "a.example", january, "desktop"):            desktop,
		dimension(tagCli, "a.example", january, "mobile"):             pageCounts(1, 10),
		dimension(tagCli, "a.example", february, "desktop"):           pageCounts(1, 7),
		dimension(tagCli, "(none)", january, "desktop"):               pageCounts(1, 5),
	}

	got := countedIn(batch, nil, correctHuman)
	for key, counts := range want {
		if got[key] != counts {
			t.Errorf("%q = %+v, want %+v", key, got[key], counts)
		}
	}

	for key, counts := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("%q = %+v, want none", key, counts)
		}
	}
}

// Checks the class each request is counted in, its client kind and its status.
func TestApplyClasses(t *testing.T) {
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
		want := newClass(tc.bot, tc.group)

		got := batch.counted[string(timeKey(tagDay, "h", base.Format("20060102")))]
		if len(got) != 1 || got[0].class != want {
			t.Errorf("%s: counted in %+v, want class %d only", tc.name, got, want)
		}

		clientKind := uaclass.Desktop

		switch {
		case tc.bot:
			clientKind = uaclass.Bot
		case !tc.event.HasUserAgent:
			clientKind = uaclass.Unknown
		}

		month := base.Format("200601")
		clients := countedIn(batch, encKey(tagCli, "h", month), want)

		if len(clients) != 1 || clients[clientKind].HitBandwidth != 1 {
			t.Errorf("%s: clients = %+v, want %s only", tc.name, clients, clientKind)
		}

		statuses := countedIn(batch, encKey(tagStat, "h", month), want)
		if status := strconv.Itoa(tc.event.Status); tc.event.Status == 0 && len(statuses) != 0 ||
			tc.event.Status != 0 && (len(statuses) != 1 || statuses[status].HitBandwidth != 1) {
			t.Errorf("%s: statuses = %+v, want %q only, or none without a status", tc.name, statuses, status)
		}

		for other := range class(numClasses) {
			if other == want {
				continue
			}

			if got := countedIn(batch, encKey(tagCli, "h", month), other); len(got) != 0 {
				t.Errorf("%s: clients of class %d = %+v, want none", tc.name, other, got)
			}

			if got := countedIn(batch, encKey(tagStat, "h", month), other); len(got) != 0 {
				t.Errorf("%s: statuses of class %d = %+v, want none", tc.name, other, got)
			}
		}
	}
}

// A 206 counts a hit only when it starts at byte 0, and its bytes always.
func TestApplyPartialContent(t *testing.T) {
	first := page("h", "/v.mp4", 206, 100, base)
	first.FirstPart = true
	batch := applied(
		first,
		page("h", "/v.mp4", 206, 50, base),
		page("h", "/doc", 206, 30, base),
		page("h", "/x.mp4", 200, 5, base),
	)

	want := map[string]Counts{base.Format("20060102"): {HitBandwidth: 185, Hits: 2, PageBandwidth: 30}}
	if got := countedIn(batch, encKey(tagDay, "h"), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("days = %+v, want %+v", got, want)
	}
}

// A 206 past byte 0 with no body leaves no key in the batch.
func TestApplyPartialContentEmpty(t *testing.T) {
	if batch := applied(page("h", "/v.mp4", 206, 0, base)); len(batch.counted) != 0 {
		t.Errorf("keys = %v, want none", batch.counted)
	}
}

// Hours, days and months are those of the batch's zone: the first instant of 2000 in each zone counts in its first hour
// of 2000. The zones lie behind and ahead of UTC, by whole hours or not, and one more than 12 hours ahead.
func TestApplyZone(t *testing.T) {
	for _, tc := range []struct {
		zone   string
		offset time.Duration // from UTC
	}{
		{"UTC-5", -5 * time.Hour},
		{"UTC", 0},
		{"UTC+1", time.Hour},
		{"UTC+5:30", 5*time.Hour + 30*time.Minute},
		{"UTC+5:45", 5*time.Hour + 45*time.Minute},
		{"UTC+13", 13 * time.Hour},
	} {
		batch := batchIn(time.FixedZone(tc.zone, int(tc.offset/time.Second)), DefaultOptions())
		batch.Apply(page("h", "/", 200, 1, base.Add(-tc.offset)))

		for _, keys := range []struct {
			what   string
			prefix []byte
			want   string
		}{
			{"hours", encKey(tagHour, "h"), "2000010100"},
			{"days", encKey(tagDay, "h"), "20000101"},
			{"paths", encKey(tagURL, "h", "200001"), "/"},
		} {
			want := map[string]Counts{keys.want: pageCounts(1, 1)}
			if got := countedIn(batch, keys.prefix, correctHuman); !reflect.DeepEqual(got, want) {
				t.Errorf("%s in %s = %+v, want %+v", keys.what, tc.zone, got, want)
			}
		}
	}
}

// Options by their valid codes and visit timeout, each with the error Check gives it, "" for none.
var checkedOptions = []struct {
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
}

// Check refuses options with no valid code, a valid code outside 100-999 or a visit timeout under a second or over 31
// days, and takes the others.
func TestCheck(t *testing.T) {
	for _, tc := range checkedOptions {
		got := ""
		if err := (Options{ValidCodes: tc.codes, VisitTimeout: tc.timeout}).Check(); err != nil {
			got = err.Error()
		}

		if got != tc.want {
			t.Errorf("Check with codes %v and timeout %v = %q, want %q", tc.codes, tc.timeout, got, tc.want)
		}
	}
}

// NewBatch panics with the error of the options Check refuses, and takes the others.
func TestNewBatchPanics(t *testing.T) {
	for _, tc := range checkedOptions {
		got := panicOf(func() { batchIn(time.UTC, Options{ValidCodes: tc.codes, VisitTimeout: tc.timeout}) })
		if got != tc.want {
			t.Errorf("NewBatch with codes %v and timeout %v panicked with %q, want %q", tc.codes, tc.timeout, got,
				tc.want)
		}
	}
}

// The valid codes are an option: with only 200, a 304 counts in the class of the other statuses.
func TestApplyValidCodes(t *testing.T) {
	batch := batchIn(time.UTC, Options{ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout})
	batch.Apply(page("h", "/", 200, 1, base))
	batch.Apply(page("h", "/", 304, 2, base))

	day := base.Format("20060102")

	for _, tc := range []struct {
		name  string
		group int
		want  map[string]Counts
	}{
		{"correct", groupCorrect, map[string]Counts{day: pageCounts(1, 1)}},
		{"other", groupOther, map[string]Counts{day: pageCounts(1, 2)}},
		{"error", groupError, map[string]Counts{}},
	} {
		got := countedIn(batch, encKey(tagDay, "h"), newClass(false, tc.group))
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("days of the %s statuses = %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

// An index page counts under its directory, with the default index pages or others, in any script, and a file never
// does.
func TestApplyIndexPages(t *testing.T) {
	month := base.Format("200601")
	batch := applied(
		page("h", "/", 200, 1, base),
		page("h", "/index.html", 200, 1, base),
		page("h", "/blog/index.php", 200, 1, base),
		page("h", "/myindex.html", 200, 1, base),
	)

	want := map[string]Counts{"/": pageCounts(2, 2), "/blog/": pageCounts(1, 1), "/myindex.html": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagURL, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with the default index pages = %+v, want %+v", got, want)
	}

	batch = batchIn(time.UTC, Options{
		IndexPages: []string{"default.htm", "index.png"}, ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout,
	})
	for _, path := range []string{"/default.htm", "/index.html", "/index.png"} {
		batch.Apply(page("o", path, 200, 1, base))
	}

	want = map[string]Counts{
		"/":           pageCounts(1, 1),
		"/index.html": pageCounts(1, 1),
		"/index.png":  {HitBandwidth: 1, Hits: 1},
	}
	if got := countedIn(batch, encKey(tagURL, "o", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with default.htm and index.png = %+v, want %+v", got, want)
	}

	batch = batchIn(time.UTC, Options{
		IndexPages: []string{"\u00edndice.html"}, ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout,
	})
	for _, path := range []string{"/docs/\u00edndice.html", "/docs/%c3%adndice.html"} {
		batch.Apply(page("p", path, 200, 1, base))
	}

	want = map[string]Counts{"/docs/": pageCounts(2, 2)}
	if got := countedIn(batch, encKey(tagURL, "p", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with an index page in another script = %+v, want /docs/ twice", got)
	}
}

// A path and a referrer count once whichever way the log escapes them. A file escaped is still a file.
func TestApplyOneSpelling(t *testing.T) {
	var events []logparse.Event

	for _, spelling := range []string{"a%C3%B1o", "a%c3%b1o", "a\u00f1o"} {
		event := page("h", "/"+spelling, 200, 1, base)
		event.Referer = "https://r.example/" + spelling
		events = append(events, event)
	}

	batch := applied(events...)
	month := base.Format("200601")

	want := map[string]Counts{"/a%C3%B1o": pageCounts(3, 3)}
	if got := countedIn(batch, encKey(tagURL, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths = %+v, want /a%%C3%%B1o thrice", got)
	}

	want = map[string]Counts{"https://r.example/a%C3%B1o": pageCounts(3, 3)}
	if got := countedIn(batch, encKey(tagRef, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers = %+v, want https://r.example/a%%C3%%B1o thrice", got)
	}

	batch = applied(page("h", "/logo%2epng", 200, 1, base))

	want = map[string]Counts{"/logo.png": {HitBandwidth: 1, Hits: 1}}
	if got := countedIn(batch, encKey(tagURL, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths = %+v, want the file /logo.png", got)
	}
}

// A batch counts a NotPages type as a file and a Pages type as a page.
func TestApplyPageLists(t *testing.T) {
	options := DefaultOptions()
	options.NotPages, options.Pages = []string{"action"}, []string{"json"}
	batch := batchIn(time.UTC, options)
	batch.Apply(page("h", "/save.action", 200, 1, base))
	batch.Apply(page("h", "/data.json", 200, 1, base))

	want := map[string]Counts{"/data.json": pageCounts(1, 1), "/save.action": {HitBandwidth: 1, Hits: 1}}

	got := countedIn(batch, encKey(tagURL, "h", base.Format("200601")), correctHuman)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("paths = %+v, want %+v", got, want)
	}
}

// A referrer counts without its query, and not at all when nothing else is left.
func TestApplyReferrerQuery(t *testing.T) {
	var events []logparse.Event

	for _, referrer := range []string{"https://r.example/p?q=1", "https://r.example/p", "?q=1"} {
		event := page("h", "/", 200, 1, base)
		event.Referer = referrer
		events = append(events, event)
	}

	batch := applied(events...)

	want := map[string]Counts{"https://r.example/p": pageCounts(2, 2)}

	got := countedIn(batch, encKey(tagRef, "h", base.Format("200601")), correctHuman)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("referrers = %+v, want %+v", got, want)
	}
}

// A path and a referrer lose a fragment. A path loses it before it is checked for a page or an index page, and a
// referrer left empty counts nothing.
func TestApplyFragment(t *testing.T) {
	month := base.Format("200601")
	css := page("h", "/app.css#v1", 200, 1, base)
	css.Referer = "#top"
	section := page("h", "/page#section-2", 200, 1, base)
	section.Referer = "https://r.example/p#top-1"
	batch := applied(css, section, page("h", "/index.html#top", 200, 1, base))

	want := map[string]Counts{"/": pageCounts(1, 1), "/app.css": {HitBandwidth: 1, Hits: 1}, "/page": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagURL, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths = %+v, want %+v", got, want)
	}

	want = map[string]Counts{"https://r.example/p": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagRef, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers = %+v, want %+v", got, want)
	}
}

// A query starts only at "?" by default, and also at an added separator, as the log wrote it. A path loses its query
// before it is checked for a page, an index page or robots.txt.
func TestApplyQuerySeparators(t *testing.T) {
	month := base.Format("200601")
	event := page("h", "/app;s=1", 200, 1, base)
	event.Referer = "https://r.example/p;s=1"
	batch := applied(event)

	want := map[string]Counts{"/app;s=1": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagURL, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths by default = %+v, want %+v", got, want)
	}

	want = map[string]Counts{"https://r.example/p;s=1": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagRef, "h", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers by default = %+v, want %+v", got, want)
	}

	batch = batchIn(time.UTC, Options{
		IndexPages:      []string{"index.html"},
		QuerySeparators: ";",
		ValidCodes:      []int{200},
		VisitTimeout:    DefaultVisitTimeout,
	})

	for _, path := range []string{"/app;s=1", "/index.html;s=1", "/logo.png;v=2", "/robots.txt;s=1"} {
		event := page("o", path, 200, 1, base)
		event.Referer = "https://r.example/p;s=1"
		batch.Apply(event)
	}

	file := Counts{HitBandwidth: 1, Hits: 1}

	for _, tc := range []struct {
		what         string
		prefix       []byte
		trafficClass class
		want         map[string]Counts
	}{
		{
			"paths of humans", encKey(tagURL, "o", month), correctHuman,
			map[string]Counts{"/": pageCounts(1, 1), "/app": pageCounts(1, 1), "/logo.png": file},
		},
		{"paths of bots", encKey(tagURL, "o", month), correctBot, map[string]Counts{"/robots.txt": file}},
		{"client kinds of humans", encKey(tagCli, "o", month), correctHuman, map[string]Counts{
			"desktop": {HitBandwidth: 3, Hits: 3, PageBandwidth: 2, Pages: 2},
		}},
		{"client kinds of bots", encKey(tagCli, "o", month), correctBot, map[string]Counts{"bot": file}},
		{"referrers of humans", encKey(tagRef, "o", month), correctHuman, map[string]Counts{
			"https://r.example/p": {HitBandwidth: 3, Hits: 3, PageBandwidth: 2, Pages: 2},
		}},
		{"referrers of bots", encKey(tagRef, "o", month), correctBot, map[string]Counts{"https://r.example/p": file}},
	} {
		if got := countedIn(batch, tc.prefix, tc.trafficClass); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s with ; = %+v, want %+v", tc.what, got, tc.want)
		}
	}

	batch = batchIn(time.UTC, Options{QuerySeparators: "|", ValidCodes: []int{200}, VisitTimeout: DefaultVisitTimeout})
	event = page("p", "/a|b", 200, 1, base)
	event.Referer = "https://r.example/p|s=1"
	batch.Apply(event)

	want = map[string]Counts{"/a": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagURL, "p", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("paths with | = %+v, want /a: a query is cut before its spelling changes", got)
	}

	want = map[string]Counts{"https://r.example/p": pageCounts(1, 1)}
	if got := countedIn(batch, encKey(tagRef, "p", month), correctHuman); !reflect.DeepEqual(got, want) {
		t.Errorf("referrers with | = %+v, want https://r.example/p", got)
	}

	for _, tag := range []string{tagRef, tagURL} {
		if got := countedIn(batch, encKey(tag, "p", month), correctBot); len(got) != 0 {
			t.Errorf("values of %q of bots with | = %+v, want none", tag, got)
		}
	}
}

// Bandwidth is capped at math.MaxInt64 within a batch.
func TestApplyBandwidthCapped(t *testing.T) {
	event := page("h", "/", 200, math.MaxInt64, base)

	got := countedIn(applied(event, event), encKey(tagDay, "h"), correctHuman)[base.Format("20060102")]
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
		if got := panicOf(func() { batchIn(zone, DefaultOptions()).Apply(tc.event) }); got != tc.want {
			t.Errorf("Apply with %s panicked with %q, want %q", tc.name, got, tc.want)
		}
	}
}

// A value over maxValueLen bytes is cut to it, or just before so as to split neither a character nor an escape.
func TestClip(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		want        int
	}{
		{"ASCII", "/" + strings.Repeat("x", 2*maxValueLen), maxValueLen},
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
		// The cut falls between "%2" and a percent sign, which starts no escape that holds the cut.
		{"a cut before a percent sign", strings.Repeat("x", maxValueLen-2) + "%2%41", maxValueLen - 2},
	} {
		if got := clip(tc.value); got != tc.value[:tc.want] {
			t.Errorf("clip of %s is %d bytes, want %d", tc.name, len(got), tc.want)
		}
	}
}

// Lowercase changes A to Z alone: a to z, the characters beside both ranges, U+0130 and a byte that is not UTF-8 stay.
func TestLowercase(t *testing.T) {
	const name, want = "@AZ[`az{\u0130\xff", "@az[`az{\u0130\xff"

	if got := Lowercase(name); got != want {
		t.Errorf("Lowercase(%q) = %q, want %q", name, got, want)
	}
}

// A host is keyed in lowercase, and no host as "(none)".
func TestHostKey(t *testing.T) {
	for _, tc := range []struct{ host, want string }{
		{"", "(none)"},
		{"Example.COM", "example.com"},
		{"S\u0130TE.example", "s\u0130te.example"},
	} {
		if got := hostKey(tc.host); got != tc.want {
			t.Errorf("hostKey(%q) = %q, want %q", tc.host, got, tc.want)
		}
	}
}

// Apply clips a host, a path and a referrer.
func TestApplyClips(t *testing.T) {
	host := strings.Repeat("h", 2*maxValueLen)
	long := "/" + strings.Repeat("x", 2*maxValueLen)
	event := page(host, long, 200, 1, base)
	event.Referer = long
	batch := applied(event)
	short := host[:maxValueLen]

	if got := countedIn(batch, encKey(tagDay, short), correctHuman); len(got) != 1 {
		t.Errorf("days of the clipped host = %+v, want one", got)
	}

	for _, tag := range []string{tagURL, tagRef} {
		got := countedIn(batch, encKey(tag, short, base.Format("200601")), correctHuman)
		if got[long[:maxValueLen]].Hits != 1 {
			hitsByLength := map[int]int64{}
			for value, counts := range got {
				hitsByLength[len(value)] = counts.Hits
			}

			t.Errorf("hits of %q by value length = %v, want 1 at %d bytes", tag, hitsByLength, maxValueLen)
		}
	}
}

// Only a correct page with a client goes to the visits, with the client in its canonical form and the path as the URLs
// count it: without its query, and an index page under its directory.
func TestApplyEvents(t *testing.T) {
	batch := applied(
		page("h", "/", 200, 1, base),
		from("192.0.2.1", page("h", "/missing", 404, 1, base)),
		from("192.0.2.2", page("h", "/logo.png", 200, 1, base)),
		from("::ffff:192.0.2.3", page("h", "/index.html?from=x", 200, 1, base)),
	)

	want := []sessEvent{{at: base, class: correctHuman, client: "192.0.2.3", host: "h", path: "/"}}
	if !reflect.DeepEqual(batch.events, want) {
		t.Errorf("events = %+v, want %+v", batch.events, want)
	}
}

// A batch keeps its newest page and the pages with a client of each year, both in the store's zone. A hit that is no
// page adds to neither, and a page with no client only to the newest page.
func TestApplyNewestPage(t *testing.T) {
	zone := time.FixedZone("UTC+5:30", 5*60*60+30*60)
	newYear := base.AddDate(1, 0, 0).Add(-5 * time.Hour) // a new year in zone, still the old one in UTC
	february := newYear.AddDate(0, 1, 0)                 // February in zone, January in UTC

	batch := batchIn(zone, DefaultOptions())
	batch.Apply(page("h", "/", 200, 1, february))
	batch.Apply(from("192.0.2.1", page("h", "/", 200, 1, newYear)))
	batch.Apply(from("192.0.2.2", page("h", "/", 200, 1, newYear)))
	batch.Apply(from("192.0.2.1", page("h", "/logo.png", 200, 1, february.AddDate(1, 0, 0))))

	if !batch.newestPage.Equal(february) || batch.newestPage.Month() != time.February {
		t.Errorf("newest page %v, want %v in the store's zone", batch.newestPage, february.In(zone))
	}

	if want := map[int]int{newYear.In(zone).Year(): 2}; !reflect.DeepEqual(batch.clientPages, want) {
		t.Errorf("pages with a client by year %v, want %v", batch.clientPages, want)
	}
}

// The days are those of the day keys, by host; an hour key, a dimension key and a day key of no real day add none.
func TestDays(t *testing.T) {
	counted := tally{{correctHuman, Counts{Hits: 1}}}
	tallies := map[string]tally{
		string(timeKey(tagDay, "h", base.Format("20060102"))):                  counted,
		string(timeKey(tagDay, "q", base.AddDate(0, 0, 1).Format("20060102"))): counted,
		string(timeKey(tagHour, "r", base.Format("2006010215"))):               counted,
		string(dimKey(tagExit, "s", base.Format("200601"), "/")):               counted,
		string(timeKey(tagDay, "t", base.Format("200601")+"32")):               counted,
	}

	want := Changes{"h": {base.Format("2006-01-02"): true}, "q": {base.AddDate(0, 0, 1).Format("2006-01-02"): true}}
	if got := days(tallies); !reflect.DeepEqual(got, want) {
		t.Errorf("days %v, want %v", got, want)
	}
}

// A batch with neither counters nor log states returns 0 pages of a closed year, no change and no error, and opens no
// transaction: this store has no file to open one on.
func TestFlushEmpty(t *testing.T) {
	var (
		closedYearPages int
		changed         Changes
		err             error
	)

	flushEmpty := func() { closedYearPages, changed, err = (&DB{}).Flush(batchIn(time.UTC, DefaultOptions())) }
	if text := panicOf(flushEmpty); text != "" {
		t.Fatalf("Flush of an empty batch opened a transaction: %s", text)
	}

	if closedYearPages != 0 || changed != nil || err != nil {
		t.Errorf("Flush of an empty batch = %d, %v, %v; want 0, nil, nil", closedYearPages, changed, err)
	}
}

// The tallies are put in key order, each added to the stored one, and a failed put stops the rest.
func TestWriteTallies(t *testing.T) {
	tallies := map[string]tally{}
	for i := range 64 {
		tallies[fmt.Sprintf("k%02d", i)] = tally{{0, Counts{Hits: 1}}}
	}

	bucket := &fakeBucket{stored: map[string][]byte{"k05": {countVersion, 0, 0, 2, 0, 0, 0}}}
	if err := writeTallies(bucket, tallies); err != nil {
		t.Fatalf("writeTallies: %v", err)
	}

	if len(bucket.puts) != 64 || !slices.IsSorted(bucket.puts) {
		t.Errorf("puts = %q, want the 64 keys in order", bucket.puts)
	}

	if got, want := bucket.stored["k05"], []byte{countVersion, 0, 0, 3, 0, 0, 0}; !bytes.Equal(got, want) {
		t.Errorf("k05 = %x, want %x, of 3 hits", got, want)
	}

	failing := &fakeBucket{failKey: "k10", stored: map[string][]byte{}}
	if err := writeTallies(failing, tallies); !errors.Is(err, errFakePut) || len(failing.puts) != 10 {
		t.Errorf("writeTallies = %v after %d puts, want errFakePut after 10", err, len(failing.puts))
	}
}

// A stored tally gains the classes it lacks, in class order, and keeps its own.
func TestWriteTalliesClasses(t *testing.T) {
	stored := encodeTally(tally{{2, Counts{Hits: 1}}, {3, Counts{Hits: 5}}})
	bucket := &fakeBucket{stored: map[string][]byte{"key": stored}}

	added := tally{{0, Counts{Hits: 2}}, {2, Counts{Hits: 3}}, {5, Counts{Hits: 4}}}
	if err := writeTallies(bucket, map[string]tally{"key": added}); err != nil {
		t.Fatalf("writeTallies: %v", err)
	}

	want := encodeTally(tally{
		{0, Counts{Hits: 2}}, {2, Counts{Hits: 4}}, {3, Counts{Hits: 5}}, {5, Counts{Hits: 4}},
	})
	if got := bucket.stored["key"]; !bytes.Equal(got, want) {
		t.Errorf("the tally stored is %x, want %x", got, want)
	}
}
