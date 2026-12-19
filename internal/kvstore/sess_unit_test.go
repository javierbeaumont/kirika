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
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"
)

// A session ID is 16 bytes, the same for the same salt, host, client and class, and another when any of them changes. A
// reused HMAC gives the same ID.
func TestSessionID(t *testing.T) {
	salt := bytes.Repeat([]byte{1}, saltLen)

	id := idUnder(salt, "h", "c", correctHuman)
	if len(id) != 16 {
		t.Fatalf("sessionID = %x, want 16 bytes", id)
	}

	if again := idUnder(salt, "h", "c", correctHuman); !bytes.Equal(again, id) {
		t.Errorf("sessionID = %x, then %x; want the same each time", id, again)
	}

	mac := hmac.New(sha256.New, salt)
	sessionID(mac, "g", "d", correctHuman)

	if reused := sessionID(mac, "h", "c", correctHuman); !bytes.Equal(reused, id) {
		t.Errorf("sessionID with a reused HMAC = %x, want %x", reused, id)
	}

	for name, other := range map[string][]byte{
		"salt":                     idUnder(bytes.Repeat([]byte{2}, saltLen), "h", "c", correctHuman),
		"host":                     idUnder(salt, "g", "c", correctHuman),
		"client":                   idUnder(salt, "h", "d", correctHuman),
		"class":                    idUnder(salt, "h", "c", newClass(true, groupCorrect)),
		"split of host and client": idUnder(salt, "hc", "", correctHuman),
	} {
		if bytes.Equal(other, id) {
			t.Errorf("another %s gives the same ID", name)
		}
	}
}

// Sessions and their encodings, which open with the format version, 1. The second holds the first and the last times a
// visit may have.
var encodedSessions = []struct {
	session session
	encoded []byte
}{
	{
		session{class: correctHuman, host: "h", visits: []visit{{exit: "/b", last: 1}}},
		[]byte{1, 0, 1, 'h', 2, 2, '/', 'b'},
	},
	{
		session{class: correctBot, visits: []visit{{last: firstVisitTime}, {exit: "/b", last: lastVisitTime}}},
		[]byte{1, 1, 0, 0xff, 0xdb, 0x8f, 0xf9, 0xce, 0x03, 0, 0xfe, 0x85, 0xa2, 0xff, 0xdf, 0x0e, 2, '/', 'b'},
	},
}

// A session is written as its format version, its class and its host, then each visit's last time and its exit.
func TestEncodeSession(t *testing.T) {
	for _, tc := range encodedSessions {
		if got := encodeSession(tc.session); !bytes.Equal(got, tc.encoded) {
			t.Errorf("encodeSession(%+v) = %x, want %x", tc.session, got, tc.encoded)
		}
	}
}

// A written session is read with its class, its host and its visits.
func TestDecodeSession(t *testing.T) {
	for _, tc := range encodedSessions {
		if got, ok := decodeSession(tc.encoded); !ok || !reflect.DeepEqual(got, tc.session) {
			t.Errorf("decodeSession(%x) = %+v, %v; want %+v", tc.encoded, got, ok, tc.session)
		}
	}
}

// A value of another format, of a class other than correct pages', malformed, with no visit or with a time outside the
// years 1 to 9999 reads as no session.
func TestDecodeSessionRefuses(t *testing.T) {
	good := []byte{sessionVersion, 0, 1, 'h', 2, 2, '/', 'b'} // a human's visit to host h, last at /b
	upTo := func(end int, more ...byte) []byte { return append(slices.Clone(good[:end]), more...) }
	withClass := func(visitClass class) []byte { return append([]byte{sessionVersion, byte(visitClass)}, good[2:]...) }
	withLast := func(last ...byte) []byte { return append(upTo(4, last...), good[5:]...) }

	for name, encoded := range map[string][]byte{
		"empty":                {},
		"no class":             {sessionVersion},
		"version 0":            append([]byte{0}, good[1:]...),
		"error class":          withClass(newClass(false, groupError)),
		"unknown class":        withClass(numClasses),
		"no host":              upTo(2),
		"host too long":        upTo(2, 5, 'h'),
		"host a byte too long": upTo(2, 2, 'h'),
		"no visit":             upTo(4),
		"cut varint":           upTo(4, 0x80),
		"varint overflow":      upTo(4, bytes.Repeat([]byte{0xff}, 11)...),
		"no exit":              upTo(5),
		"exit too long":        upTo(5, 9, '/', 'b'),
		"exit a byte too long": upTo(5, 2, '/'),
		"trailing byte":        upTo(len(good), 0),
		"before year 1":        withLast(0x81, 0xdc, 0x8f, 0xf9, 0xce, 0x03), // a second before firstVisitTime
		"after year 9999":      withLast(0x80, 0x86, 0xa2, 0xff, 0xdf, 0x0e), // a second after lastVisitTime
	} {
		if _, ok := decodeSession(encoded); ok {
			t.Errorf("%s %x: decoded", name, encoded)
		}
	}
}

// The seconds between two Unix times are the same in either order.
func TestDistance(t *testing.T) {
	if distance(5, 2) != 3 || distance(2, 5) != 3 || distance(4, 4) != 0 {
		t.Errorf("distance of 5 and 2, 2 and 5, 4 and 4 = %d, %d, %d; want 3, 3, 0", distance(5, 2), distance(2, 5),
			distance(4, 4))
	}
}

// A page joins the open visit whose latest page is nearest, if no more than the batch's timeout before or after it in
// whole seconds; else it opens a visit, counted with its entry page, and the other visits stay open. The page becomes
// its visit's latest unless it is older: one of the same second does too. Of two visits equally near, it joins the one
// whose latest page is before it.
func TestAddPage(t *testing.T) {
	start := base.Unix()
	hour := int64(time.Hour / time.Second)

	for _, tc := range []struct {
		name    string
		timeout time.Duration
		visits  []visit
		page    time.Time
		want    []visit
		opened  bool
	}{
		{"first page", time.Hour, nil, base, []visit{{"/p", start}}, true},
		{"the same second", time.Hour, []visit{{"/a", start}}, base, []visit{{"/p", start}}, false},
		{
			"a timeout after", time.Hour,
			[]visit{{"/a", start}},
			base.Add(time.Hour),
			[]visit{{"/p", start + hour}},
			false,
		},
		{"a timeout before", time.Hour, []visit{{"/a", start + hour}}, base, []visit{{"/a", start + hour}}, false},
		{
			"a fraction past the timeout",
			time.Hour,
			[]visit{{"/a", start}},
			base.Add(time.Hour + 999*time.Millisecond),
			[]visit{{"/p", start + hour}},
			false,
		},
		{
			"a second past the timeout",
			time.Hour,
			[]visit{{"/a", start}},
			base.Add(time.Hour + time.Second),
			[]visit{{"/a", start}, {"/p", start + hour + 1}},
			true,
		},
		{
			"a shorter timeout after",
			30 * time.Minute,
			[]visit{{"/a", start}},
			base.Add(30 * time.Minute),
			[]visit{{"/p", start + hour/2}},
			false,
		},
		{
			"a second past a shorter timeout",
			30 * time.Minute,
			[]visit{{"/a", start}},
			base.Add(30*time.Minute + time.Second),
			[]visit{{"/a", start}, {"/p", start + hour/2 + 1}},
			true,
		},
		{
			"nearest of two, the later",
			time.Hour,
			[]visit{{"/a", start}, {"/b", start + hour*5/3}},
			base.Add(55 * time.Minute),
			[]visit{{"/a", start}, {"/b", start + hour*5/3}},
			false,
		},
		{
			"nearest of two, the earlier",
			time.Hour,
			[]visit{{"/a", start}, {"/b", start + hour*5/3}},
			base.Add(45 * time.Minute),
			[]visit{{"/p", start + hour*3/4}, {"/b", start + hour*5/3}},
			false,
		},
		{
			"two equally near, the earlier first",
			time.Hour,
			[]visit{{"/a", start}, {"/b", start + 2*hour}},
			base.Add(time.Hour),
			[]visit{{"/p", start + hour}, {"/b", start + 2*hour}},
			false,
		},
		{
			"two equally near, the later first",
			time.Hour,
			[]visit{{"/b", start + 2*hour}, {"/a", start}},
			base.Add(time.Hour),
			[]visit{{"/b", start + 2*hour}, {"/p", start + hour}},
			false,
		},
	} {
		batch := batchIn(time.UTC, Options{ValidCodes: []int{200}, VisitTimeout: tc.timeout})
		tallies := map[string]tally{}
		clientSession := session{class: correctHuman, host: "h", visits: slices.Clone(tc.visits)}
		event := sessEvent{at: tc.page, class: correctHuman, client: "c", host: "h", path: "/p"}
		addPage(&clientSession, event, batch, tallies)

		if !reflect.DeepEqual(clientSession.visits, tc.want) {
			t.Errorf("%s: visits = %+v, want %+v", tc.name, clientSession.visits, tc.want)
		}

		entry := dimKey(tagEntry, "h", tc.page.Format("200601"), "/p")
		if opened := len(tallies[string(entry)]) > 0; opened != tc.opened {
			t.Errorf("%s: opened a visit = %v, want %v", tc.name, opened, tc.opened)
		}
	}
}

// An opened visit counts in the hour and day of its page, in the page's zone.
func TestAddPageZone(t *testing.T) {
	tallies := map[string]tally{}
	ahead := time.FixedZone("UTC+13", 13*60*60)
	clientSession := session{class: correctHuman, host: "h"}
	event := sessEvent{at: base.Add(-time.Hour).In(ahead), class: correctHuman, client: "c", host: "h", path: "/p"}
	addPage(&clientSession, event, batchIn(time.UTC, DefaultOptions()), tallies)

	for _, key := range [][]byte{
		timeKey(tagHour, "h", base.Add(12*time.Hour).Format("2006010215")),
		timeKey(tagDay, "h", base.Format("20060102")),
	} {
		if got := tallies[string(key)]; len(got) != 1 || got[0].Visits != 1 {
			t.Errorf("%q = %+v, want one visit", key, got)
		}
	}
}

// A visit ends when it is more than the timeout behind its host's newest page in the batch, or more than abandonedAfter
// before or after the batch's newest page, whatever its host. Then it leaves the session, its exit counts once in the
// month of its latest page, and that page's day joins the batch's ended days.
func TestEndVisits(t *testing.T) {
	batch := batchIn(time.UTC, DefaultOptions())
	start := base.Unix()
	hour := int64(time.Hour / time.Second)
	abandoned := int64(abandonedAfter / time.Second)
	old := base.AddDate(-50, 0, 0).Unix() // a negative Unix time

	for _, tc := range []struct {
		name, host string
		newest     int64
		last       int64
		ends       bool
	}{
		{"a timeout behind its host's newest", "h", start, start - hour, false},
		{"a second more", "h", start, start - hour - 1, true},
		{"ahead of its host's newest", "h", start, start + 2*hour, false},
		{"another host, abandonedAfter behind", "q", start, start - abandoned, false},
		{"another host, a second more", "q", start, start - abandoned - 1, true},
		{"another host, abandonedAfter ahead", "q", start, start + abandoned, false},
		{"another host, a second further", "q", start, start + abandoned + 1, true},
		{"another host, before 1970", "q", old, old - 2*hour, false},
	} {
		tallies := map[string]tally{}

		clear(batch.ended)

		clientSession := session{class: correctHuman, host: tc.host, visits: []visit{{"/p", tc.last}}}
		newest := newestPages{all: tc.newest, byHost: map[string]int64{"h": tc.newest}}
		ended := endVisits(&clientSession, newest, batch, tallies)

		if (ended == 1) != tc.ends || (len(clientSession.visits) == 0) != tc.ends {
			t.Errorf("%s: %d ended, %d left; want ended = %v", tc.name, ended, len(clientSession.visits), tc.ends)
		}

		want, wantChanged := map[string]tally{}, Changes{}

		if tc.ends {
			last := time.Unix(tc.last, 0).UTC()
			exit := dimKey(tagExit, tc.host, last.Format("200601"), "/p")
			want[string(exit)] = tally{{correctHuman, Counts{Visits: 1}}}

			wantChanged.add(tc.host, last.Format("2006-01-02"))
		}

		if !reflect.DeepEqual(tallies, want) {
			t.Errorf("%s: exits = %+v, want %+v", tc.name, tallies, want)
		}

		if !reflect.DeepEqual(batch.ended, wantChanged) {
			t.Errorf("%s: days of the ended visits %v, want %v", tc.name, batch.ended, wantChanged)
		}
	}
}

// The touched sessions are stored in key order: a session that keeps an open visit is put, one whose visits all end is
// deleted. A failed put stops the stores after it.
func TestStoreTouched(t *testing.T) {
	batch := batchIn(time.UTC, DefaultOptions())
	start := base.Unix()
	newest := newestPages{all: start, byHost: map[string]int64{"h": start}}

	var open, ended []string

	touch := func() map[string]*session {
		touched := map[string]*session{}
		open, ended = nil, nil

		for i := range 64 {
			id, last := fmt.Sprintf("s%02d", i), start
			if i%4 == 0 {
				last -= int64(batch.timeout/time.Second) + 1
			}

			if last == start {
				open = append(open, id)
			} else {
				ended = append(ended, id)
			}

			touched[id] = &session{class: correctHuman, host: "h", visits: []visit{{"/p", last}}}
		}

		return touched
	}

	bucket := &fakeBucket{stored: map[string][]byte{}}
	if err := storeTouched(bucket, touch(), newest, batch, map[string]tally{}); err != nil {
		t.Fatalf("storeTouched: %v", err)
	}

	if !slices.Equal(bucket.puts, open) || !slices.Equal(bucket.deletes, ended) {
		t.Errorf("puts = %q, deletes = %q; want those of the sessions with and without an open visit, in key order",
			bucket.puts, bucket.deletes)
	}

	failing := &fakeBucket{failKey: "s10", stored: map[string][]byte{}}
	err := storeTouched(failing, touch(), newest, batch, map[string]tally{})

	if !errors.Is(err, errFakePut) {
		t.Errorf("storeTouched = %v, want errFakePut", err)
	}

	if !slices.Equal(failing.puts, open[:7]) || !slices.Equal(failing.deletes, ended[:3]) {
		t.Errorf("puts = %q, deletes = %q after the failed put; want those before s10", failing.puts, failing.deletes)
	}
}

// The newest time of all and of each host only rises, whatever the order of the pages, and a host's first page sets its
// newest even before 1970.
func TestNewestPagesAdd(t *testing.T) {
	newest := newestPages{all: math.MinInt64, byHost: map[string]int64{}}
	for _, added := range []struct {
		host string
		at   int64
	}{{"a", 10}, {"b", 30}, {"a", 15}, {"b", 20}, {"a", 5}, {"c", -5}} {
		newest.add(added.host, added.at)
	}

	if newest.all != 30 {
		t.Errorf("newest of all = %d, want 30", newest.all)
	}

	if want := map[string]int64{"a": 15, "b": 30, "c": -5}; !reflect.DeepEqual(newest.byHost, want) {
		t.Errorf("newest by host = %v, want %v", newest.byHost, want)
	}
}

// A visit's exit counts once, under its session's host and class, in the month of its latest page in the zone given,
// and that page's day in the zone joins the changed days.
func TestEndVisit(t *testing.T) {
	tallies, changed := map[string]tally{}, Changes{}
	ahead := time.FixedZone("UTC+13", 13*60*60)
	endVisit(tallies, changed, session{class: correctHuman, host: "h"}, visit{"/p", base.Add(-time.Hour).Unix()}, ahead)

	key := string(dimKey(tagExit, "h", base.Format("200601"), "/p"))
	if want := map[string]tally{key: {{correctHuman, Counts{Visits: 1}}}}; !reflect.DeepEqual(tallies, want) {
		t.Errorf("exits = %+v, want %+v", tallies, want)
	}

	if want := (Changes{"h": {base.Format("2006-01-02"): true}}); !reflect.DeepEqual(changed, want) {
		t.Errorf("changed = %v, want %v", changed, want)
	}
}
