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
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/logparse"
)

// A sketch key is its host and its month, each after its length, and then its class as one byte.
func TestUniqKey(t *testing.T) {
	if got, want := uniqKey("h", "200001", 3), []byte("\x01h\x06200001\x03"); !bytes.Equal(got, want) {
		t.Errorf("uniqKey = %q, want %q", got, want)
	}
}

// Returns the number of clients the batch adds to each sketch, by key.
func clientCounts(batch *Batch) map[string]uint64 {
	out := map[string]uint64{}
	for id, clients := range batch.uniques {
		out[string(uniqKey(id.host, id.month, id.class))] = uint64(len(clients))
	}

	return out
}

// A client counts once in the sketch of its host in any letter case, its month and its class. A request with no page or
// no client adds nothing.
func TestUnique(t *testing.T) {
	next := base.AddDate(0, 1, 0)

	evs := visits("h", 0, 1000, at(1, 0))
	evs = append(evs, visits("H", 0, 1000, at(2, 0))...)
	evs = append(evs, visits("other", 1000, 2000, at(1, 0))...)
	evs = append(evs, visits("h", 1000, 2000, next)...)
	evs = append(evs,
		page("no-client", "/", 200, 1, base),
		from(ip(0), page("files", "/logo.png", 200, 1, base)),
		from(ip(0), page("mixed", "/logo.png", 200, 1, base)),
		from(ip(0), page("mixed", "/", 200, 1, base)),
		from(ip(1), page("mixed", "/app.css", 200, 1, base)),
	)

	human := newClass(false, groupCorrect)
	jan, feb := base.Format("200601"), next.Format("200601")
	want := map[string]uint64{
		string(uniqKey("h", jan, human)):     1000,
		string(uniqKey("h", feb, human)):     1000,
		string(uniqKey("mixed", jan, human)): 1,
		string(uniqKey("other", jan, human)): 1000,
	}

	got := clientCounts(applied(evs...))
	for k, n := range want {
		if got[k] != n {
			t.Errorf("sketch %q = %d, want %d", k, got[k], n)
		}
	}

	for k, n := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("sketch %q = %d, want none", k, n)
		}
	}
}

// A client counts in the sketch of the class of each of its pages.
func TestUniqueClasses(t *testing.T) {
	crawl := page("h", "/", 200, 1, base)
	crawl.UserAgent = botUA
	b := applied(
		from(ip(0), page("h", "/", 200, 1, base)),
		from(ip(0), page("h", "/missing", 404, 1, base)),
		from(ip(1), page("h", "/missing", 404, 1, base)),
		from(ip(2), page("h", "/moved", 301, 1, base)),
		from(ip(3), crawl),
	)

	ym := base.Format("200601")
	key := func(bot bool, group int) string { return string(uniqKey("h", ym, newClass(bot, group))) }
	want := map[string]uint64{
		key(false, groupCorrect): 1,
		key(false, groupError):   2,
		key(false, groupOther):   1,
		key(true, groupCorrect):  1,
	}

	if got := clientCounts(b); !reflect.DeepEqual(got, want) {
		t.Errorf("sketches = %v, want %v", got, want)
	}
}

// An IP address is keyed in its canonical text, a mapped IPv4 address as IPv4, and anything else in lowercase.
func TestClientKey(t *testing.T) {
	for in, want := range map[string]string{
		"192.0.2.1":            "192.0.2.1",
		"::ffff:192.0.2.1":     "192.0.2.1",
		"2001:DB8::1":          "2001:db8::1",
		"2001:db8:0:0:0:0:0:1": "2001:db8::1",
		"fe80::1%eth0":         "fe80::1%eth0",
		"Client.Example":       "client.example",
		"192.0.2.1:80":         "192.0.2.1:80",
	} {
		if got := clientKey(in); got != want {
			t.Errorf("clientKey(%q) = %q, want %q", in, got, want)
		}
	}
}

// A client counts once in any of its forms.
func TestUniqueClientForms(t *testing.T) {
	var evs []logparse.Event
	for _, c := range []string{
		"192.0.2.1", "::ffff:192.0.2.1", "2001:db8::1", "2001:DB8:0:0:0:0:0:1", "a.example", "A.Example",
	} {
		evs = append(evs, from(c, page("h", "/", 200, 1, base)))
	}

	key := string(uniqKey("h", base.Format("200601"), newClass(false, groupCorrect)))
	if got := clientCounts(applied(evs...)); len(got) != 1 || got[key] != 3 {
		t.Errorf("sketches = %v, want 3 clients under %q only", got, key)
	}
}

// A loaded sketch does not point into its stored bytes, which belong to bbolt and move when a later write remaps the
// file.
func TestLoadSketchCopies(t *testing.T) {
	dense := blob(t, hllPrecision, 20000)
	if dense[3] != 0 {
		t.Fatal("the sketch is sparse; only a dense one can point into its input")
	}

	sk, ok := loadSketch(dense)
	if !ok {
		t.Fatal("loadSketch refused a valid sketch")
	}

	before := sk.Estimate()

	for i := range dense {
		dense[i] = 0xff
	}

	if after := sk.Estimate(); after != before {
		t.Errorf("the estimate changed from %d to %d with the stored bytes", before, after)
	}
}

// Each byte of a sparse and a dense sketch is altered, and whatever loadSketch accepts merges and estimates without an
// error or a fault.
func TestLoadSketchCorrupt(t *testing.T) {
	for _, b := range [][]byte{blob(t, hllPrecision, 100), blob(t, hllPrecision, 20000)} {
		for i := range b {
			for _, v := range []byte{0, 1, 0x7f, 0x80, 0xff} {
				c := bytes.Clone(b)
				c[i] = v

				if sk, ok := loadSketch(c); ok {
					acc := newSketch()
					if err := acc.Merge(sk); err != nil {
						t.Fatalf("byte %d = %#x: merge: %v", i, v, err)
					}

					acc.Estimate()
				}
			}
		}
	}
}

// The sketches of the open years are put in sketch key order, which is not that of their hosts. A failed put stops the
// rest, and that of a year's key leaves its sketches unwritten.
func TestWriteUnique(t *testing.T) {
	year := base.Year()
	month := base.Format("200601")
	uniques := map[sketchID]map[string]bool{{host: "closed", month: month, year: year - 1}: {"192.0.2.1": true}}

	for i := range 64 {
		uniques[sketchID{host: fmt.Sprintf("h%02d", i), month: month, year: year}] = map[string]bool{"192.0.2.1": true}
	}

	for _, id := range []sketchID{{host: "b"}, {host: "aa"}, {host: "h00", class: 1}} {
		id.month, id.year = month, year
		uniques[id] = map[string]bool{"192.0.2.1": true}
	}

	sketches, keys := &fakeBucket{stored: map[string][]byte{}}, &fakeBucket{stored: map[string][]byte{}}
	if err := writeUnique(sketches, keys, uniques, year-1); err != nil {
		t.Fatalf("writeUnique: %v", err)
	}

	if len(sketches.puts) != 67 || !slices.IsSorted(sketches.puts) {
		t.Errorf("puts = %q, want the 67 keys of the open year in order", sketches.puts)
	}

	failing := &fakeBucket{failKey: string(uniqKey("h10", month, 0)), stored: map[string][]byte{}}
	if err := writeUnique(failing, keys, uniques, year-1); !errors.Is(err, errFakePut) || len(failing.puts) != 13 {
		t.Errorf("writeUnique = %v after %d puts, want errFakePut after 13", err, len(failing.puts))
	}

	noKey := &fakeBucket{failKey: strconv.Itoa(year), stored: map[string][]byte{}}
	unwritten := &fakeBucket{stored: map[string][]byte{}}

	if err := writeUnique(unwritten, noKey, uniques, year-1); !errors.Is(err, errFakePut) || len(unwritten.puts) != 0 {
		t.Errorf("writeUnique = %v after %d puts, want errFakePut after none", err, len(unwritten.puts))
	}
}

// Unique refuses a day, a period that is not a year, a month or a day and a filter with an unknown value, and panics
// outside a View.
func TestUniqueRefuses(t *testing.T) {
	snapshot := &Snapshot{}

	for _, tc := range []struct {
		period string
		filter Filter
		want   error
	}{
		{"2000-01-01", Filter{}, errDayUnique},
		{"2000/01", Filter{}, errBadPeriod},
		{"2000", Filter{Status: AllStatuses + 1}, errBadFilter},
	} {
		if _, err := snapshot.Unique(tc.period, tc.filter, "h"); !errors.Is(err, tc.want) {
			t.Errorf("Unique(%q, %+v): err = %v, want %v", tc.period, tc.filter, err, tc.want)
		}
	}

	if got := panicOf(func() { _, _ = snapshot.Unique("2000", Filter{}, "h") }); got != outsideView {
		t.Errorf("Unique outside a View panicked with %q, want %q", got, outsideView)
	}
}

// A client counts in the sketch of its page's month and year in the store's zone.
func TestUniqueYear(t *testing.T) {
	zone := time.FixedZone("UTC+5:30", 5*60*60+30*60)
	newYear := base.AddDate(1, 0, 0).Add(-5 * time.Hour) // a new year in zone, still the old one in UTC
	batch := batchIn(zone, DefaultOptions())
	batch.Apply(from("192.0.2.1", page("h", "/", 200, 1, newYear)))

	local := newYear.In(zone)
	want := sketchID{newClass(false, groupCorrect), "h", local.Format("200601"), local.Year()}

	if _, ok := batch.uniques[want]; !ok || len(batch.uniques) != 1 {
		t.Errorf("sketches %v, want only %+v", batch.uniques, want)
	}
}
