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
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/axiomhq/hyperloglog"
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
func TestApplyUnique(t *testing.T) {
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
func TestApplyUniqueClasses(t *testing.T) {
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
	for client, want := range map[string]string{
		"192.0.2.1":            "192.0.2.1",
		"::ffff:192.0.2.1":     "192.0.2.1",
		"2001:DB8::1":          "2001:db8::1",
		"2001:db8:0:0:0:0:0:1": "2001:db8::1",
		"fe80::1%eth0":         "fe80::1%eth0",
		"Client.Example":       "client.example",
		"CL\u0130ENT.example":  "cl\u0130ent.example",
		"192.0.2.1:80":         "192.0.2.1:80",
	} {
		if got := clientKey(client); got != want {
			t.Errorf("clientKey(%q) = %q, want %q", client, got, want)
		}
	}
}

// A client counts once in any of its forms.
func TestApplyUniqueClientForms(t *testing.T) {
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

// Each byte of a sparse and a dense sketch is altered, and whatever loadSketch accepts merges before or after another
// and estimates without an error or a fault.
func TestLoadSketchCorrupt(t *testing.T) {
	sound, ok := loadSketch(blob(t, hllPrecision, 100))
	if !ok {
		t.Fatal("loadSketch refused a valid sketch")
	}

	for _, stored := range [][]byte{blob(t, hllPrecision, 100), blob(t, hllPrecision, 20000)} {
		for place := range stored {
			for _, value := range []byte{0, 1, 0x7f, 0x80, 0xff} {
				altered := bytes.Clone(stored)
				altered[place] = value

				sketch, ok := loadSketch(altered)
				if !ok {
					continue
				}

				for _, order := range [][]*hyperloglog.Sketch{{sketch, sound}, {sound, sketch}} {
					var total hyperloglog.Sketch

					for _, merged := range order {
						if err := total.Merge(merged); err != nil {
							t.Fatalf("byte %d = %#x: merge: %v", place, value, err)
						}

						total.Estimate()
					}
				}
			}
		}
	}
}

// loadSketch refuses, without a panic, a value too short to hold a precision and each value that is no sketch this
// build reads.
func TestLoadSketchRefuses(t *testing.T) {
	values := unreadableSketches(t)
	values["empty"], values["one byte"] = []byte{}, []byte{1}

	for name, value := range values {
		var ok bool
		if text := panicOf(func() { _, ok = loadSketch(value) }); text != "" {
			t.Errorf("%s: loadSketch panicked: %s", name, text)
		} else if ok {
			t.Errorf("%s: loaded", name)
		}
	}
}

// Returns the encoding of a sketch of the clients first to last-1, each as an HMAC-SHA256 under key.
func keyedSketch(t *testing.T, key []byte, first, last int) []byte {
	t.Helper()

	sketch := newSketch()
	mac := hmac.New(sha256.New, key)

	for i := first; i < last; i++ {
		mac.Reset()
		mac.Write([]byte(ip(i)))
		sketch.Insert(mac.Sum(nil))
	}

	encoded, err := sketch.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return encoded
}

// Returns the set of the clients first to last-1.
func clientRange(first, last int) map[string]bool {
	clients := map[string]bool{}
	for i := first; i < last; i++ {
		clients[ip(i)] = true
	}

	return clients
}

// Returns the estimate of the sketch stored under key; ok is false when it is missing or unreadable.
func storedEstimate(sketches *fakeBucket, key []byte) (estimate uint64, ok bool) {
	sketch, ok := loadSketch(sketches.stored[string(key)])
	if !ok {
		return 0, false
	}

	return sketch.Estimate(), true
}

// A batch's clients merge into the stored sketch of their month, as HMACs under the year's stored key: 600 stored and
// 600 more, half of them stored too, make about 900.
func TestWriteUniqueMerges(t *testing.T) {
	yearKeyValue := bytes.Repeat([]byte{1}, 32)
	key := uniqKey("h", base.Format("200601"), correctHuman)
	keys := &fakeBucket{stored: map[string][]byte{base.Format("2006"): yearKeyValue}}
	sketches := &fakeBucket{stored: map[string][]byte{string(key): keyedSketch(t, yearKeyValue, 0, 600)}}
	uniques := map[sketchID]map[string]bool{
		{correctHuman, "h", base.Format("200601"), base.Year()}: clientRange(300, 900),
	}

	if err := writeUnique(sketches, keys, uniques, -1); err != nil {
		t.Fatalf("writeUnique: %v", err)
	}

	got, ok := storedEstimate(sketches, key)
	if !ok {
		t.Fatal("the merged sketch is missing or unreadable")
	}

	if !near(got, 900) {
		t.Errorf("the merged sketch estimates %d, want about 900", got)
	}
}

// A stored sketch this build cannot read is replaced by one of the batch's clients alone.
func TestWriteUniqueReplacesUnreadable(t *testing.T) {
	key := uniqKey("h", base.Format("200601"), correctHuman)
	uniques := map[sketchID]map[string]bool{
		{correctHuman, "h", base.Format("200601"), base.Year()}: clientRange(0, 300),
	}

	for name, stored := range unreadableSketches(t) {
		sketches := &fakeBucket{stored: map[string][]byte{string(key): stored}}
		if err := writeUnique(sketches, &fakeBucket{stored: map[string][]byte{}}, uniques, -1); err != nil {
			t.Errorf("%s: writeUnique: %v", name, err)

			continue
		}

		got, ok := storedEstimate(sketches, key)
		if !ok {
			t.Errorf("%s: the replacing sketch is missing or unreadable", name)

			continue
		}

		if !near(got, 300) {
			t.Errorf("%s: the replacing sketch estimates %d, want about 300", name, got)
		}
	}
}

// Each client goes into its sketch as an HMAC-SHA256 under its year's key, and each year has its own key, even within
// one call. A sketch is stored with its precision, 12, in its second byte.
func TestWriteUniqueKeyed(t *testing.T) {
	nextYear := base.AddDate(1, 0, 0)
	keys, sketches := &fakeBucket{stored: map[string][]byte{}}, &fakeBucket{stored: map[string][]byte{}}
	uniques := map[sketchID]map[string]bool{
		{correctHuman, "h", base.Format("200601"), base.Year()}:         clientRange(0, 500),
		{correctHuman, "h", nextYear.Format("200601"), nextYear.Year()}: clientRange(0, 500),
	}

	if err := writeUnique(sketches, keys, uniques, -1); err != nil {
		t.Fatalf("writeUnique: %v", err)
	}

	key, nextKey := keys.stored[base.Format("2006")], keys.stored[nextYear.Format("2006")]
	if key == nil || nextKey == nil || bytes.Equal(key, nextKey) {
		t.Fatalf("year keys %x and %x, want two different ones", key, nextKey)
	}

	for name, tc := range map[string]struct {
		month   time.Time
		clients []byte // the clients' sketch merged with the stored one
		want    int
	}{
		"own hash":                       {base, blob(t, hllPrecision, 500), 1000},
		"HMAC under the year's key":      {base, keyedSketch(t, key, 0, 500), 500},
		"HMAC under the next year's key": {nextYear, keyedSketch(t, nextKey, 0, 500), 500},
	} {
		stored := sketches.stored[string(uniqKey("h", tc.month.Format("200601"), correctHuman))]
		if len(stored) < 2 || stored[1] != 12 {
			t.Errorf("%s: the stored sketch is not of precision 12: %.4x", name, stored)

			continue
		}

		merged, ok := loadSketch(stored)
		clients, clientsOK := loadSketch(tc.clients)

		if !ok || !clientsOK {
			t.Fatalf("%s: the stored sketch or the clients' is unreadable", name)
		}

		if err := merged.Merge(clients); err != nil {
			t.Fatalf("%s: merge: %v", name, err)
		}

		if got := merged.Estimate(); !near(got, tc.want) {
			t.Errorf("%s: the stored sketch merged with the clients' estimates %d, want about %d", name, got, tc.want)
		}
	}
}

// A year's stored key of 32 bytes is kept; one of another size, or none, is replaced by a new key of 32 bytes.
func TestYearKey(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stored []byte
		kept   bool
	}{
		{"none", nil, false},
		{"1 byte", []byte{1}, false},
		{"31 bytes", bytes.Repeat([]byte{1}, 31), false},
		{"32 bytes", bytes.Repeat([]byte{1}, 32), true},
		{"33 bytes", bytes.Repeat([]byte{1}, 33), false},
	} {
		keys := &fakeBucket{stored: map[string][]byte{}}
		if tc.stored != nil {
			keys.stored["2000"] = tc.stored
		}

		got, err := yearKey(keys, "2000")
		if err != nil {
			t.Errorf("%s: yearKey: %v", tc.name, err)

			continue
		}

		switch {
		case tc.kept && (!bytes.Equal(got, tc.stored) || len(keys.puts) != 0):
			t.Errorf("%s: yearKey = %x after %d puts, want the stored key kept", tc.name, got, len(keys.puts))
		case !tc.kept && len(got) != 32:
			t.Errorf("%s: yearKey = %x, want a new key of 32 bytes", tc.name, got)
		case !tc.kept && !bytes.Equal(keys.stored["2000"], got):
			t.Errorf("%s: stored key %x, want the new key %x", tc.name, keys.stored["2000"], got)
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

// Unique refuses a day, a period that is not a year, a month or a day and a filter with an unknown value, returning 0
// with the error, and panics outside a View.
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
		got, err := snapshot.Unique(tc.period, tc.filter, "h")
		if !errors.Is(err, tc.want) {
			t.Errorf("Unique(%q, %+v): err = %v, want %v", tc.period, tc.filter, err, tc.want)
		}

		if got != 0 {
			t.Errorf("Unique(%q, %+v) = %d with its error, want 0", tc.period, tc.filter, got)
		}
	}

	if got := panicOf(func() { _, _ = snapshot.Unique("2000", Filter{}, "h") }); got != outsideView {
		t.Errorf("Unique outside a View panicked with %q, want %q", got, outsideView)
	}
}

// A client counts in the sketch of its page's month and year in the store's zone.
func TestApplyUniqueYear(t *testing.T) {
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
