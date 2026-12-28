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
	"math"
	"reflect"
	"strings"
	"testing"
)

// A key holds each part after its length, a uvarint, so parts split at other points give another key, and it starts
// with the key of its leading parts.
func TestEncKey(t *testing.T) {
	if bytes.Equal(encKey("a\x01b"), encKey("a", "b")) {
		t.Error("a part holding a length byte collides with two parts")
	}

	if bytes.Equal(encKey("ab", ""), encKey("a", "b")) {
		t.Error("parts split at different points collide")
	}

	if !bytes.HasPrefix(encKey("h", "200001", "/blog"), encKey("h", "200001")) {
		t.Error("a key does not start with the key of its leading parts")
	}

	if got, want := encKey("", "ab"), []byte{0, 2, 'a', 'b'}; !bytes.Equal(got, want) {
		t.Errorf("encKey = %x, want %x", got, want)
	}

	long := strings.Repeat("h", 200)
	if got, want := encKey(long), []byte("\xc8\x01"+long); !bytes.Equal(got, want) {
		t.Errorf("encKey of 200 bytes starts with %x, want the length in two bytes, c801", got[:2])
	}
}

// Add caps each counter at math.MaxInt64, which adding 1 to it already passes.
func TestCountsAdd(t *testing.T) {
	for _, tc := range []struct{ sum, more, want Counts }{
		{
			Counts{HitBandwidth: math.MaxInt64, Hits: 1, PageBandwidth: 5, Pages: math.MaxInt64 - 1, Visits: 7},
			Counts{
				HitBandwidth: math.MaxInt64, Hits: 2, PageBandwidth: math.MaxInt64, Pages: 1, Visits: math.MaxInt64 - 1,
			},
			Counts{math.MaxInt64, 3, math.MaxInt64, math.MaxInt64, math.MaxInt64},
		},
		{Counts{Hits: math.MaxInt64}, Counts{Hits: 1}, Counts{Hits: math.MaxInt64}},
	} {
		sum := tc.sum
		sum.Add(tc.more)

		if sum != tc.want {
			t.Errorf("%+v plus %+v = %+v, want %+v", tc.sum, tc.more, sum, tc.want)
		}
	}
}

// Add sums a negative counter, capped at math.MinInt64, which adding -1 to it already passes.
func TestCountsAddNegative(t *testing.T) {
	sum := Counts{Hits: 5, Pages: math.MinInt64, Visits: math.MinInt64 + 1}
	sum.Add(Counts{Hits: -1, Pages: -1, Visits: -2})

	if want := (Counts{Hits: 4, Pages: math.MinInt64, Visits: math.MinInt64}); sum != want {
		t.Errorf("Add = %+v, want %+v", sum, want)
	}
}

// A tally keeps one set of counters per class, in class order.
func TestTallyAdd(t *testing.T) {
	var got tally
	for _, cl := range []class{3, 0, 5, 0, 3} {
		got = got.add(cl, Counts{Hits: 1})
	}

	want := tally{{0, Counts{Hits: 2}}, {3, Counts{Hits: 2}}, {5, Counts{Hits: 1}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("tally = %+v, want %+v", got, want)
	}
}

// Tallies and their encodings, which open with the format version, 1.
var encodedTallies = []struct {
	counters tally
	encoded  []byte
}{
	{tally{{0, Counts{}}}, []byte{1, 0, 0, 0, 0, 0, 0}},
	{
		tally{{1, Counts{4, 2, 3, 1, 5}}, {numClasses - 1, Counts{HitBandwidth: 9}}},
		[]byte{1, 1, 4, 2, 3, 1, 5, numClasses - 1, 9, 0, 0, 0, 0},
	},
	{
		tally{{2, Counts{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64}}},
		append([]byte{1, 2}, bytes.Repeat([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f}, 5)...),
	},
}

// A tally is written as its format version and then, for each class, its byte and one uvarint per counter.
func TestEncodeTally(t *testing.T) {
	for _, tc := range encodedTallies {
		if got := encodeTally(tc.counters); !bytes.Equal(got, tc.encoded) {
			t.Errorf("encodeTally(%+v) = %x, want %x", tc.counters, got, tc.encoded)
		}
	}
}

// A written tally is read with its classes and counters, up to math.MaxInt64.
func TestDecodeTally(t *testing.T) {
	for _, tc := range encodedTallies {
		got, err := decodeTally(tc.encoded)
		if err != nil || !reflect.DeepEqual(got, tc.counters) {
			t.Errorf("decodeTally(%x) = %+v, %v; want %+v", tc.encoded, got, err, tc.counters)
		}
	}
}

// Reading a tally that the caller does not keep allocates nothing, even with every class.
func TestDecodeTallyAllocs(t *testing.T) {
	var every tally
	for place := range numClasses {
		every = append(every, classCounts{class(place), Counts{Hits: 1}})
	}

	encoded := encodeTally(every)

	allocs := testing.AllocsPerRun(100, func() {
		if stored, err := decodeTally(encoded); err != nil || len(stored) != numClasses {
			t.Fatalf("a tally of every class is read with %d of %d, %v", len(stored), numClasses, err)
		}
	})
	if allocs != 0 {
		t.Errorf("%v allocations to read a tally, want 0", allocs)
	}
}

// A value of another format, with no class, an unknown one or classes out of order, with a counter missing, cut or over
// math.MaxInt64, with more pages than hits or more page bytes than bytes, or with a byte after its last class is
// refused.
func TestDecodeTallyRefuses(t *testing.T) {
	// The page bytes overflow: as an int64 they would be -1, which no other check refuses.
	maxUint := append([]byte{countVersion, 0, 0, 0}, bytes.Repeat([]byte{0xff}, 9)...)
	maxUint = append(maxUint, 0x01, 0, 0)

	for name, encoded := range map[string][]byte{
		"empty":            {},
		"no class":         {countVersion},
		"version 0":        {0, 0, 0, 0, 0, 0, 0},
		"newer version":    {countVersion + 1, 0, 0, 0, 0, 0, 0},
		"unknown class":    {countVersion, numClasses, 0, 0, 0, 0, 0},
		"repeated class":   {countVersion, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0},
		"classes reversed": {countVersion, 2, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0},
		"missing counters": {countVersion, 0, 1, 1, 1, 1},
		"cut uvarint":      {countVersion, 0, 1, 1, 1, 1, 0x80},
		"over int64":       maxUint,
		"uvarint overflow": append([]byte{countVersion, 0}, bytes.Repeat([]byte{0xff}, 11)...),
		"pages over hits":  {countVersion, 0, 0, 1, 0, 2, 0},
		"page bytes over":  {countVersion, 0, 1, 0, 2, 0, 0},
		"trailing byte":    {countVersion, 0, 0, 0, 0, 0, 0, 0}, // read as a repeated class
	} {
		if _, err := decodeTally(encoded); !errors.Is(err, errBadValue) {
			t.Errorf("%s %x: err = %v, want errBadValue", name, encoded, err)
		}
	}
}
