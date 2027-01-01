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

package kvstore

import (
	"encoding/binary"
	"errors"
	"math"
	"sort"
)

// The format of a counter value this build writes.
const countVersion = 1

var errBadValue = errors.New("kvstore: corrupt or unknown counter value")

// Counts holds the counters of one class, or their sum over several. Pages and PageBandwidth are the part of Hits and
// HitBandwidth that pages make; files make the rest. Visits are those that began in the period or on an entry page, or
// ended on an exit page.
type Counts struct {
	HitBandwidth  int64 // response bytes
	Hits          int64
	PageBandwidth int64
	Pages         int64
	Visits        int64
}

// Add adds other to c, capping each counter at math.MinInt64 and math.MaxInt64.
func (c *Counts) Add(other Counts) {
	c.HitBandwidth = addCapped(c.HitBandwidth, other.HitBandwidth)
	c.Hits = addCapped(c.Hits, other.Hits)
	c.PageBandwidth = addCapped(c.PageBandwidth, other.PageBandwidth)
	c.Pages = addCapped(c.Pages, other.Pages)
	c.Visits = addCapped(c.Visits, other.Visits)
}

func addCapped(total, more int64) int64 {
	switch {
	case more > 0 && total > math.MaxInt64-more:
		return math.MaxInt64
	case more < 0 && total < math.MinInt64-more:
		return math.MinInt64
	default:
		return total + more
	}
}

// Joins the parts of a key, each preceded by its length as a uvarint, so no byte inside a part can be read as a
// boundary between parts.
func encKey(parts ...string) []byte {
	var key []byte
	for _, p := range parts {
		key = binary.AppendUvarint(key, uint64(len(p)))
		key = append(key, p...)
	}

	return key
}

// The non-negative counters of one key, one set per class present, in class order.
type tally []classCounts

type classCounts struct {
	class class
	Counts
}

// Adds counts to the counters of a traffic class.
func (t tally) add(trafficClass class, counts Counts) tally {
	i := sort.Search(len(t), func(i int) bool { return t[i].class >= trafficClass })
	if i < len(t) && t[i].class == trafficClass {
		t[i].Add(counts)

		return t
	}

	t = append(t, classCounts{})
	copy(t[i+1:], t[i:])
	t[i] = classCounts{trafficClass, counts}

	return t
}

// Writes t as its format version and then, for each class, its byte and one uvarint per counter.
func encodeTally(t tally) []byte {
	b := []byte{countVersion}
	for _, e := range t {
		b = append(b, byte(e.class))
		for _, v := range [...]int64{e.HitBandwidth, e.Hits, e.PageBandwidth, e.Pages, e.Visits} {
			b = binary.AppendUvarint(b, uint64(v))
		}
	}

	return b
}

// Reads a value written by encodeTally: at least one class, in increasing order, with pages within hits. The compiler
// inlines it, so a caller that does not keep the tally has it on its stack.
func decodeTally(encoded []byte) (tally, error) {
	return appendTally(make(tally, 0, numClasses), encoded)
}

// Appends to counters, which is empty, the classes of a value written by encodeTally.
func appendTally(counters tally, encoded []byte) (tally, error) {
	if len(encoded) < 2 || encoded[0] != countVersion {
		return nil, errBadValue
	}

	for rest := encoded[1:]; len(rest) > 0; {
		trafficClass := class(rest[0])
		if trafficClass >= numClasses || len(counters) > 0 && trafficClass <= counters[len(counters)-1].class {
			return nil, errBadValue
		}

		rest = rest[1:]

		var values [5]int64

		for i := range values {
			value, size := binary.Uvarint(rest)
			if size <= 0 || value > math.MaxInt64 {
				return nil, errBadValue
			}

			values[i] = int64(value)
			rest = rest[size:]
		}

		counts := Counts{
			HitBandwidth: values[0], Hits: values[1], PageBandwidth: values[2], Pages: values[3], Visits: values[4],
		}
		if counts.Pages > counts.Hits || counts.PageBandwidth > counts.HitBandwidth {
			return nil, errBadValue
		}

		counters = append(counters, classCounts{trafficClass, counts})
	}

	return counters, nil
}
