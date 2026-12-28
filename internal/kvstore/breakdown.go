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
	"bytes"
	"errors"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// Dimension is a monthly breakdown of counters per value.
type Dimension uint8

// Dimensions.
const (
	ClientKinds Dimension = iota + 1
	Entries
	Exits
	Referrers
	StatusCodes
	URLs
)

// The key tag of each dimension.
var dimensionTags = map[Dimension]string{
	ClientKinds: tagCli,
	Entries:     tagEntry,
	Exits:       tagExit,
	Referrers:   tagRef,
	StatusCodes: tagStat,
	URLs:        tagURL,
}

var (
	errBadDimension = errors.New("kvstore: unknown dimension")
	errDayBreakdown = errors.New("kvstore: a breakdown is monthly, want YYYY or YYYY-MM")
	errNoDimension  = errors.New("kvstore: a breakdown of no dimension")
)

// One month of a dimension in a breakdown: a cursor on its keys that count something under the filter, in value order.
type monthCursor struct {
	counts    Counts // of the key the cursor is on, under the filter
	cursor    *bolt.Cursor
	dimension int // its place among the dimensions asked
	prefix    []byte
	value     []byte // what follows the prefix in the key the cursor is on
}

// Moves the cursor to the first key with the prefix that counts something under filter, and tells whether there is one.
// The cursor starts on key, which may be that one. Passing the other keys here spares the merge their cost.
func (month *monthCursor) settle(key, counters []byte, filter Filter) (bool, error) {
	for ; bytes.HasPrefix(key, month.prefix); key, counters = month.cursor.Next() {
		stored, err := decodeTally(counters)
		if err != nil {
			return false, err
		}

		if month.counts = filter.sum(stored); month.counts != (Counts{}) {
			month.value = key[len(month.prefix):]

			return true, nil
		}
	}

	return false, nil
}

// Sinks the month at place in a heap whose first month is on the least value.
func sink(heap []*monthCursor, place int) {
	for {
		least := place

		for child := 2*place + 1; child <= 2*place+2 && child < len(heap); child++ {
			if bytes.Compare(heap[child].value, heap[least].value) < 0 {
				least = child
			}
		}

		if least == place {
			return
		}

		heap[place], heap[least] = heap[least], heap[place]
		place = least
	}
}

// Breakdown calls yield with each value of a host's dimensions over a year or a month, in value order, and with its
// counters in each dimension, in the order asked. A value that counts nothing under filter in every dimension is left
// out; where it counts in only some, its counters in the rest are zero. The counters are valid only inside yield. A
// day, an unknown dimension or none is an error, and so is a stored value that cannot be read: yield may have been
// called by then, though not with every value before it.
//
// A year's months are merged as they are read, so a caller keeps only the values it needs.
func (s *Snapshot) Breakdown(
	host, period string, filter Filter, yield func(value string, counts []Counts), dimensions ...Dimension,
) error {
	if len(dimensions) == 0 {
		return errNoDimension
	}

	tags := make([]string, len(dimensions))

	for place, dimension := range dimensions {
		tag, ok := dimensionTags[dimension]
		if !ok {
			return fmt.Errorf("%w: %d", errBadDimension, dimension)
		}

		tags[place] = tag
	}

	date, err := checked(period, filter)
	if err != nil {
		return err
	}

	if len(date) == len("YYYYMMDD") {
		return fmt.Errorf("%w: %q", errDayBreakdown, period)
	}

	var heap []*monthCursor

	bucket := s.bucket(bktAgg)

	for place, tag := range tags {
		var (
			cursor        *bolt.Cursor
			key, counters []byte
		)

		for _, yearMonth := range months(date) {
			prefix := encKey(tag, hostKey(host), yearMonth)

			// One seek finds the next month with data, however many are empty before it.
			if bytes.Compare(key, prefix) < 0 {
				cursor = bucket.Cursor()

				if key, counters = cursor.Seek(prefix); !bytes.HasPrefix(key, prefix[:len(prefix)-len("MM")]) {
					break
				}
			}

			month := &monthCursor{cursor: cursor, dimension: place, prefix: prefix}

			found, err := month.settle(key, counters, filter)
			if err != nil {
				return err
			}

			if found {
				heap = append(heap, month)
			}
		}
	}

	for place := len(heap)/2 - 1; place >= 0; place-- {
		sink(heap, place)
	}

	counts := make([]Counts, len(dimensions))

	for len(heap) > 0 {
		value := heap[0].value

		clear(counts)

		for len(heap) > 0 && bytes.Equal(heap[0].value, value) {
			month := heap[0]
			counts[month.dimension].Add(month.counts)

			key, counters := month.cursor.Next()

			found, err := month.settle(key, counters, filter)
			if err != nil {
				return err
			}

			if !found {
				heap[0] = heap[len(heap)-1]
				heap = heap[:len(heap)-1]
			}

			sink(heap, 0)
		}

		yield(string(value), counts)
	}

	return nil
}
