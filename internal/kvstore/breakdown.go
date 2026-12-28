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
	ended     bool
	host      int // its place among the hosts asked
	leaf      int // where it enters a merge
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

// Reports whether month is on a lesser value than other, or on the same one for a host asked before. A month that has
// ended is after any that has not.
func (month *monthCursor) before(other *monthCursor) bool {
	if month.ended || other.ended {
		return !month.ended
	}

	if order := bytes.Compare(month.value, other.value); order != 0 {
		return order < 0
	}

	return month.host < other.host
}

// A merge of months as a tree of losers: a knockout whose places, from 1, are its matches. Each holds the month that
// lost there, and place 0 the winner, the month before the rest. A month enters at its leaf, a place past the matches,
// and the winner at a place goes on to half of it. Replaying the winner takes one comparison per level.
type monthMerge []*monthCursor

func newMonthMerge(months []*monthCursor) monthMerge {
	merge := make(monthMerge, len(months))

	for place, month := range months {
		month.leaf = len(months) + place
		merge.play(month)
	}

	return merge
}

// Plays the matches of month, either new to the merge or its winner once moved. The winner so far waits at a place with
// no rival yet.
func (merge monthMerge) play(month *monthCursor) {
	for place := month.leaf / 2; place > 0; place /= 2 {
		rival := merge[place]
		if rival == nil {
			merge[place] = month

			return
		}

		if rival.before(month) {
			merge[place], month = month, rival
		}
	}

	merge[0] = month
}

// Breakdown calls yield for each value of dimensions over a year or a month and each of hosts that has it, in value
// order and then in the order of hosts, with the host's counters in each dimension, in the order asked. A host's value
// that counts nothing under filter in any dimension is left out; where it counts in only some, its counters in the rest
// are zero. The counters are valid only inside yield. A day, an unknown dimension or none is an error, and so is a
// stored value that cannot be read: yield may have been called by then, though not with every value before it.
//
// The months of all the hosts are merged as they are read, so a caller keeps only the values it needs. Breakdown holds
// a cursor for each month with data of each host and dimension.
func (s *Snapshot) Breakdown(
	hosts []string, period string, filter Filter, yield func(value, host string, counts []Counts),
	dimensions ...Dimension,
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

	cursors, err := s.monthCursors(hosts, tags, date, filter)
	if err != nil {
		return err
	}

	merge := newMonthMerge(cursors)

	var text string

	counts := make([]Counts, len(dimensions))

	for len(merge) > 0 && !merge[0].ended {
		value, host := merge[0].value, merge[0].host

		clear(counts)

		for !merge[0].ended && merge[0].host == host && bytes.Equal(merge[0].value, value) {
			month := merge[0]
			counts[month.dimension].Add(month.counts)

			key, counters := month.cursor.Next()

			found, err := month.settle(key, counters, filter)
			if err != nil {
				return err
			}

			month.ended = !found
			merge.play(month)
		}

		// Hosts with the same value share its text.
		if string(value) != text {
			text = string(value)
		}

		yield(text, hosts[host], counts)
	}

	return nil
}

// Returns a cursor on each month of date, a year or a month, in which a dimension of a host counts something under
// filter.
func (s *Snapshot) monthCursors(hosts, tags []string, date string, filter Filter) ([]*monthCursor, error) {
	var found []*monthCursor

	bucket := s.bucket(bktAgg)

	for hostPlace, host := range hosts {
		for tagPlace, tag := range tags {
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

				month := &monthCursor{cursor: cursor, dimension: tagPlace, host: hostPlace, prefix: prefix}

				counting, err := month.settle(key, counters, filter)
				if err != nil {
					return nil, err
				}

				if counting {
					found = append(found, month)
				}
			}
		}
	}

	return found, nil
}
