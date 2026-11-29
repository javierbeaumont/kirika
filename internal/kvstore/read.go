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

package kvstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Step is the span of each bucket of a time series.
type Step uint8

// Steps.
const (
	Days Step = iota + 1
	Hours
)

// The key tag of each step.
var stepTags = map[Step]string{Days: tagDay, Hours: tagHour}

var (
	errBadKey    = errors.New("kvstore: corrupt key")
	errBadPeriod = errors.New("kvstore: invalid period, want YYYY, YYYY-MM or YYYY-MM-DD")
	errBadStep   = errors.New("kvstore: unknown series step")
)

// Host is a host with data and its first and last days, YYYY-MM-DD in the store's zone.
type Host struct {
	Name        string
	First, Last string
}

// TimePoint is one bucket of a time series.
type TimePoint struct {
	At string // date in the store's zone, YYYYMMDD or YYYYMMDDHH
	Counts
}

// Checks a period in YYYY, YYYY-MM or YYYY-MM-DD and returns it without dashes, as key dates start.
func compact(period string) (string, error) {
	for _, l := range [...]struct{ in, out string }{
		{"2006", "2006"}, {"2006-01", "200601"}, {"2006-01-02", "20060102"},
	} {
		if date, err := time.Parse(l.in, period); err == nil {
			return date.Format(l.out), nil
		}
	}

	return "", fmt.Errorf("%w: %q", errBadPeriod, period)
}

// Returns the YYYYMM months of a compact date: twelve for a year, else the date's own month.
func months(date string) []string {
	if len(date) > 4 {
		return []string{date[:6]}
	}

	out := make([]string, 0, 12)
	for m := 1; m <= 12; m++ {
		out = append(out, fmt.Sprintf("%s%02d", date, m))
	}

	return out
}

// Calls yield with the rest and the counters of each agg key that starts with prefix and counts something under filter.
// The rest is valid only inside yield.
func (s *Snapshot) scan(filter Filter, yield func(rest []byte, counts Counts), prefix []byte) error {
	cursor := s.bucket(bktAgg).Cursor()

	for key, value := cursor.Seek(prefix); bytes.HasPrefix(key, prefix); key, value = cursor.Next() {
		stored, err := decodeTally(value)
		if err != nil {
			return err
		}

		if counts := filter.sum(stored); counts != (Counts{}) {
			yield(key[len(prefix):], counts)
		}
	}

	return nil
}

// Totals returns a host's counters over a period.
func (s *Snapshot) Totals(host, period string, filter Filter) (Counts, error) {
	date, err := checked(period, filter)
	if err != nil {
		return Counts{}, err
	}

	var sum Counts

	err = s.scan(filter, func(_ []byte, counts Counts) { sum.Add(counts) }, timeKey(tagDay, hostKey(host), date))

	return sum, err
}

// Series returns a host's counters per step over a period, in date order. A bucket that counts nothing under filter is
// left out; an unknown step is an error.
func (s *Snapshot) Series(host string, step Step, period string, filter Filter) ([]TimePoint, error) {
	tag, ok := stepTags[step]
	if !ok {
		return nil, fmt.Errorf("%w: %d", errBadStep, step)
	}

	date, err := checked(period, filter)
	if err != nil {
		return nil, err
	}

	var points []TimePoint

	err = s.scan(filter, func(rest []byte, counts Counts) {
		points = append(points, TimePoint{At: date + string(rest), Counts: counts})
	}, timeKey(tag, hostKey(host), date))

	return points, err
}

// Returns the compact date of a period once both the period and the filter are valid.
func checked(period string, f Filter) (string, error) {
	if err := f.check(); err != nil {
		return "", err
	}

	return compact(period)
}

// Hosts returns every host with data, in name order.
func (s *Snapshot) Hosts() ([]Host, error) {
	var hosts []Host

	prefix := encKey(tagDay)
	cursor := s.bucket(bktAgg).Cursor()

	// A host's day keys are adjacent and in date order.
	for first, _ := cursor.Seek(prefix); bytes.HasPrefix(first, prefix); {
		name, firstDay, ok := splitDay(first[len(prefix):])
		if !ok {
			return nil, fmt.Errorf("%w: %q", errBadKey, first)
		}

		// From the key after this host's, or from past the end, Prev lands on its last day key.
		next, _ := cursor.Seek(prefixEnd(first[:len(first)-len("YYYYMMDD")]))
		last, _ := cursor.Prev()

		_, lastDay, ok := splitDay(last[len(prefix):])
		if !ok {
			return nil, fmt.Errorf("%w: %q", errBadKey, last)
		}

		hosts = append(hosts, Host{Name: name, First: firstDay, Last: lastDay})
		first = next
	}

	slices.SortFunc(hosts, func(left, right Host) int { return strings.Compare(left.Name, right.Name) })

	return hosts, nil
}

// Returns the least key above every key that starts with prefix, which must hold a byte below 0xff.
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)

	i := len(end) - 1
	for end[i] == 0xff {
		i--
	}

	end[i]++

	return end[:i+1]
}

// Returns the host and the YYYY-MM-DD day of a day key from what follows its encKey(tagDay). ok is false for a key of
// another shape or a day that does not exist.
func splitDay(rest []byte) (host, day string, ok bool) {
	hostLen, width := binary.Uvarint(rest)
	if width <= 0 || len(rest) < width+8 || hostLen != uint64(len(rest)-width-8) {
		return "", "", false
	}

	date, err := time.Parse("20060102", string(rest[len(rest)-8:]))
	if err != nil {
		return "", "", false
	}

	return string(rest[width : len(rest)-8]), date.Format("2006-01-02"), true
}
