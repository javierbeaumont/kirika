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

package query

import (
	"math/rand/v2"
	"slices"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The most rows of a list held to find a page of it, but for the page itself and the rows between two of a sample.
const heldRows = 8192

// A read of a list: it calls yield with each row, the same ones each time, and returns the sum of their counts.
type listRead func(yield func(row Row)) (kvstore.Counts, error)

// Returns the rows of page in the list read gives, ordered by orders, which tell any two rows apart, with the number of
// all the rows and the sum of their counts.
func pageRows(read listRead, orders []Order, page Page) (rows []Row, count int, total kvstore.Counts, err error) {
	if page.Offset+page.Limit > heldRows/2 {
		return farRows(read, orders, page, heldRows)
	}

	first := firstRows{limit: page.Offset + page.Limit, orders: orders}

	total, err = read(func(row Row) {
		count++

		first.add(row)
	})
	if err != nil {
		return nil, 0, kvstore.Counts{}, err
	}

	rows = first.sorted()

	return slices.Clone(rows[min(page.Offset, len(rows)):]), count, total, nil
}

// Returns what pageRows does without holding every row before the page. A first read takes a sample of at most sampled
// rows, which is enough for a list with no more or a page past the end. If not, a second counts the rows between each
// two of the sample, which tells the last one before the page, and a third holds only the rows from there to the end of
// the page.
func farRows(
	read listRead, orders []Order, page Page, sampled int,
) (rows []Row, count int, total kvstore.Counts, err error) {
	sample := rowSample{limit: sampled}

	total, err = read(sample.add)
	if err != nil {
		return nil, 0, kvstore.Counts{}, err
	}

	if page.Offset >= sample.count {
		return nil, sample.count, total, nil
	}

	compare := func(left, right Row) int { return compareRows(left, right, orders) }
	slices.SortFunc(sample.rows, compare)

	if len(sample.rows) == sample.count {
		end := min(page.Offset+page.Limit, sample.count)

		return slices.Clone(sample.rows[page.Offset:end]), sample.count, total, nil
	}

	// The number of rows up to each one of the sample from the one before, and after the last.
	between := make([]int, len(sample.rows)+1)

	if _, err = read(func(row Row) {
		place, _ := slices.BinarySearchFunc(sample.rows, row, compare)
		between[place]++
	}); err != nil {
		return nil, 0, kvstore.Counts{}, err
	}

	place, skipped := 0, page.Offset
	for skipped >= between[place] {
		skipped -= between[place]
		place++
	}

	first := firstRows{limit: skipped + page.Limit, orders: orders}

	if _, err = read(func(row Row) {
		if place == 0 || compare(row, sample.rows[place-1]) > 0 {
			first.add(row)
		}
	}); err != nil {
		return nil, 0, kvstore.Counts{}, err
	}

	return slices.Clone(first.sorted()[skipped:]), sample.count, total, nil
}

// A random sample of the rows added, limit at most, each as likely to be in it.
type rowSample struct {
	count int // of the rows added
	limit int
	rows  []Row
}

// Adds a row, which takes the place of another once the sample is full, or is left out.
func (s *rowSample) add(row Row) {
	s.count++

	if len(s.rows) < s.limit {
		s.rows = append(s.rows, row)
	} else if place := rand.IntN(s.count); place < s.limit {
		s.rows[place] = row
	}
}
