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

package query

import (
	"fmt"
	"runtime"
	"slices"
	"testing"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// Returns a read of count rows in key order, pages and files by turns.
func alternating(count int) listRead {
	pages := []int64{1, 0}
	rows := make([]Row, count)

	for place := range rows {
		rows[place] = Row{Key: fmt.Sprintf("/%07d", place), Hits: 1, Pages: &pages[place%2]}
	}

	return func(yield func(row Row)) (kvstore.Counts, error) {
		for _, row := range rows {
			yield(row)
		}

		return kvstore.Counts{Hits: int64(count)}, nil
	}
}

// The rows of any page are those a sort of the whole list puts there, near its start or far from it, and none past its
// end. The number of rows and the sum are the whole list's.
func TestPageRows(t *testing.T) {
	const count = 20000

	read := alternating(count)

	for _, orders := range [][]Order{
		{{Key, Ascending}},
		{{Key, Descending}},
		{{Pages, Ascending}, {Key, Ascending}},
		{{Pages, Descending}, {Key, Ascending}},
	} {
		var sorted []Row

		if _, err := read(func(row Row) { sorted = append(sorted, row) }); err != nil {
			t.Fatal(err)
		}

		slices.SortFunc(sorted, func(left, right Row) int { return compareRows(left, right, orders) })

		for _, page := range []Page{
			{Limit: 1},
			{Limit: 1000},
			{Limit: 3, Offset: 7},
			{Limit: 96, Offset: 4000},
			{Limit: 97, Offset: 4000},
			{Limit: 1, Offset: 4096},
			{Limit: 1000, Offset: 9500},
			{Limit: 25, Offset: 15000},
			{Limit: 25, Offset: count - 25},
			{Limit: 25, Offset: count - 24},
			{Limit: 25, Offset: count - 1},
			{Limit: 25, Offset: count},
			{Limit: 1000, Offset: maxOffset},
		} {
			start := min(page.Offset, count)
			want := sorted[start:min(start+page.Limit, count)]

			rows, counted, total, err := pageRows(read, orders, page)
			if err != nil || !slices.Equal(rows, want) || counted != count || total.Hits != count {
				t.Errorf("%+v by %v has %d rows, %v, of %d and %d hits, want the sorted list's %d, of %d and %[8]d",
					page, orders, len(rows), err, counted, total.Hits, len(want), count)
			}
		}
	}
}

// The sample finds the same page whichever rows it takes, few or all of them.
func TestFarRows(t *testing.T) {
	const count = 7

	orders := []Order{{Pages, Descending}, {Key, Ascending}}
	keys := []string{"/0000000", "/0000002", "/0000004", "/0000006", "/0000001", "/0000003", "/0000005"}

	for sampled := 1; sampled <= count+1; sampled++ {
		for offset := range count + 2 {
			for limit := 1; limit <= 3; limit++ {
				want := keys[min(offset, count):min(offset+limit, count)]

				for range 50 {
					rows, counted, total, err := farRows(alternating(count), orders, Page{limit, offset}, sampled)

					var got []string
					for _, row := range rows {
						got = append(got, row.Key)
					}

					if err != nil || !slices.Equal(got, want) || counted != count || total.Hits != count {
						t.Fatalf("%d rows at %d by a sample of %d are %v, %v, of %d and %d hits, want %v of %d", limit,
							offset, sampled, got, err, counted, total.Hits, want, count)
					}
				}
			}
		}
	}
}

// A page past the end of a short list has no rows.
func TestPageRowsPastShortList(t *testing.T) {
	orders := []Order{{Key, Ascending}}

	for _, count := range []int{0, 1, 5} {
		for _, offset := range []int{5, 5000} {
			rows, counted, _, err := pageRows(alternating(count), orders, Page{Limit: 2, Offset: offset})
			if err != nil || len(rows) != 0 || counted != count {
				t.Errorf("the page at %d of %d rows has %v, %v, of %d, want none", offset, count, rows, err, counted)
			}
		}
	}
}

// Finding any page of a long list takes less than half the memory of its rows, even where pages and files alternate.
// The page holds no other row.
func TestPageRowsMemory(t *testing.T) {
	const (
		count = 200000
		most  = 5 << 20 // bytes, two fifths of what the rows alone take
	)

	read := alternating(count)
	orders := []Order{{Pages, Descending}, {Key, Ascending}}

	for _, offset := range []int{0, 4000, 5000, count / 4, count / 2, 3 * count / 4, count - 25, count} {
		var before, after runtime.MemStats

		runtime.ReadMemStats(&before)

		rows, _, _, err := pageRows(read, orders, Page{Limit: 25, Offset: offset})

		runtime.ReadMemStats(&after)

		if taken := after.TotalAlloc - before.TotalAlloc; err != nil || taken > most || cap(rows) > 50 {
			t.Errorf("the page at %d of %d rows takes %d bytes and has room for %d rows, %v, want %d and 50 at most",
				offset, count, taken, cap(rows), err, most)
		}
	}
}

// A page takes one read near the start of a list, past its end or in a list that a sample holds whole, and three
// anywhere else. A failure of any of them gives only its error. The page holds no other row.
func TestPageRowsReads(t *testing.T) {
	for _, tc := range []struct{ count, offset, reads int }{
		{9000, 0, 1},
		{9000, 4095, 1},
		{9000, 4096, 3},
		{9000, 8999, 3},
		{9000, 9000, 1},
		{8192, 5000, 1},
		{8193, 5000, 3},
	} {
		list := alternating(tc.count)

		for failing := range tc.reads + 1 {
			done := 0
			read := func(yield func(row Row)) (kvstore.Counts, error) {
				total, err := list(yield)
				if done == failing {
					err = errStore
				}

				done++

				return total, err
			}

			rows, count, total, err := pageRows(read, []Order{{Key, Ascending}}, Page{Limit: 1, Offset: tc.offset})

			if failing == tc.reads {
				if err != nil || done != tc.reads || cap(rows) > 2 {
					t.Errorf("the page at %d of %d rows takes %d reads and has room for %d rows, %v, want %d and 2",
						tc.offset, tc.count, done, cap(rows), err, tc.reads)
				}
			} else if err != errStore || rows != nil || count != 0 || total != (kvstore.Counts{}) {
				t.Errorf("the page at %d of %d rows whose read %d fails = %v, %d, %+v, %v, want only %v", tc.offset,
					tc.count, failing+1, rows, count, total, err, errStore)
			}
		}
	}
}

// A sample keeps every row up to its limit and never more, and each row is as likely to be in it.
func TestRowSample(t *testing.T) {
	const (
		count = 4
		tries = 10000
	)

	for limit := 1; limit <= count+1; limit++ {
		kept := map[string]int{}

		for range tries {
			sample := rowSample{limit: limit}
			for place := range count {
				sample.add(Row{Key: fmt.Sprint(place)})
			}

			if len(sample.rows) != min(limit, count) || sample.count != count {
				t.Fatalf("a sample of %d of %d rows has %d of %d", limit, count, len(sample.rows), sample.count)
			}

			for _, row := range sample.rows {
				kept[row.Key]++
			}
		}

		want := tries * min(limit, count) / count
		for place := range count {
			// 350 is at least seven standard deviations.
			if got := kept[fmt.Sprint(place)]; got < want-350 || got > want+350 {
				t.Errorf("row %d is in %d of %d samples of %d of %d rows, want about %d", place, got, tries, limit,
					count, want)
			}
		}
	}
}
