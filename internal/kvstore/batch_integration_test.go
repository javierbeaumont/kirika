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

//go:build integration

package kvstore

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/logparse"
)

// Applies evs in one batch with the default options and flushes it.
func flush(t *testing.T, db *DB, evs ...logparse.Event) {
	t.Helper()

	b := db.NewBatch(DefaultOptions())
	for _, ev := range evs {
		b.Apply(ev)
	}

	if _, err := db.Flush(b); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// Returns c with v visits.
func withVisits(c Counts, v int64) Counts {
	c.Visits = v

	return c
}

// Bandwidth is capped at math.MaxInt64 across flushes.
func TestBandwidthCappedAcrossFlushes(t *testing.T) {
	db := openStore(t)
	ev := page("h", "/", 200, math.MaxInt64, base)
	flush(t, db, ev)
	flush(t, db, ev)

	got := totals(t, db, "h", "2000", Filter{})
	if got.HitBandwidth != math.MaxInt64 || got.PageBandwidth != math.MaxInt64 {
		t.Errorf("bandwidth = %d, %d of pages; want math.MaxInt64 for both", got.HitBandwidth, got.PageBandwidth)
	}
}

// A flush adds to the stored counters and empties the batch: flushed again, it adds nothing. A client's page in each of
// two flushes makes one visit.
func TestFlushAdds(t *testing.T) {
	db := openStore(t)
	ev := from(ip(0), page("h", "/", 200, 3, base))

	b := db.NewBatch(DefaultOptions())
	b.Apply(ev)
	b.SetState("/a.log", LogState{Offset: 1})

	for range 2 {
		if _, err := db.Flush(b); err != nil {
			t.Fatalf("flush: %v", err)
		}

		if len(b.d) != 0 || len(b.uniques) != 0 || len(b.events) != 0 || len(b.state) != 0 {
			t.Fatalf("the batch keeps %d counters, clients of %d sketches, %d pages and %d log states after a flush",
				len(b.d), len(b.uniques), len(b.events), len(b.state))
		}

		if !b.newestPage.IsZero() || len(b.clientPages) != 0 {
			t.Fatalf("the batch keeps its newest page %v and the pages of %d years after a flush", b.newestPage,
				len(b.clientPages))
		}
	}

	flush(t, db, ev)

	if got, want := totals(t, db, "h", "2000", Filter{}), withVisits(pageCounts(2, 6), 1); got != want {
		t.Errorf("Totals = %+v, want %+v", got, want)
	}
}

// Returns a store with corrupt values: for the host bad, its day and a path after two readable ones; for the host
// first, the first path of its month.
func corruptStore(t *testing.T) *DB {
	t.Helper()

	db := openStore(t)
	putRaw(t, db, bktAgg, timeKey(tagDay, "bad", base.Format("20060102")), []byte{0})
	putRaw(t, db, bktAgg, dimKey(tagURL, "bad", base.Format("200601"), "/"), []byte{0})
	putRaw(t, db, bktAgg, dimKey(tagURL, "first", base.Format("200601"), "/"), []byte{0})

	for _, readable := range []string{"+", ","} {
		key := dimKey(tagURL, "bad", base.Format("200601"), readable)
		putRaw(t, db, bktAgg, key, encodeTally(tally{{0, Counts{Hits: 1}}}))
	}

	return db
}

// Returns a batch of db with a page of the host good from a client, a page of the host bad and a log state.
func batchOnBad(db *DB) *Batch {
	batch := db.NewBatch(DefaultOptions())
	batch.Apply(from(ip(0), page("good", "/", 200, 1, base)))
	batch.Apply(page("bad", "/", 200, 1, base))
	batch.SetState("/a.log", LogState{Offset: 1})

	return batch
}

// A flush onto a corrupt stored value fails, tells no page of a closed year, and writes nothing of the batch: no
// counter, client or log state.
func TestFlushCorrupt(t *testing.T) {
	db := corruptStore(t)

	closedYearPages, err := db.Flush(batchOnBad(db))
	if !errors.Is(err, errBadValue) {
		t.Fatalf("Flush: err = %v, want errBadValue", err)
	}

	if closedYearPages != 0 {
		t.Errorf("the failed flush tells %d pages of a closed year, want 0", closedYearPages)
	}

	if got := totals(t, db, "good", "2000", Filter{}); got != (Counts{}) {
		t.Errorf("Totals of good after the failed flush = %+v, want none", got)
	}

	if got := unique(t, db, "good", "2000", Filter{}); got != 0 {
		t.Errorf("unique visitors of good after the failed flush = %d, want 0", got)
	}

	if state, ok := logState(t, db, "/a.log"); ok {
		t.Errorf("log state after the failed flush = %+v, want none", state)
	}
}

// A flush that failed on a corrupt stored value keeps the batch: once the value is repaired, a flush writes its
// counters, clients and log states.
func TestFlushAfterRepair(t *testing.T) {
	db := corruptStore(t)
	batch := batchOnBad(db)

	if _, err := db.Flush(batch); !errors.Is(err, errBadValue) {
		t.Fatalf("Flush: err = %v, want errBadValue", err)
	}

	repaired := encodeTally(tally{{0, Counts{}}})
	putRaw(t, db, bktAgg, timeKey(tagDay, "bad", base.Format("20060102")), repaired)
	putRaw(t, db, bktAgg, dimKey(tagURL, "bad", base.Format("200601"), "/"), repaired)

	if _, err := db.Flush(batch); err != nil {
		t.Fatalf("Flush after the repair: %v", err)
	}

	if got := totals(t, db, "good", "2000", Filter{}).Hits; got != 1 {
		t.Errorf("hits of good after the repair = %d, want 1", got)
	}

	if got := unique(t, db, "good", "2000", Filter{}); got != 1 {
		t.Errorf("unique visitors of good after the repair = %d, want 1", got)
	}

	if got, ok := logState(t, db, "/a.log"); !ok || got != (LogState{Offset: 1}) {
		t.Errorf("log state after the repair = %+v, %v; want offset 1", got, ok)
	}
}

// What a flush stores and a read gives follows a daylight saving change: in Madrid, two hits in the hour the clock
// repeats on the last Sunday of October, and none in the hour it skips on the last Sunday of March.
func TestDaylightSavingStored(t *testing.T) {
	db := openStoreIn(t, "Europe/Madrid")

	back, forward := base.AddDate(0, 9, 28), base.AddDate(0, 2, 25)

	var events []logparse.Event
	for _, hour := range []time.Time{back, back.Add(time.Hour), forward, forward.Add(time.Hour)} {
		events = append(events, page("h", "/", 200, 1, hour.Add(30*time.Minute)))
	}

	flush(t, db, events...)

	for _, tc := range []struct {
		day   time.Time
		hours map[string]int64
	}{
		{back, map[string]int64{"02": 2}},
		{forward, map[string]int64{"01": 1, "03": 1}},
	} {
		got := map[string]int64{}
		for _, point := range series(t, db, "h", Hours, tc.day.Format("2006-01-02"), Filter{}) {
			got[point.At[len("YYYYMMDD"):]] = point.Hits
		}

		if !reflect.DeepEqual(got, tc.hours) {
			t.Errorf("hits per hour of %s = %v, want %v", tc.day.Format("January"), got, tc.hours)
		}
	}
}
