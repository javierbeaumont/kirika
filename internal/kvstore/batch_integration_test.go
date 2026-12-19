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

// Applies events in one batch with the default options, flushes it and returns the days it changed.
func flush(t *testing.T, db *DB, events ...logparse.Event) Changes {
	t.Helper()

	batch := db.NewBatch(DefaultOptions())
	for _, event := range events {
		batch.Apply(event)
	}

	_, changed, err := db.Flush(batch)
	if err != nil {
		t.Fatalf("flush: %v", err)
	}

	return changed
}

// Returns the YYYY-MM-DD day of when.
func day(when time.Time) string {
	return when.Format("2006-01-02")
}

// A flush changes the days of its lines in the store's zone, by host as the store keeps it; a line that counts nothing
// changes no day.
func TestFlushChanged(t *testing.T) {
	db := openStoreIn(t, "Pacific/Kiritimati") // UTC+14

	got := flush(t, db, page("H.Example", "/", 200, 1, base.Add(-time.Hour)), page("q", "/", 200, 1, at(2, 0)),
		page("z", "/", 206, 0, at(3, 0)))
	if want := (Changes{"h.example": {day(base): true}, "q": {day(at(2, 0)): true}}); !reflect.DeepEqual(got, want) {
		t.Errorf("changed %v, want %v", got, want)
	}
}

// A flush that ends a visit changes the day of the visit's latest page too, and leaves that day out of the batch's next
// flush.
func TestFlushChangedExit(t *testing.T) {
	db := openStore(t)
	latest := at(1, 23).Add(30 * time.Minute)
	flush(t, db, from(ip(0), page("h", "/", 200, 1, latest)))

	batch := db.NewBatch(DefaultOptions())

	for _, step := range []struct {
		event logparse.Event
		want  Changes
	}{
		{from(ip(1), page("h", "/", 200, 1, at(2, 1))), Changes{"h": {day(latest): true, day(at(2, 1)): true}}},
		{page("q", "/", 200, 1, at(5, 0)), Changes{"q": {day(at(5, 0)): true}}},
	} {
		batch.Apply(step.event)

		_, got, err := db.Flush(batch)
		if err != nil {
			t.Fatalf("flush: %v", err)
		}

		if !reflect.DeepEqual(got, step.want) {
			t.Errorf("changed by the flush of %s %v, want %v", step.event.Host, got, step.want)
		}

		if len(batch.ended) != 0 {
			t.Errorf("the batch keeps the days its flush of %s ended: %v", step.event.Host, batch.ended)
		}
	}
}

// A flush of log states alone changes no day.
func TestFlushChangedState(t *testing.T) {
	db := openStore(t)
	batch := db.NewBatch(DefaultOptions())
	batch.SetState("/a.log", LogState{Offset: 1})

	if _, changed, err := db.Flush(batch); changed != nil || err != nil {
		t.Errorf("Flush of a log state = %v, %v; want nil, nil", changed, err)
	}
}

// A flush retried after a failure does not change the day of the latest page of a visit the failed one ended, once a
// page applied since keeps that visit open.
func TestFlushChangedRetried(t *testing.T) {
	db := openStore(t)
	latest := at(1, 23).Add(30 * time.Minute)
	flush(t, db, from(ip(0), page("h", "/", 200, 1, latest)))

	dayKey := timeKey(tagDay, "h", at(2, 0).Format("20060102"))
	putRaw(t, db, bktAgg, dayKey, []byte{0})

	batch := db.NewBatch(DefaultOptions())
	batch.Apply(from(ip(1), page("h", "/", 200, 1, at(2, 1))))

	if _, changed, err := db.Flush(batch); !errors.Is(err, errBadValue) || changed != nil {
		t.Fatalf("Flush = %v, %v; want nil, errBadValue", changed, err)
	}

	batch.Apply(from(ip(0), page("h", "/", 200, 1, at(2, 0).Add(20*time.Minute))))
	putRaw(t, db, bktAgg, dayKey, encodeTally(tally{{0, Counts{}}}))

	_, got, err := db.Flush(batch)
	if err != nil {
		t.Fatalf("Flush after the repair: %v", err)
	}

	if want := (Changes{"h": {day(at(2, 0)): true}}); !reflect.DeepEqual(got, want) {
		t.Errorf("changed %v, want %v", got, want)
	}
}

// Returns c with v visits.
func withVisits(c Counts, v int64) Counts {
	c.Visits = v

	return c
}

// Bandwidth is capped at math.MaxInt64 across flushes.
func TestFlushBandwidthCapped(t *testing.T) {
	db := openStore(t)
	event := page("h", "/", 200, math.MaxInt64, base)
	flush(t, db, event)
	flush(t, db, event)

	got := totals(t, db, "h", "2000", Filter{})
	if got.HitBandwidth != math.MaxInt64 || got.PageBandwidth != math.MaxInt64 {
		t.Errorf("bandwidth = %d, %d of pages; want math.MaxInt64 for both", got.HitBandwidth, got.PageBandwidth)
	}
}

// A flush adds to the stored counters and empties the batch: flushed again, it adds nothing. A client's page in each of
// two flushes makes one visit.
func TestFlushAdds(t *testing.T) {
	db := openStore(t)
	event := from(ip(0), page("h", "/", 200, 3, base))

	batch := db.NewBatch(DefaultOptions())
	batch.Apply(event)
	batch.SetState("/a.log", LogState{Offset: 1})

	for range 2 {
		if _, _, err := db.Flush(batch); err != nil {
			t.Fatalf("flush: %v", err)
		}

		if len(batch.counted) != 0 || len(batch.uniques) != 0 || len(batch.events) != 0 || len(batch.state) != 0 {
			t.Fatalf("the batch keeps %d counters, clients of %d sketches, %d pages and %d log states after a flush",
				len(batch.counted), len(batch.uniques), len(batch.events), len(batch.state))
		}

		if !batch.newestPage.IsZero() || len(batch.clientPages) != 0 {
			t.Fatalf("the batch keeps its newest page %v and the pages of %d years after a flush", batch.newestPage,
				len(batch.clientPages))
		}
	}

	flush(t, db, event)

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

// A flush onto a corrupt stored value fails, tells no page of a closed year and no change, and writes nothing of the
// batch: no counter, client or log state.
func TestFlushCorrupt(t *testing.T) {
	db := corruptStore(t)

	closedYearPages, changed, err := db.Flush(batchOnBad(db))
	if !errors.Is(err, errBadValue) {
		t.Fatalf("Flush: err = %v, want errBadValue", err)
	}

	if closedYearPages != 0 || changed != nil {
		t.Errorf("the failed flush tells %d pages of a closed year and changes %v, want 0 and nil", closedYearPages,
			changed)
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

	if _, _, err := db.Flush(batch); !errors.Is(err, errBadValue) {
		t.Fatalf("Flush: err = %v, want errBadValue", err)
	}

	repaired := encodeTally(tally{{0, Counts{}}})
	putRaw(t, db, bktAgg, timeKey(tagDay, "bad", base.Format("20060102")), repaired)
	putRaw(t, db, bktAgg, dimKey(tagURL, "bad", base.Format("200601"), "/"), repaired)

	if _, _, err := db.Flush(batch); err != nil {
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
func TestFlushDaylightSaving(t *testing.T) {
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
