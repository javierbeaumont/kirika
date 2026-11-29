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

//go:build integration

package kvstore

import (
	"errors"
	"math"
	"reflect"
	"testing"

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

// A flush adds to the stored counters and empties the batch.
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
	flush(t, db)

	if got, want := totals(t, db, "h", "2000", Filter{}), withVisits(pageCounts(2, 6), 1); got != want {
		t.Errorf("Totals = %+v, want %+v", got, want)
	}
}

// A corrupt stored value fails every read of it, and a flush onto it writes nothing and keeps the batch.
func TestCorruptValue(t *testing.T) {
	db := openStore(t)
	putRaw(t, db, bktAgg, timeKey(tagDay, "bad", base.Format("20060102")), []byte{0})
	putRaw(t, db, bktAgg, dimKey(tagURL, "bad", base.Format("200601"), "/"), []byte{0})
	putRaw(t, db, bktAgg, dimKey(tagURL, "first", base.Format("200601"), "/"), []byte{0})

	for _, readable := range []string{"+", ","} {
		key := dimKey(tagURL, "bad", base.Format("200601"), readable)
		putRaw(t, db, bktAgg, key, encodeTally(tally{{0, Counts{Hits: 1}}}))
	}

	err := db.View(func(snapshot *Snapshot) error {
		if _, err := snapshot.Totals("bad", "2000", Filter{}); !errors.Is(err, errBadValue) {
			t.Errorf("Totals: err = %v, want errBadValue", err)
		}

		if _, err := snapshot.Series("bad", Days, "2000", Filter{}); !errors.Is(err, errBadValue) {
			t.Errorf("Series: err = %v, want errBadValue", err)
		}

		var yielded []string

		err := snapshot.Breakdown("bad", "2000", Filter{}, func(value string, _ []Counts) {
			yielded = append(yielded, value)
		}, URLs)
		if !errors.Is(err, errBadValue) || !reflect.DeepEqual(yielded, []string{"+"}) {
			t.Errorf("Breakdown: err = %v after %q, want errBadValue after the first value", err, yielded)
		}

		err = snapshot.Breakdown("first", "2000", Filter{}, func(string, []Counts) {
			t.Error("Breakdown of a month whose first value is corrupt called yield")
		}, URLs)
		if !errors.Is(err, errBadValue) {
			t.Errorf("Breakdown of a month whose first value is corrupt: err = %v, want errBadValue", err)
		}

		return nil
	})
	if err != nil {
		t.Errorf("View: %v", err)
	}

	batch := db.NewBatch(DefaultOptions())
	batch.Apply(from(ip(0), page("good", "/", 200, 1, base)))
	batch.Apply(page("bad", "/", 200, 1, base))
	batch.SetState("/a.log", LogState{Offset: 1})

	if _, err := db.Flush(batch); !errors.Is(err, errBadValue) {
		t.Fatalf("Flush: err = %v, want errBadValue", err)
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
