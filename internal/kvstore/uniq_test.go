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
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/axiomhq/hyperloglog"
	"github.com/javierbeaumont/kirika/internal/logparse"
)

// Returns the i-th of a range of distinct IPv4 addresses.
func ip(i int) string {
	return fmt.Sprintf("10.%d.%d.%d", i>>16&255, i>>8&255, i&255)
}

// Returns ev as made by client.
func from(client string, ev logparse.Event) logparse.Event {
	ev.ClientIP = client

	return ev
}

// Returns the page requests of host from the clients first to last-1 at t.
func visits(host string, first, last int, t time.Time) []logparse.Event {
	evs := make([]logparse.Event, 0, last-first)
	for i := first; i < last; i++ {
		evs = append(evs, from(ip(i), page(host, "/", 200, 1, t)))
	}

	return evs
}

// Returns the encoding of a sketch of n distinct IPs at precision p.
func blob(t *testing.T, p uint8, n int) []byte {
	t.Helper()

	sk, err := hyperloglog.NewSketch(p, true)
	if err != nil {
		t.Fatalf("new sketch: %v", err)
	}

	for i := range n {
		sk.Insert([]byte(ip(i)))
	}

	b, err := sk.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return b
}

// Reports whether got is within 5% of want, about three times the sketch's standard error.
func near(got uint64, want int) bool {
	return math.Abs(float64(got)-float64(want)) <= 0.05*float64(want)
}

// Returns stored values that are no sketch this build reads, by what is wrong with each.
func unreadableSketches(t *testing.T) map[string][]byte {
	t.Helper()

	dense := blob(t, hllPrecision, 20000)

	return map[string][]byte{
		"not a sketch":        []byte("not a sketch"),
		"other precision":     blob(t, 14, 100),
		"cut":                 dense[:len(dense)-1],
		"trailing byte":       append(bytes.Clone(dense), 0),
		"unknown version":     append([]byte{9}, dense[1:]...),
		"unknown sparse flag": append(append([]byte(nil), dense[:3]...), append([]byte{2}, dense[4:]...)...),
		"register too high":   append(bytes.Clone(dense[:len(dense)-1]), 64),
	}
}
