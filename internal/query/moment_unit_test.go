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
	"testing"
	"time"
)

// MomentOf takes the day and the hour of the zone, even on another day than UTC's.
func TestMomentOf(t *testing.T) {
	for _, tc := range []struct {
		now       time.Time
		eastOfUTC time.Duration
		want      Moment
	}{
		{base, 0, Moment{Hour: 0, Today: dayOf(base)}},
		{base.Add(90 * time.Minute), time.Hour, Moment{Hour: 2, Today: dayOf(base)}},
		{base.Add(-30 * time.Minute), time.Hour, Moment{Hour: 0, Today: dayOf(base)}},
		{base.Add(30 * time.Minute), -time.Hour, Moment{Hour: 23, Today: dayOf(base.AddDate(0, 0, -1))}},
	} {
		zone := time.FixedZone("", int(tc.eastOfUTC/time.Second))

		if got := MomentOf(tc.now, zone); got != tc.want {
			t.Errorf("MomentOf(%v) %v east of UTC = %+v, want %+v", tc.now, tc.eastOfUTC, got, tc.want)
		}
	}
}

// An hour is still to come when the period starts after today, or starts today and the hour is after the moment's.
func TestMomentBefore(t *testing.T) {
	later := base.AddDate(0, 0, 14)

	for _, tc := range []struct {
		today  time.Time
		period Period
		hour   int
		want   bool
	}{
		{base, dayOf(base), 9, false},
		{base, dayOf(base), 10, false},
		{base, dayOf(base), 11, true},
		{base, monthOf(base), 10, false},
		{base, monthOf(base), 11, true},
		{base, yearOf(base), 10, false},
		{base, yearOf(base), 11, true},
		{base, dayOf(base.AddDate(0, 0, 1)), 0, true},
		{base, dayOf(base.AddDate(0, 0, -1)), 23, false},
		{base, monthOf(base.AddDate(0, 1, 0)), 0, true},
		{base, monthOf(base.AddDate(0, -1, 0)), 23, false},
		{base, yearOf(base.AddDate(1, 0, 0)), 0, true},
		{base, yearOf(base.AddDate(-1, 0, 0)), 23, false},
		{later, dayOf(later), 11, true},
		{later, monthOf(base), 23, false},
		{later, yearOf(base), 23, false},
	} {
		moment := Moment{Hour: 10, Today: dayOf(tc.today)}

		if got := moment.before(tc.period, tc.hour); got != tc.want {
			t.Errorf("%+v before the hour %d of %v = %t, want %t", moment, tc.hour, tc.period, got, tc.want)
		}
	}
}
