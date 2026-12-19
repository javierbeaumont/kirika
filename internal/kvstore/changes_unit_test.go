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

package kvstore

import (
	"reflect"
	"testing"
)

// Add adds each day of the other changes to those of its host, keeping the days already there.
func TestChangesAdd(t *testing.T) {
	first, second := base.Format("2006-01-02"), base.AddDate(0, 0, 1).Format("2006-01-02")
	changed := Changes{"h": {first: true}}
	changed.Add(Changes{"h": {second: true}, "q": {second: true}})

	if want := (Changes{"h": {first: true, second: true}, "q": {second: true}}); !reflect.DeepEqual(changed, want) {
		t.Errorf("changes %v, want %v", changed, want)
	}
}

// Touch finds a day of the period on the host as the store keeps it, or on any host for ""; the period "" takes any day
// of the host.
func TestChangesTouch(t *testing.T) {
	secondDay, nextYear := base.AddDate(0, 0, 1), base.AddDate(1, 0, 0)
	changed := Changes{"h": {secondDay.Format("2006-01-02"): true}, "q": {nextYear.Format("2006-01-02"): true}}

	for _, tc := range []struct {
		host, period string
		want         bool
	}{
		{"h", secondDay.Format("2006-01-02"), true},
		{"h", base.Format("2006-01-02"), false},
		{"h", base.Format("2006-01"), true},
		{"h", base.AddDate(0, 1, 0).Format("2006-01"), false},
		{"h", base.Format("2006"), true},
		{"h", nextYear.Format("2006"), false},
		{"h", "", true},
		{"H", base.Format("2006"), true},
		{"other", "", false},
		{"", base.Format("2006-01"), true},
		{"", nextYear.Format("2006"), true},
		{"", nextYear.AddDate(1, 0, 0).Format("2006"), false},
		{"", "", true},
	} {
		if got := changed.Touch(tc.host, tc.period); got != tc.want {
			t.Errorf("Touch(%q, %q) = %v, want %v", tc.host, tc.period, got, tc.want)
		}
	}

	if (Changes{}).Touch("", "") {
		t.Error("empty changes touch every period of every host")
	}
}
