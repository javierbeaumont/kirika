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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The first instant of a day, a month and a year; the tests count the other dates from it.
var base = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

func dayOf(date time.Time) Period {
	return Period{Year: date.Year(), Month: int(date.Month()), Day: date.Day()}
}

func monthOf(date time.Time) Period {
	return Period{Year: date.Year(), Month: int(date.Month())}
}

func yearOf(date time.Time) Period {
	return Period{Year: date.Year()}
}

// Today is the day of the instant in the zone, one day later or earlier than in UTC.
func TestToday(t *testing.T) {
	later := base.AddDate(1, 2, 3)

	for _, tc := range []struct {
		now       time.Time
		eastOfUTC time.Duration
		want      Period
	}{
		{base.Add(-time.Hour), time.Hour, dayOf(base)},
		{later, -time.Hour, dayOf(later.AddDate(0, 0, -1))},
	} {
		zone := time.FixedZone("", int(tc.eastOfUTC/time.Second))

		if got := Today(tc.now, zone); got != tc.want {
			t.Errorf("Today(%v) %v east of UTC = %v, want %v", tc.now, tc.eastOfUTC, got, tc.want)
		}
	}
}

// ParsePeriod reads a year, a month or a day, and takes the month of today for no text. It reads a period that starts
// tomorrow.
func TestParsePeriod(t *testing.T) {
	tomorrow, later, lastYear := base.AddDate(0, 0, 1), base.AddDate(1, 2, 3), base.AddDate(-1, 0, 0)
	nextMonth, monthBefore, dayBefore := base.AddDate(0, 1, 0), later.AddDate(0, -1, 0), later.AddDate(0, 0, -1)

	for _, tc := range []struct {
		today time.Time
		text  string
		want  Period
	}{
		{base, "", monthOf(base)},
		{later, "", monthOf(later)},
		{base, "2000", yearOf(base)},
		{base, "2000-01", monthOf(base)},
		{base, "2000-01-01", dayOf(base)},
		{base, "0000", Period{}},
		{base, "0001", Period{Year: 1}},
		{base, lastYear.Format(yearLayout), yearOf(lastYear)},
		{later, monthBefore.Format(monthLayout), monthOf(monthBefore)},
		{later, dayBefore.Format(dayLayout), dayOf(dayBefore)},
		{later, later.Format(dayLayout), dayOf(later)},
		{base, tomorrow.Format(dayLayout), dayOf(tomorrow)},
		{nextMonth.AddDate(0, 0, -1), nextMonth.Format(monthLayout), monthOf(nextMonth)},
		{base.AddDate(0, 0, -1), "2000", yearOf(base)},
	} {
		got, err := ParsePeriod(tc.text, dayOf(tc.today))
		if err != nil || got != tc.want {
			t.Errorf("ParsePeriod(%q) on %v = %#v, %v, want %#v", tc.text, dayOf(tc.today), got, err, tc.want)
		}
	}
}

// ParsePeriod refuses a text that names no year, month or day, and a period that starts after tomorrow, and says which
// of the two.
func TestParsePeriodRefuses(t *testing.T) {
	const (
		badText = "query: bad parameter: period %s, want YYYY, YYYY-MM or YYYY-MM-DD"
		tooLate = "query: bad parameter: period %s starts after tomorrow"
	)

	nextMonth, nextYear := base.AddDate(0, 1, 0), base.AddDate(1, 0, 0)

	for _, tc := range []struct {
		today time.Time
		text  string
		says  string
	}{
		{base, "x", badText},
		{base, "200", badText},
		{base, "20000", badText},
		{base, "2000-", badText},
		{base, "2000-1", badText},
		{base, "2000-13", badText},
		{base, "2000/01", badText},
		{base, "2000-01-", badText},
		{base, "2000-01-1", badText},
		{base, "2000-01-32", badText},
		{base, "0001-02-30", badText},
		{base, "2000-01-01T00", badText},
		{base, " 2000", badText},
		{base, "2000 ", badText},
		{base, strings.Repeat("2000", 10), badText},
		{base, base.AddDate(0, 0, 2).Format(dayLayout), tooLate},
		{base, nextMonth.Format(monthLayout), tooLate},
		{nextMonth.AddDate(0, 0, -2), nextMonth.Format(monthLayout), tooLate},
		{base, nextYear.Format(yearLayout), tooLate},
		{nextYear.AddDate(0, 0, -2), nextYear.Format(yearLayout), tooLate},
	} {
		want := fmt.Sprintf(tc.says, echoed(tc.text))

		got, err := ParsePeriod(tc.text, dayOf(tc.today))
		if !errors.Is(err, ErrBadParameter) || err.Error() != want || got != (Period{}) {
			t.Errorf("ParsePeriod(%q) on %v = %#v, %v, want the zero period, %s", tc.text, dayOf(tc.today), got, err,
				want)
		}
	}
}

// String writes a year in four digits, and a month and a day in two each, only as far as the period goes.
func TestPeriodString(t *testing.T) {
	for _, tc := range []struct {
		period Period
		want   string
	}{
		{yearOf(base), "2000"},
		{monthOf(base), "2000-01"},
		{dayOf(base), "2000-01-01"},
		{Period{Year: 1}, "0001"},
		{Period{Year: 1, Month: 2}, "0001-02"},
		{Period{Year: 1, Month: 2, Day: 3}, "0001-02-03"},
	} {
		if got := tc.period.String(); got != tc.want {
			t.Errorf("%#v as a string is %q, want %q", tc.period, got, tc.want)
		}
	}
}

// A period in JSON is the string that names it.
func TestPeriodMarshalText(t *testing.T) {
	got, err := json.Marshal(monthOf(base))
	if want := `"2000-01"`; err != nil || string(got) != want {
		t.Errorf("JSON %s, %v, want %s", got, err, want)
	}
}
