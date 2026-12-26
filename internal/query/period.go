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
	"fmt"
	"time"
)

// The layouts that name a year, a month and a day.
const (
	yearLayout  = "2006"
	monthLayout = "2006-01"
	dayLayout   = "2006-01-02"
)

// Period is a year, a month or a day in the store's zone. Month is 0 in a year, and Day in a year or a month.
type Period struct {
	Year, Month, Day int
}

// Today returns the day of now in zone.
func Today(now time.Time, zone *time.Location) Period {
	year, month, day := now.In(zone).Date()

	return Period{Year: year, Month: int(month), Day: day}
}

// ParsePeriod returns the period that text names as YYYY, YYYY-MM or YYYY-MM-DD, or the month of today for "". It
// refuses one that starts after tomorrow, as no line dated more than 24 hours ahead counts.
func ParsePeriod(text string, today Period) (Period, error) {
	if text == "" {
		return Period{Year: today.Year, Month: today.Month}, nil
	}

	period, ok := namedPeriod(text)
	if !ok {
		return Period{}, fmt.Errorf("%w: period %s, want YYYY, YYYY-MM or YYYY-MM-DD", ErrBadParameter, echoed(text))
	}

	if period.start().After(today.start().AddDate(0, 0, 1)) {
		return Period{}, fmt.Errorf("%w: period %s starts after tomorrow", ErrBadParameter, echoed(text))
	}

	return period, nil
}

// Returns the period that text names, if it names one.
func namedPeriod(text string) (period Period, ok bool) {
	if date, err := time.Parse(yearLayout, text); err == nil {
		return Period{Year: date.Year()}, true
	}

	if date, err := time.Parse(monthLayout, text); err == nil {
		return Period{Year: date.Year(), Month: int(date.Month())}, true
	}

	if date, err := time.Parse(dayLayout, text); err == nil {
		return Period{Year: date.Year(), Month: int(date.Month()), Day: date.Day()}, true
	}

	return Period{}, false
}

// Returns the first day of p, at midnight UTC.
func (p Period) start() time.Time {
	return time.Date(p.Year, time.Month(max(p.Month, 1)), max(p.Day, 1), 0, 0, 0, 0, time.UTC)
}

// String returns p as ParsePeriod reads it.
func (p Period) String() string {
	switch {
	case p.Month == 0:
		return p.start().Format(yearLayout)
	case p.Day == 0:
		return p.start().Format(monthLayout)
	default:
		return p.start().Format(dayLayout)
	}
}

// MarshalText writes p as String returns it, which JSON holds as a string.
func (p Period) MarshalText() ([]byte, error) {
	return []byte(p.String()), nil
}
