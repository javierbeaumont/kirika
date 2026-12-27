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
	"errors"
	"fmt"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The layouts of a store's daily and hourly time points.
const (
	dayPointLayout  = "20060102"
	hourPointLayout = "2006010215"
)

var errBadPoint = errors.New("query: bad time point")

// Returns the date of point, written in layout. An error names its step, such as an hour.
func pointDate(point kvstore.TimePoint, step, layout string) (time.Time, error) {
	date, err := time.Parse(layout, point.At)
	if err != nil || len(point.At) != len(layout) { // Parse takes an hour of one digit too
		return time.Time{}, fmt.Errorf("%w: %s %q", errBadPoint, step, point.At)
	}

	return date, nil
}

// Returns the counters of each day of a year or a month of host under filter. A day still to come at moment is nil
// unless it counts something.
func days(store Store, host string, period Period, filter Filter, moment Moment) ([]*TimeCounters, error) {
	points, err := store.Series(host, kvstore.Days, period.String(), kvstore.Filter(filter))
	if err != nil {
		return nil, err
	}

	first := period.start()

	end := first.AddDate(0, 1, 0)
	if period.Month == 0 {
		end = first.AddDate(1, 0, 0)
	}

	counters := make([]*TimeCounters, int(end.Sub(first)/(24*time.Hour)))

	for place := range counters {
		date := first.AddDate(0, 0, place)
		if !moment.before(Period{Year: date.Year(), Month: int(date.Month()), Day: date.Day()}, 0) {
			counters[place] = &TimeCounters{Counters: filter.counters(kvstore.Counts{})}
		}
	}

	for _, point := range points {
		date, err := pointDate(point, "day", dayPointLayout)
		if err != nil {
			return nil, err
		}

		counters[int(date.Sub(first)/(24*time.Hour))] = &TimeCounters{Counters: filter.counters(point.Counts)}
	}

	return counters, nil
}

// Returns the counters of each hour of the day of host under filter, added up over the days of period. An hour still to
// come at moment is nil unless it counts something.
func hours(store Store, host string, period Period, filter Filter, moment Moment) ([24]*TimeCounters, error) {
	points, err := store.Series(host, kvstore.Hours, period.String(), kvstore.Filter(filter))
	if err != nil {
		return [24]*TimeCounters{}, err
	}

	var sums [24]kvstore.Counts

	for _, point := range points {
		date, err := pointDate(point, "hour", hourPointLayout)
		if err != nil {
			return [24]*TimeCounters{}, err
		}

		sums[date.Hour()].Add(point.Counts)
	}

	var counters [24]*TimeCounters

	for hour, sum := range sums {
		if sum != (kvstore.Counts{}) || !moment.before(period, hour) {
			counters[hour] = &TimeCounters{Counters: filter.counters(sum)}
		}
	}

	return counters, nil
}

// Returns the counters of each month of year of host under filter. A month still to come at moment is nil unless it
// counts something.
func months(store Store, host string, year Period, filter Filter, moment Moment) ([]*TimeCounters, error) {
	counters := make([]*TimeCounters, 12)

	for place := range counters {
		month := Period{Year: year.Year, Month: place + 1}

		counts, err := store.Totals(host, month.String(), kvstore.Filter(filter))
		if err != nil {
			return nil, err
		}

		if counts == (kvstore.Counts{}) && moment.before(month, 0) {
			continue
		}

		counted, err := periodCounters(store, host, month, filter, counts)
		if err != nil {
			return nil, err
		}

		counters[place] = &counted
	}

	return counters, nil
}
