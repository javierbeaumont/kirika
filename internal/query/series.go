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

// Returns the date of point, a day or an hour as step says.
func pointDate(point kvstore.TimePoint, step kvstore.Step) (time.Time, error) {
	name, layout := "day", dayPointLayout
	if step == kvstore.Hours {
		name, layout = "hour", hourPointLayout
	}

	date, err := time.Parse(layout, point.At)
	if err != nil || len(point.At) != len(layout) { // Parse takes an hour of one digit too
		return time.Time{}, fmt.Errorf("%w: %s %q", errBadPoint, name, point.At)
	}

	return date, nil
}

// Calls yield with the date and the counters of each time point of hosts over period under filter.
func eachPoint(
	store Store, hosts []string, step kvstore.Step, period Period, filter Filter,
	yield func(date time.Time, counts kvstore.Counts),
) error {
	for _, host := range hosts {
		points, err := store.Series(host, step, period.String(), kvstore.Filter(filter))
		if err != nil {
			return err
		}

		for _, point := range points {
			date, err := pointDate(point, step)
			if err != nil {
				return err
			}

			yield(date, point.Counts)
		}
	}

	return nil
}

// Returns the counters of each day of a year or a month of hosts under filter. A day still to come at moment is nil
// unless it counts something.
func days(store Store, hosts []string, period Period, filter Filter, moment Moment) ([]*TimeCounters, error) {
	first := period.start()

	end := first.AddDate(0, 1, 0)
	if period.Month == 0 {
		end = first.AddDate(1, 0, 0)
	}

	sums := make([]kvstore.Counts, int(end.Sub(first)/(24*time.Hour)))

	if err := eachPoint(store, hosts, kvstore.Days, period, filter, func(date time.Time, counts kvstore.Counts) {
		sums[int(date.Sub(first)/(24*time.Hour))].Add(counts)
	}); err != nil {
		return nil, err
	}

	counters := make([]*TimeCounters, len(sums))

	for place, sum := range sums {
		date := first.AddDate(0, 0, place)
		day := Period{Year: date.Year(), Month: int(date.Month()), Day: date.Day()}

		if sum != (kvstore.Counts{}) || !moment.before(day, 0) {
			counters[place] = &TimeCounters{Counters: filter.counters(sum)}
		}
	}

	return counters, nil
}

// Returns the counters of each hour of the day of hosts under filter, added up over the days of period. An hour still
// to come at moment is nil unless it counts something.
func hours(store Store, hosts []string, period Period, filter Filter, moment Moment) ([24]*TimeCounters, error) {
	var sums [24]kvstore.Counts

	if err := eachPoint(store, hosts, kvstore.Hours, period, filter, func(date time.Time, counts kvstore.Counts) {
		sums[date.Hour()].Add(counts)
	}); err != nil {
		return [24]*TimeCounters{}, err
	}

	var counters [24]*TimeCounters

	for hour, sum := range sums {
		if sum != (kvstore.Counts{}) || !moment.before(period, hour) {
			counters[hour] = &TimeCounters{Counters: filter.counters(sum)}
		}
	}

	return counters, nil
}

// Returns the counters of each month of year of hosts under filter. A month still to come at moment is nil unless it
// counts something.
func months(store Store, hosts []string, year Period, filter Filter, moment Moment) ([]*TimeCounters, error) {
	counters := make([]*TimeCounters, 12)

	for place := range counters {
		month := Period{Year: year.Year, Month: place + 1}

		counts, err := totals(store, hosts, month, filter)
		if err != nil {
			return nil, err
		}

		if counts == (kvstore.Counts{}) && moment.before(month, 0) {
			continue
		}

		counted, err := periodCounters(store, hosts, month, filter, counts)
		if err != nil {
			return nil, err
		}

		counters[place] = &counted
	}

	return counters, nil
}
