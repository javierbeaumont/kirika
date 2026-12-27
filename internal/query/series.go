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

// The layout of a store's hourly time points.
const hourLayout = "2006010215"

var errBadPoint = errors.New("query: bad time point")

// Returns the counters of each hour of the day of host under filter, added up over the days of period. An hour still to
// come at moment is nil unless it counts something.
func hours(store Store, host string, period Period, filter Filter, moment Moment) ([24]*TimeCounters, error) {
	points, err := store.Series(host, kvstore.Hours, period.String(), kvstore.Filter(filter))
	if err != nil {
		return [24]*TimeCounters{}, err
	}

	var sums [24]kvstore.Counts

	for _, point := range points {
		date, err := time.Parse(hourLayout, point.At)
		if err != nil || len(point.At) != len(hourLayout) { // Parse takes an hour of one digit too
			return [24]*TimeCounters{}, fmt.Errorf("%w: %q, want YYYYMMDDHH", errBadPoint, point.At)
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
