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

import "time"

// Moment is a day and an hour in the store's zone.
type Moment struct {
	Hour  int
	Today Period
}

// MomentOf returns the moment of now in zone.
func MomentOf(now time.Time, zone *time.Location) Moment {
	return Moment{Hour: now.In(zone).Hour(), Today: Today(now, zone)}
}

// Reports whether hour of the first day of period is still to come at m.
func (m Moment) before(period Period, hour int) bool {
	start, today := period.start(), m.Today.start()

	return start.After(today) || start.Equal(today) && hour > m.Hour
}
