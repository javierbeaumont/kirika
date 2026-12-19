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

import "strings"

// Changes are the days a flush changed, YYYY-MM-DD in the store's zone, by host as the store keeps it.
type Changes map[string]map[string]bool

// Add adds the days of other to c, which must not be nil.
func (c Changes) Add(other Changes) {
	for host, days := range other {
		for day := range days {
			c.add(host, day)
		}
	}
}

// Touch reports whether c holds a day of period on host, or on any host when host is "". A period is YYYY, YYYY-MM or
// YYYY-MM-DD, as the reads take it, or "" for every day; Touch does not check it.
func (c Changes) Touch(host, period string) bool {
	if host != "" {
		return touch(c[hostKey(host)], period)
	}

	for _, days := range c {
		if touch(days, period) {
			return true
		}
	}

	return false
}

// Adds a day of host.
func (c Changes) add(host, day string) {
	if c[host] == nil {
		c[host] = map[string]bool{}
	}

	c[host][day] = true
}

// Reports whether one of the YYYY-MM-DD days is in period, which each day of it starts with.
func touch(days map[string]bool, period string) bool {
	for day := range days {
		if strings.HasPrefix(day, period) {
			return true
		}
	}

	return false
}
