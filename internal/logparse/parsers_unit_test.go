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

package logparse

import (
	"reflect"
	"testing"
)

// Each name returns its own parser. Any other name is an error, the names in upper case included.
func TestByName(t *testing.T) {
	for name, want := range map[string]Parser{
		"caddy-json":     ParseCaddyJSON,
		"ncsa":           ParseNCSA,
		"vhost-combined": ParseVHostCombined,
	} {
		got, err := ByName(name)
		if err != nil || reflect.ValueOf(got).Pointer() != reflect.ValueOf(want).Pointer() {
			t.Errorf("ByName(%q) = %p, %v; want %p", name, got, err, want)
		}
	}

	for _, name := range []string{"", "CADDY-JSON", "NCSA", "unknown"} {
		if _, err := ByName(name); err == nil {
			t.Errorf("ByName(%q): want error, got nil", name)
		}
	}
}
