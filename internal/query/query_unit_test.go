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

import "testing"

// An echoed value is quoted, and cut after 32 bytes with an ellipsis outside the quotes.
func TestEchoed(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  string
	}{
		{"", `""`},
		{"x\x00", `"x\x00"`},
		{"0123456789abcdefghijklmnopqrstuv", `"0123456789abcdefghijklmnopqrstuv"`},
		{"0123456789abcdefghijklmnopqrstuvw", `"0123456789abcdefghijklmnopqrstuv"...`},
	} {
		if got := echoed(tc.value); got != tc.want {
			t.Errorf("echoed(%q) = %s, want %s", tc.value, got, tc.want)
		}
	}
}
