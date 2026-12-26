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
	"math"
	"strconv"
	"strings"
	"testing"
)

// ParsePage reads an offset from 0 and a limit from 1 to 1000, takes the first row and the rows given for no text, and
// caps an offset at math.MaxInt - 1000.
func TestParsePage(t *testing.T) {
	highest := strconv.Itoa(math.MaxInt - 1000)

	for _, tc := range []struct {
		offset, limit string
		rows          int
		want          Page
	}{
		{"", "", 25, Page{Limit: 25}},
		{"", "", 1, Page{Limit: 1}},
		{"", "", 1000, Page{Limit: 1000}},
		{"0", "1", 25, Page{Limit: 1}},
		{"007", "050", 25, Page{Limit: 50, Offset: 7}},
		{"7", "", 10, Page{Limit: 10, Offset: 7}},
		{"", "50", 25, Page{Limit: 50}},
		{highest, "1000", 25, Page{Limit: 1000, Offset: math.MaxInt - 1000}},
		{strconv.Itoa(math.MaxInt - 999), "", 25, Page{Limit: 25, Offset: math.MaxInt - 1000}},
		{strconv.Itoa(math.MaxInt), "", 25, Page{Limit: 25, Offset: math.MaxInt - 1000}},
		{strconv.FormatUint(math.MaxUint64, 10), "", 25, Page{Limit: 25, Offset: math.MaxInt - 1000}},
		{strings.Repeat("9", 40), "", 25, Page{Limit: 25, Offset: math.MaxInt - 1000}},
	} {
		got, err := ParsePage(tc.offset, tc.limit, tc.rows)
		if err != nil || got != tc.want {
			t.Errorf("ParsePage(%q, %q, %d) = %+v, %v, want %+v", tc.offset, tc.limit, tc.rows, got, err, tc.want)
		}
	}
}

// ParsePage refuses what is not decimal digits alone and a limit outside 1 to 1000, and says what the parameter can be;
// with both refused, it names the offset.
func TestParsePageRefuses(t *testing.T) {
	const (
		badLimit  = "query: bad parameter: limit %s, want digits alone, from 1 to 1000"
		badOffset = "query: bad parameter: offset %s, want digits alone, from 0"
	)

	for _, tc := range []struct {
		offset, limit string
		says          string
	}{
		{"-1", "", badOffset},
		{"-0", "", badOffset},
		{"+1", "", badOffset},
		{"x", "", badOffset},
		{"1.5", "", badOffset},
		{" 1", "", badOffset},
		{"1 ", "", badOffset},
		{"1e3", "", badOffset},
		{"0x1", "", badOffset},
		{"1_0", "", badOffset},
		{strings.Repeat("9", 40) + "x", "", badOffset},
		{"x" + strings.Repeat("9", 40), "", badOffset},
		{"", "0", badLimit},
		{"", "-1", badLimit},
		{"", "+1", badLimit},
		{"", "1001", badLimit},
		{"", "x", badLimit},
		{"", "1.5", badLimit},
		{"", "0x1", badLimit},
		{"", strings.Repeat("9", 40), badLimit},
		{"7", "x", badLimit},
		{"x", "y", badOffset},
	} {
		want := fmt.Sprintf(tc.says, echoed(tc.limit))
		if tc.says == badOffset {
			want = fmt.Sprintf(tc.says, echoed(tc.offset))
		}

		got, err := ParsePage(tc.offset, tc.limit, 25)
		if !errors.Is(err, ErrBadParameter) || err.Error() != want || got != (Page{}) {
			t.Errorf("ParsePage(%q, %q, 25) = %+v, %v, want the zero page, %s", tc.offset, tc.limit, got, err, want)
		}
	}
}

// ParsePage refuses rows outside 1 to 1000 with an error other than ErrBadParameter.
func TestParsePageRefusesRows(t *testing.T) {
	for _, rows := range []int{math.MinInt, -1, 0, 1001, math.MaxInt} {
		want := fmt.Sprintf("query: rows %d, want 1 to 1000", rows)

		got, err := ParsePage("", "", rows)
		if err == nil || errors.Is(err, ErrBadParameter) || err.Error() != want || got != (Page{}) {
			t.Errorf("ParsePage(\"\", \"\", %d) = %+v, %v, want the zero page, %s", rows, got, err, want)
		}
	}
}

// A page in JSON is an object of its limit and its offset.
func TestPageJSON(t *testing.T) {
	got, err := json.Marshal(Page{Limit: 25, Offset: 7})
	if want := `{"limit":25,"offset":7}`; err != nil || string(got) != want {
		t.Errorf("JSON %s, %v, want %s", got, err, want)
	}
}
