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
	"math"
	"strconv"
	"strings"
)

// MaxRows is the highest limit a request can name.
const MaxRows = 1000

// The highest offset a page keeps, past the end of any list, so that an offset plus a limit holds in an int.
const maxOffset = math.MaxInt - MaxRows

// Page is the part of a list an answer carries: at most Limit rows, from the one at Offset.
type Page struct {
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

// ParsePage returns the page that offset and limit name in decimal digits alone: an offset from 0, which "" leaves at
// the first row, and a limit from 1 to MaxRows, which "" leaves at rows. An offset is capped at math.MaxInt - MaxRows.
// Rows outside 1 to MaxRows are an error of the caller's.
func ParsePage(offset, limit string, rows int) (Page, error) {
	if err := checkRows(rows); err != nil {
		return Page{}, err
	}

	page := Page{Limit: rows}

	if offset != "" {
		number, err := strconv.ParseUint(offset, 10, 64)
		if err != nil && strings.Trim(offset, "0123456789") != "" {
			return Page{}, fmt.Errorf("%w: offset %s, want digits alone, from 0", ErrBadParameter, echoed(offset))
		}

		page.Offset = int(min(number, maxOffset))
	}

	if limit != "" {
		number, err := strconv.ParseUint(limit, 10, 64)
		if err != nil || number < 1 || number > MaxRows {
			return Page{}, fmt.Errorf("%w: limit %s, want digits alone, from 1 to %d", ErrBadParameter, echoed(limit),
				MaxRows)
		}

		page.Limit = int(number)
	}

	return page, nil
}

// Returns an error for a number of rows outside 1 to MaxRows.
func checkRows(rows int) error {
	if rows < 1 || rows > MaxRows {
		return fmt.Errorf("query: rows %d, want 1 to %d", rows, MaxRows)
	}

	return nil
}
