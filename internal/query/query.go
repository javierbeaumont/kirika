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

// Package query holds what a request for a report names and the shape of its answer, and reads from a store the view of
// a host or of every host, and the pages of the lists of either.
package query

import (
	"errors"
	"strconv"
)

// The most bytes of a refused value that an error repeats.
const echoedBytes = 32

// ErrBadParameter is the error of a request's parameter with a value it cannot take.
var ErrBadParameter = errors.New("query: bad parameter")

// Returns value quoted for an error, cut to its first echoedBytes and an ellipsis, as a request's value can be of any
// length.
func echoed(value string) string {
	if len(value) > echoedBytes {
		return strconv.Quote(value[:echoedBytes]) + "..."
	}

	return strconv.Quote(value)
}
