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
	"strings"
	"testing"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The filters that between them hold every value, each with the names of its values.
var namedFilters = []struct {
	audience, kind, status string
	filter                 Filter
}{
	{"humans", "all", "correct", Filter{}},
	{"bots", "pages", "errors", Filter{Audience: kvstore.Bots, Kind: kvstore.PageKind, Status: kvstore.Errors}},
	{"all", "files", "all", Filter{
		Audience: kvstore.AllAudiences, Kind: kvstore.FileKind, Status: kvstore.AllStatuses,
	}},
}

// ParseFilter reads each value by its name, and takes the default view's for no name.
func TestParseFilter(t *testing.T) {
	for _, tc := range namedFilters {
		got, err := ParseFilter(tc.audience, tc.kind, tc.status)
		if err != nil || got != tc.filter {
			t.Errorf("ParseFilter(%q, %q, %q) = %+v, %v, want %+v", tc.audience, tc.kind, tc.status, got, err,
				tc.filter)
		}
	}

	for _, tc := range []struct {
		audience, kind, status string
		want                   Filter
	}{
		{"", "", "", Filter{}},
		{"bots", "", "", Filter{Audience: kvstore.Bots}},
		{"", "files", "", Filter{Kind: kvstore.FileKind}},
		{"", "", "errors", Filter{Status: kvstore.Errors}},
	} {
		got, err := ParseFilter(tc.audience, tc.kind, tc.status)
		if err != nil || got != tc.want {
			t.Errorf("ParseFilter(%q, %q, %q) = %+v, %v, want %+v", tc.audience, tc.kind, tc.status, got, err, tc.want)
		}
	}
}

// ParseFilter refuses a name that is none of its parameter's, even another parameter's or one in another case, and says
// which parameter it came in and what it can be.
func TestParseFilterRefuses(t *testing.T) {
	for _, tc := range []struct {
		audience, kind, status string
		says                   string
	}{
		{"x", "", "", "audience"},
		{"pages", "", "", "audience"},
		{"correct", "", "", "audience"},
		{"Humans", "", "", "audience"},
		{" ", "", "", "audience"},
		{"", "x", "", "kind"},
		{"", "humans", "", "kind"},
		{"", "errors", "", "kind"},
		{"", "Pages", "", "kind"},
		{"bots", "x", "", "kind"},
		{"", "", "x", "status"},
		{"", "", "bots", "status"},
		{"", "", "files", "status"},
		{"", "", "Errors", "status"},
		{"bots", "pages", "x", "status"},
		{"x", "y", "z", "audience"},
		{"", "y", "z", "kind"},
		{strings.Repeat("bots", 10), "", "", "audience"},
	} {
		refused := map[string][2]string{
			"audience": {tc.audience, "[all bots humans]"},
			"kind":     {tc.kind, "[all files pages]"},
			"status":   {tc.status, "[all correct errors]"},
		}[tc.says]
		want := fmt.Sprintf("query: bad parameter: %s %s, want one of %s", tc.says, echoed(refused[0]), refused[1])

		got, err := ParseFilter(tc.audience, tc.kind, tc.status)
		if !errors.Is(err, ErrBadParameter) || err.Error() != want || got != (Filter{}) {
			t.Errorf("ParseFilter(%q, %q, %q) = %+v, %v, want the zero filter, %s", tc.audience, tc.kind, tc.status,
				got, err, want)
		}
	}
}

// A filter in JSON is an object of the names of its values.
func TestFilterMarshalJSON(t *testing.T) {
	for _, tc := range namedFilters {
		want := `{"audience":"` + tc.audience + `","kind":"` + tc.kind + `","status":"` + tc.status + `"}`

		got, err := json.Marshal(tc.filter)
		if err != nil || string(got) != want {
			t.Errorf("JSON of %+v is %s, %v, want %s", tc.filter, got, err, want)
		}
	}
}

// A filter with a value that has no name is an error that holds the filter.
func TestFilterMarshalJSONRefuses(t *testing.T) {
	for want, filter := range map[string]Filter{
		"query: unknown filter value: {Audience:3 Kind:0 Status:0}":   {Audience: kvstore.AllAudiences + 1},
		"query: unknown filter value: {Audience:0 Kind:3 Status:0}":   {Kind: kvstore.FileKind + 1},
		"query: unknown filter value: {Audience:0 Kind:0 Status:3}":   {Status: kvstore.AllStatuses + 1},
		"query: unknown filter value: {Audience:255 Kind:0 Status:0}": {Audience: 255},
		"query: unknown filter value: {Audience:0 Kind:255 Status:0}": {Kind: 255},
		"query: unknown filter value: {Audience:0 Kind:0 Status:255}": {Status: 255},
	} {
		got, err := json.Marshal(filter)
		if !errors.Is(err, errBadFilter) || !strings.HasSuffix(err.Error(), ": "+want) {
			t.Errorf("JSON of %+v is %s, %v, want %s", filter, got, err, want)
		}
	}
}
