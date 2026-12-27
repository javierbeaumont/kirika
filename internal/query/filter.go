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
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The names of the values of each part of a filter, each at the place of its value.
var (
	audienceNames = []string{kvstore.AllAudiences: "all", kvstore.Bots: "bots", kvstore.Humans: "humans"}
	kindNames     = []string{kvstore.AllKinds: "all", kvstore.FileKind: "files", kvstore.PageKind: "pages"}
	statusNames   = []string{kvstore.AllStatuses: "all", kvstore.Correct: "correct", kvstore.Errors: "errors"}
)

// The filter that counts every request.
var everything = Filter{Audience: kvstore.AllAudiences, Kind: kvstore.AllKinds, Status: kvstore.AllStatuses}

var errBadFilter = errors.New("query: unknown filter value")

// Filter is a store's filter, read and written by the names of its values.
type Filter kvstore.Filter

// ParseFilter returns the filter whose values audience, kind and status name. "" names the value of the default view:
// humans, all and correct. Any other name is an error.
func ParseFilter(audience, kind, status string) (Filter, error) {
	audiencePlace, err := place("audience", audience, audienceNames)
	if err != nil {
		return Filter{}, err
	}

	kindPlace, err := place("kind", kind, kindNames)
	if err != nil {
		return Filter{}, err
	}

	statusPlace, err := place("status", status, statusNames)
	if err != nil {
		return Filter{}, err
	}

	return Filter{
		Audience: kvstore.Audience(audiencePlace), Kind: kvstore.Kind(kindPlace), Status: kvstore.Status(statusPlace),
	}, nil
}

// Returns the place of name among names, the first for "". A name that is none of them is an error that says which
// parameter it came in.
func place(parameter, name string, names []string) (int, error) {
	if name == "" {
		return 0, nil
	}

	if found := slices.Index(names, name); found >= 0 {
		return found, nil
	}

	sorted := slices.Sorted(slices.Values(names))

	return 0, fmt.Errorf("%w: %s %s, want one of %v", ErrBadParameter, parameter, echoed(name), sorted)
}

// MarshalJSON writes f as an object of the names ParseFilter reads. A value with no name is an error.
func (f Filter) MarshalJSON() ([]byte, error) {
	if int(f.Audience) >= len(audienceNames) || int(f.Kind) >= len(kindNames) || int(f.Status) >= len(statusNames) {
		return nil, fmt.Errorf("%w: %+v", errBadFilter, f)
	}

	return json.Marshal(struct {
		Audience string `json:"audience"`
		Kind     string `json:"kind"`
		Status   string `json:"status"`
	}{audienceNames[f.Audience], kindNames[f.Kind], statusNames[f.Status]})
}
