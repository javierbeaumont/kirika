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
	"testing"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The host of the tests' views.
const site = "example.com"

var errStore = errors.New("store failure")

// A store that holds the hosts named, or fails with err.
type fixedStore struct {
	err   error
	hosts []string
	reads int
}

func (s *fixedStore) Hosts() ([]kvstore.Host, error) {
	s.reads++

	hosts := make([]kvstore.Host, len(s.hosts))
	for place, name := range s.hosts {
		hosts[place].Name = name
	}

	return hosts, s.err
}

// HostView refuses a host that matches none of the store's, and reads the store once.
func TestHostViewUnknownHost(t *testing.T) {
	store := &fixedStore{hosts: []string{site, "site.example"}}

	for _, tc := range []struct{ host, want string }{
		{"", `query: unknown host: ""`},
		{"(none)", `query: unknown host: "(none)"`},
		{"Example.NET", `query: unknown host: "Example.NET"`},
		{"example", `query: unknown host: "example"`},
		{"example.com ", `query: unknown host: "example.com "`},
		{"example.net", `query: unknown host: "example.net"`},
		{"s\u0130te.example", "query: unknown host: \"s\u0130te.example\""},
		{"www.example.com.www.example.com.example.com", `query: unknown host: "www.example.com.www.example.com."...`},
		{"\u017fite.example", "query: unknown host: \"\u017fite.example\""},
	} {
		reads := store.reads

		got, err := HostView(store, tc.host, monthOf(base), Filter{})
		if !errors.Is(err, ErrUnknownHost) || err.Error() != tc.want || got != (View{}) || store.reads != reads+1 {
			t.Errorf("HostView(%q) = %+v, %v after %d reads, want %s after 1", tc.host, got, err, store.reads-reads,
				tc.want)
		}
	}
}

// HostView matches the host in any case, and its view holds the period and the filter it is given.
func TestHostView(t *testing.T) {
	store := &fixedStore{hosts: []string{"example.org", site}}
	filter := Filter{Audience: kvstore.Bots, Kind: kvstore.FileKind, Status: kvstore.Errors}
	want := View{Filter: filter, Host: site, Period: dayOf(base)}

	got, err := HostView(store, "Example.COM", dayOf(base), filter)
	if err != nil || got != want {
		t.Errorf("HostView of Example.COM = %+v, %v, want %+v", got, err, want)
	}
}

// HostView returns the failure of its read of the store as it is, and no view.
func TestHostViewFails(t *testing.T) {
	store := &fixedStore{err: errStore, hosts: []string{site}}

	got, err := HostView(store, site, yearOf(base), Filter{})
	if err != errStore || got != (View{}) {
		t.Errorf("HostView = %+v, %v, want only %v", got, err, errStore)
	}
}

// A view in JSON holds its host, its period and its filter by their names.
func TestViewJSON(t *testing.T) {
	view := View{Host: site, Period: monthOf(base)}

	const want = `{"filter":{"audience":"humans","kind":"all","status":"correct"},"host":"example.com",` +
		`"period":"2000-01"}`

	if got, err := json.Marshal(view); err != nil || string(got) != want {
		t.Errorf("JSON of %+v is %s, %v, want %s", view, got, err, want)
	}
}

// Lowercase changes A to Z alone: the ASCII characters next to A to Z and to a to z stay, and so does U+0130.
func TestLowercase(t *testing.T) {
	const host, want = "@AZ[`az{\u0130", "@az[`az{\u0130"

	if got := lowercase(host); got != want {
		t.Errorf("lowercase(%q) = %q, want %q", host, got, want)
	}
}
