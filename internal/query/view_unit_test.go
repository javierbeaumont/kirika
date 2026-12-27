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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The host of the tests' views.
const site = "example.com"

var errStore = errors.New("store failure")

// The last hour of base's day, when no hour is still to come.
var lastHour = Moment{Hour: 23, Today: dayOf(base)}

// A read of a store: its method and what it is given.
type storeRead struct {
	method, host, period string
	filter               kvstore.Filter
	step                 kvstore.Step
}

// A store that answers with fixed values, keeps each read it is asked for and fails the one numbered failing, from 1.
type fixedStore struct {
	asked   []storeRead
	failing int
	hosts   []string
	hours   []kvstore.TimePoint
	totals  kvstore.Counts
	unique  uint64
}

func (s *fixedStore) ask(asked storeRead) error {
	s.asked = append(s.asked, asked)

	if len(s.asked) == s.failing {
		return errStore
	}

	return nil
}

func (s *fixedStore) Hosts() ([]kvstore.Host, error) {
	hosts := make([]kvstore.Host, len(s.hosts))
	for place, name := range s.hosts {
		hosts[place].Name = name
	}

	return hosts, s.ask(storeRead{method: "Hosts"})
}

func (s *fixedStore) Series(
	host string, step kvstore.Step, period string, filter kvstore.Filter,
) ([]kvstore.TimePoint, error) {
	return s.hours, s.ask(storeRead{"Series", host, period, filter, step})
}

func (s *fixedStore) Totals(host, period string, filter kvstore.Filter) (kvstore.Counts, error) {
	return s.totals, s.ask(storeRead{"Totals", host, period, filter, 0})
}

func (s *fixedStore) Unique(period string, filter kvstore.Filter, hosts ...string) (uint64, error) {
	return s.unique, s.ask(storeRead{"Unique", strings.Join(hosts, " "), period, filter, 0})
}

// HostView refuses a host that matches none of the store's, and reads only its hosts.
func TestHostViewUnknownHost(t *testing.T) {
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
		store := &fixedStore{hosts: []string{site, "site.example"}}

		got, err := HostView(store, tc.host, monthOf(base), Filter{}, lastHour)
		if !errors.Is(err, ErrUnknownHost) || err.Error() != tc.want || got != (View{}) || len(store.asked) != 1 {
			t.Errorf("HostView(%q) = %+v, %v after %d reads, want %s after 1", tc.host, got, err, len(store.asked),
				tc.want)
		}
	}
}

// HostView matches the host in any case, and its view holds the period and the filter it is given, their hours up to
// the moment's and their totals, with the unique visitors of a year or a month of anything but files.
func TestHostView(t *testing.T) {
	const (
		day      = `{"bandwidth":1,"hits":2,"pages":4,"visits":5,"unique_visitors":null}`
		every    = `{"bandwidth":1,"hits":2,"pages":4,"visits":5,"unique_visitors":6}`
		files    = `{"bandwidth":1,"hits":2,"pages":null,"visits":null,"unique_visitors":null}`
		noVisits = `{"bandwidth":1,"hits":2,"pages":4,"visits":null,"unique_visitors":6}`
		zeros    = `{"bandwidth":0,"hits":0,"pages":0,"visits":0,"unique_visitors":0}`
	)

	allPages := Filter{Audience: kvstore.AllAudiences, Kind: kvstore.PageKind, Status: kvstore.AllStatuses}
	botErrors := Filter{Audience: kvstore.Bots, Status: kvstore.Errors}
	counts := kvstore.Counts{HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}
	totalsOnly, withUnique := []string{"Totals"}, []string{"Totals", "Unique"}

	for _, tc := range []struct {
		period     Period
		periodText string
		filter     Filter
		counts     kvstore.Counts
		unique     uint64
		want       string
		methods    []string
	}{
		{yearOf(base), "2000", allPages, counts, 6, every, withUnique},
		{yearOf(base), "2000", Filter{}, kvstore.Counts{}, 0, zeros, withUnique},
		{monthOf(base), "2000-01", botErrors, counts, 6, noVisits, withUnique},
		{monthOf(base), "2000-01", Filter{Kind: kvstore.FileKind}, counts, 6, files, totalsOnly},
		{dayOf(base), "2000-01-01", Filter{}, counts, 6, day, totalsOnly},
	} {
		store := &fixedStore{
			hosts: []string{"example.org", site}, hours: []kvstore.TimePoint{hourPoint(5*time.Hour, tc.counts)},
			totals: tc.counts, unique: tc.unique,
		}

		got, err := HostView(store, "Example.COM", tc.period, tc.filter, Moment{Hour: 5, Today: dayOf(base)})
		if err != nil || got.Filter != tc.filter || got.Host != site || got.Period != tc.period {
			t.Errorf("HostView of Example.COM over %s under %+v = %+v, %v, want %s and the same period and filter",
				tc.periodText, tc.filter, got, err, site)
		}

		if text, err := json.Marshal(got.Totals); err != nil || string(text) != tc.want {
			t.Errorf("totals over %s under %+v are %s, %v, want %s", tc.periodText, tc.filter, text, err, tc.want)
		}

		if got.Hours[5] == nil || got.Hours[5].Hits != tc.counts.Hits || got.Hours[6] != nil {
			t.Errorf("the hours 5 and 6 over %s under %+v read at 5 are %+v and %+v, want %d hits and nothing",
				tc.periodText, tc.filter, got.Hours[5], got.Hours[6], tc.counts.Hits)
		}

		filter := kvstore.Filter(tc.filter)

		wantAsked := []storeRead{{method: "Hosts"}}
		for _, method := range tc.methods {
			wantAsked = append(wantAsked, storeRead{method, site, tc.periodText, filter, 0})
		}

		wantAsked = append(wantAsked, storeRead{"Series", site, tc.periodText, filter, kvstore.Hours})

		if !slices.Equal(store.asked, wantAsked) {
			t.Errorf("the store was asked %+v, want %+v", store.asked, wantAsked)
		}
	}
}

// HostView returns the failure of any of its reads of the store as it is, and no view.
func TestHostViewFails(t *testing.T) {
	for place, method := range []string{"Hosts", "Totals", "Unique", "Series"} {
		store := &fixedStore{failing: place + 1, hosts: []string{site}}

		got, err := HostView(store, site, yearOf(base), Filter{}, lastHour)
		if err != errStore || got != (View{}) {
			t.Errorf("HostView when %s fails = %+v, %v, want only %v", method, got, err, errStore)
		}
	}
}

// A view in JSON holds its host, period, filter, hours and totals by name, and null for an hour left out.
func TestViewJSON(t *testing.T) {
	view := View{Host: site, Period: monthOf(base), Totals: TimeCounters{UniqueVisitors: new(int64(1))}}

	want := `{"filter":{"audience":"humans","kind":"all","status":"correct"},"host":"example.com",` +
		`"hours":[` + strings.Repeat("null,", 23) + `null],` +
		`"period":"2000-01","totals":{"bandwidth":0,"hits":0,"pages":null,"visits":null,"unique_visitors":1}}`

	if got, err := json.Marshal(view); err != nil || string(got) != want {
		t.Errorf("JSON of %+v is %s, %v, want %s", view, got, err, want)
	}
}
