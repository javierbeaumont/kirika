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
	"reflect"
	"regexp"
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

// The dimensions of a read, zero after the last.
type readDimensions [3]kvstore.Dimension

// A read of a store: its method and what it is given.
type storeRead struct {
	method, host, period string
	filter               kvstore.Filter
	step                 kvstore.Step
	dimensions           readDimensions
}

// A value of a dimension with its counters.
type valueCounts struct {
	value  string
	counts kvstore.Counts
}

// A store that answers with fixed values, keeps each read it is asked for and fails the one numbered failing, from 1.
type fixedStore struct {
	all        map[string]kvstore.Counts // the totals of every request, by period, instead of those in totals
	asked      []storeRead
	days       []kvstore.TimePoint
	failing    int
	hosts      []string                                       // with data on every day
	hostTotals map[string]kvstore.Counts                      // by host, instead of those in totals
	hostUnique map[string]uint64                              // by host read alone, instead of those in unique
	hostValues map[string]map[kvstore.Dimension][]valueCounts // by host, instead of those in values
	hours      []kvstore.TimePoint
	others     []kvstore.Host
	totals     map[string]kvstore.Counts // by period
	unique     map[string]uint64         // by period
	values     map[kvstore.Dimension][]valueCounts
}

func (s *fixedStore) ask(asked storeRead) error {
	s.asked = append(s.asked, asked)

	if len(s.asked) == s.failing {
		return errStore
	}

	return nil
}

// Breakdown yields each value of dimensions once for each host that has it, in the order of a store, with its counters
// in each dimension. The next yield overwrites them, as in a store.
func (s *fixedStore) Breakdown(
	hosts []string, period string, filter kvstore.Filter, yield func(value, host string, counts []kvstore.Counts),
	dimensions ...kvstore.Dimension,
) error {
	var values []string

	byValue := map[string]map[string][]kvstore.Counts{} // then by host

	for _, host := range hosts {
		stored := s.values
		if hostValues, ok := s.hostValues[host]; ok {
			stored = hostValues
		}

		for place, dimension := range dimensions {
			for _, one := range stored[dimension] {
				if byValue[one.value] == nil {
					byValue[one.value] = map[string][]kvstore.Counts{}
					values = append(values, one.value)
				}

				if byValue[one.value][host] == nil {
					byValue[one.value][host] = make([]kvstore.Counts, len(dimensions))
				}

				byValue[one.value][host][place] = one.counts
			}
		}
	}

	slices.Sort(values)

	counts := make([]kvstore.Counts, len(dimensions))

	for _, value := range values {
		for _, host := range hosts {
			if copy(counts, byValue[value][host]) != 0 {
				yield(value, host, counts)
			}
		}
	}

	var read readDimensions

	copy(read[:], dimensions)

	return s.ask(storeRead{"Breakdown", strings.Join(hosts, " "), period, filter, 0, read})
}

func (s *fixedStore) Hosts() ([]kvstore.Host, error) {
	hosts := make([]kvstore.Host, len(s.hosts))
	for place, name := range s.hosts {
		hosts[place] = kvstore.Host{Name: name, First: "0000-01-01", Last: "9999-12-31"}
	}

	return append(hosts, s.others...), s.ask(storeRead{method: "Hosts"})
}

func (s *fixedStore) Series(
	host string, step kvstore.Step, period string, filter kvstore.Filter,
) ([]kvstore.TimePoint, error) {
	points := map[kvstore.Step][]kvstore.TimePoint{kvstore.Days: s.days, kvstore.Hours: s.hours}[step]

	return points, s.ask(storeRead{"Series", host, period, filter, step, readDimensions{}})
}

func (s *fixedStore) Totals(host, period string, filter kvstore.Filter) (kvstore.Counts, error) {
	err := s.ask(storeRead{"Totals", host, period, filter, 0, readDimensions{}})
	if all, ok := s.all[period]; ok && Filter(filter) == everything {
		return all, err
	}

	if counts, ok := s.hostTotals[host]; ok {
		return counts, err
	}

	return s.totals[period], err
}

// Unique refuses a day, as a store does.
func (s *fixedStore) Unique(period string, filter kvstore.Filter, hosts ...string) (uint64, error) {
	err := s.ask(storeRead{"Unique", strings.Join(hosts, " "), period, filter, 0, readDimensions{}})
	if len(period) == len(dayLayout) {
		return 0, errors.New("unique visitors of a day")
	}

	if unique, ok := s.hostUnique[strings.Join(hosts, " ")]; ok {
		return unique, err
	}

	return s.unique[period], err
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

		got, err := HostView(store, tc.host, monthOf(base), Filter{}, 25, lastHour)
		if !errors.Is(err, ErrUnknownHost) || err.Error() != tc.want || !reflect.DeepEqual(got, View{}) ||
			len(store.asked) != 1 {
			t.Errorf("HostView(%q) = %+v, %v after %d reads, want %s after 1", tc.host, got, err, len(store.asked),
				tc.want)
		}
	}
}

// HostView refuses a number of rows outside 1 to MaxRows before it reads the store.
func TestHostViewRefusesRows(t *testing.T) {
	for _, rows := range []int{-1, 0, 1001} {
		store := &fixedStore{hosts: []string{site}}
		want := fmt.Sprintf("query: rows %d, want 1 to 1000", rows)

		got, err := HostView(store, site, yearOf(base), Filter{}, rows, lastHour)
		if err == nil || err.Error() != want || !reflect.DeepEqual(got, View{}) || len(store.asked) != 0 {
			t.Errorf("HostView of %d rows = %+v, %v after %d reads, want %s after none", rows, got, err,
				len(store.asked), want)
		}
	}
}

// HostView matches the host in any case. Its view holds the period and the filter it is given, their totals and ratios,
// and no list of hosts. Only a year or a month of anything but files has unique visitors.
func TestHostView(t *testing.T) {
	const (
		day      = `{"bandwidth":1,"hits":2,"pages":4,"visits":5}`
		every    = `{"bandwidth":1,"hits":2,"pages":4,"visits":5,"unique_visitors":6}`
		files    = `{"bandwidth":1,"hits":2}`
		noVisits = `{"bandwidth":1,"hits":2,"pages":4,"unique_visitors":6}`
		zeros    = `{"bandwidth":0,"hits":0,"pages":0,"visits":0,"unique_visitors":0}`

		dayRatios = `{"hits_per_visit":0.4,"kilobytes_per_visit":0,"pages_per_visit":0.8}`
		noRatios  = `{}`
		ratios    = `{"hits_per_visit":0.4,"kilobytes_per_visit":0,"pages_per_visit":0.8,` +
			`"visits_per_unique_visitor":0.83}`
	)

	allPages := Filter{Audience: kvstore.AllAudiences, Kind: kvstore.PageKind, Status: kvstore.AllStatuses}
	botErrors := Filter{Audience: kvstore.Bots, Status: kvstore.Errors}
	counts := kvstore.Counts{HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}

	for _, tc := range []struct {
		period     Period
		periodText string
		filter     Filter
		counts     kvstore.Counts
		unique     uint64
		want       string
		ratios     string
	}{
		{yearOf(base), "2000", allPages, counts, 6, every, noRatios},
		{yearOf(base), "2000", Filter{}, counts, 6, every, ratios},
		{yearOf(base), "2000", Filter{}, kvstore.Counts{}, 0, zeros, noRatios},
		{monthOf(base), "2000-01", botErrors, counts, 6, noVisits, noRatios},
		{monthOf(base), "2000-01", Filter{Kind: kvstore.FileKind}, counts, 6, files, noRatios},
		{dayOf(base), "2000-01-01", Filter{}, counts, 6, day, dayRatios},
	} {
		store := &fixedStore{
			hosts: []string{"example.org", site}, totals: map[string]kvstore.Counts{tc.periodText: tc.counts},
			unique: map[string]uint64{tc.periodText: tc.unique},
		}

		got, err := HostView(store, "Example.COM", tc.period, tc.filter, 25, lastHour)
		if err != nil || got.Filter != tc.filter || got.Period != tc.period || got.Hosts != nil {
			t.Errorf("HostView over %s under %+v = %+v, %v, want the same period and filter, and no hosts",
				tc.periodText, tc.filter, got, err)
		}

		if text, err := json.Marshal(got.Host); err != nil || string(text) != `"`+site+`"` {
			t.Errorf("HostView of Example.COM is of %s, %v, want %s", text, err, site)
		}

		if text, err := json.Marshal(got.Totals); err != nil || string(text) != tc.want {
			t.Errorf("totals over %s under %+v are %s, %v, want %s", tc.periodText, tc.filter, text, err, tc.want)
		}

		if text, err := json.Marshal(got.Ratios); err != nil || string(text) != tc.ratios {
			t.Errorf("ratios over %s under %+v are %s, %v, want %s", tc.periodText, tc.filter, text, err, tc.ratios)
		}
	}
}

// The view holds the counters of the requests its filter leaves out, those of every request less its own, with no
// visits. Under the filter that counts every request, it holds nil.
func TestHostViewLeftOut(t *testing.T) {
	all := kvstore.Counts{HitBandwidth: 100, Hits: 50, PageBandwidth: 30, Pages: 20, Visits: 9}

	for _, tc := range []struct {
		filter Filter
		totals kvstore.Counts
		want   string
	}{
		{
			Filter{},
			kvstore.Counts{HitBandwidth: 60, Hits: 20, PageBandwidth: 25, Pages: 15, Visits: 4},
			`{"bandwidth":40,"hits":30,"pages":5}`,
		},
		{
			Filter{Audience: kvstore.AllAudiences, Kind: kvstore.FileKind, Status: kvstore.AllStatuses},
			kvstore.Counts{HitBandwidth: 70, Hits: 30},
			`{"bandwidth":30,"hits":20,"pages":20}`,
		},
		{Filter{Audience: kvstore.Bots}, all, `{"bandwidth":0,"hits":0,"pages":0}`},
		{Filter{Audience: kvstore.AllAudiences, Status: kvstore.AllStatuses}, all, "null"},
	} {
		for period, text := range map[Period]string{
			yearOf(base): "2000", monthOf(base): "2000-01", dayOf(base): "2000-01-01",
		} {
			store := &fixedStore{
				all: map[string]kvstore.Counts{text: all}, hosts: []string{site},
				totals: map[string]kvstore.Counts{text: tc.totals},
			}

			view, err := HostView(store, "Example.COM", period, tc.filter, 25, lastHour)
			if err != nil {
				t.Fatal(err)
			}

			if got, err := json.Marshal(view.LeftOut); err != nil || string(got) != tc.want {
				t.Errorf("the filter %+v leaves out %s over %s, %v, want %s", tc.filter, got, text, err, tc.want)
			}
		}
	}
}

// The averages of a view are those of its days and months up to the moment's day. A month has none by month, and a day
// has none.
func TestHostViewAverages(t *testing.T) {
	today := base.AddDate(0, 1, 0)

	for _, tc := range []struct {
		period                   Period
		points                   []kvstore.TimePoint
		daily, monthly, saturday string
	}{
		{
			yearOf(base),
			[]kvstore.TimePoint{
				{At: base.Format(dayPointLayout), Hits: 8},
				{At: today.AddDate(0, 0, 1).Format(dayPointLayout), Hits: 90},
			},
			"0.25", "49", "1.6",
		},
		{monthOf(base), []kvstore.TimePoint{{At: base.Format(dayPointLayout), Hits: 8}}, "0.25", "null", "1.6"},
		{dayOf(base), nil, "null", "null", "null"},
	} {
		store := &fixedStore{
			days: tc.points, hosts: []string{site},
			totals: map[string]kvstore.Counts{
				monthOf(base).String(): {Hits: 8}, monthOf(today).String(): {Hits: 90},
				monthOf(today.AddDate(0, 1, 0)).String(): {Hits: 7},
			},
		}

		view, err := HostView(store, site, tc.period, Filter{}, 25, Moment{Today: dayOf(today)})
		if err != nil {
			t.Fatal(err)
		}

		for _, hits := range []struct {
			name string
			got  *float64
			want string
		}{
			{"day", view.Averages.Daily.Hits, tc.daily},
			{"month", view.Averages.Monthly.Hits, tc.monthly},
			{"Saturday", view.Averages.Weekdays[5].Hits, tc.saturday},
		} {
			if text, err := json.Marshal(hits.got); err != nil || string(text) != hits.want {
				t.Errorf("the hits of a %s over %s are %s on average, %v, want %s", hits.name, tc.period, text, err,
					hits.want)
			}
		}
	}
}

// The origin of a view is its traffic from the host's own pages and its traffic with no referrer. Neither has visits,
// nor pages under Files. A day has no origin.
func TestHostViewOrigin(t *testing.T) {
	referrers := []valueCounts{
		{"http://www.example.com/a", kvstore.Counts{HitBandwidth: 20, Hits: 4, Pages: 3}},
		{"https://example.com/", kvstore.Counts{HitBandwidth: 10, Hits: 2, Pages: 1}},
		{"https://example.org/", kvstore.Counts{HitBandwidth: 30, Hits: 5, Pages: 2}},
	}

	for _, tc := range []struct {
		filter    Filter
		referrers []valueCounts
		want      string
	}{
		{
			Filter{},
			referrers,
			`{"direct":{"bandwidth":40,"hits":9,"pages":4},"own_pages":{"bandwidth":30,"hits":6,"pages":4}}`,
		},
		{
			Filter{Kind: kvstore.FileKind},
			referrers,
			`{"direct":{"bandwidth":40,"hits":9},"own_pages":{"bandwidth":30,"hits":6}}`,
		},
		{
			Filter{},
			nil,
			`{"direct":{"bandwidth":100,"hits":20,"pages":10},"own_pages":{"bandwidth":0,"hits":0,"pages":0}}`,
		},
	} {
		for period, text := range map[Period]string{yearOf(base): "2000", monthOf(base): "2000-01"} {
			store := &fixedStore{
				hosts:  []string{site},
				totals: map[string]kvstore.Counts{text: {HitBandwidth: 100, Hits: 20, Pages: 10, Visits: 7}},
				values: map[kvstore.Dimension][]valueCounts{kvstore.Referrers: tc.referrers},
			}

			view, err := HostView(store, site, period, tc.filter, 1, lastHour)
			if err != nil {
				t.Fatal(err)
			}

			if got, err := json.Marshal(view.Origin); err != nil || string(got) != tc.want {
				t.Errorf("the origin over %s under %+v with %d referrers is %s, %v, want %s", text, tc.filter,
					len(tc.referrers), got, err, tc.want)
			}
		}
	}

	view, err := HostView(&fixedStore{hosts: []string{site}}, site, dayOf(base), Filter{}, 25, lastHour)
	if err != nil {
		t.Fatal(err)
	}

	if got, err := json.Marshal(view.Origin); err != nil || string(got) != "null" {
		t.Errorf("the origin of a day is %s, %v, want null", got, err)
	}
}

// Returns how many of counters are not nil.
func present(counters []*TimeCounters) int {
	count := 0

	for _, one := range counters {
		if one != nil {
			count++
		}
	}

	return count
}

// The view of a year has its hours, days and months, a month's its hours and days, and a day's its hours, each up to
// the moment's. Every read after the hosts' is of the host and, but for the totals of every request, of the filter; a
// series' is of the view's period.
func TestHostViewSeries(t *testing.T) {
	filter := Filter{Audience: kvstore.Bots, Kind: kvstore.PageKind, Status: kvstore.Errors}

	for _, tc := range []struct {
		period       Period
		periodText   string
		days, months int
	}{
		{yearOf(base), "2000", 366, 12},
		{monthOf(base), "2000-01", 31, 0},
		{dayOf(base), "2000-01-01", 0, 0},
	} {
		store := &fixedStore{hosts: []string{site}}

		got, err := HostView(store, "Example.COM", tc.period, filter, 25, Moment{Hour: 5, Today: dayOf(base)})
		if err != nil || len(got.Days) != tc.days || len(got.Months) != tc.months {
			t.Errorf("the view of %s has %d days and %d months, %v, want %d and %d", tc.periodText, len(got.Days),
				len(got.Months), err, tc.days, tc.months)
		}

		hours, days, months := present(got.Hours[:]), present(got.Days), present(got.Months)
		if hours != 6 || days != min(tc.days, 1) || months != min(tc.months, 1) {
			t.Errorf("the view of %s read on its first day at 5 has %d hours, %d days and %d months, want 6, %d and %d",
				tc.periodText, hours, days, months, min(tc.days, 1), min(tc.months, 1))
		}

		for _, read := range store.asked[1:] {
			if read == (storeRead{"Totals", site, tc.periodText, kvstore.Filter(everything), 0, readDimensions{}}) {
				continue
			}

			if read.host != site || read.filter != kvstore.Filter(filter) ||
				read.method == "Series" && read.period != tc.periodText {
				t.Errorf("the view of %s asked the store %+v, want it of %s under %+v, a series of the view's period",
					tc.periodText, read, site, filter)
			}
		}
	}
}

// The view of a year or a month has the lists of its period: the clients and the status codes, with a row for the lines
// with no status, and the first referrers and URLs, as many as asked. A day's has none. No URL repeats the host.
func TestHostViewLists(t *testing.T) {
	filter := Filter{Audience: kvstore.AllAudiences, Status: kvstore.AllStatuses}
	reads := []storeRead{}

	for _, dimensions := range []readDimensions{
		{kvstore.ClientKinds},
		{kvstore.Referrers},
		{kvstore.StatusCodes},
		{kvstore.URLs, kvstore.Entries, kvstore.Exits},
	} {
		reads = append(reads, storeRead{
			method: "Breakdown", host: site, filter: kvstore.Filter(filter), dimensions: dimensions,
		})
	}

	for period, text := range map[Period]string{yearOf(base): "2000", monthOf(base): "2000-01"} {
		store := &fixedStore{
			hosts: []string{site}, totals: map[string]kvstore.Counts{text: {Hits: 3}},
			values: map[kvstore.Dimension][]valueCounts{
				kvstore.ClientKinds: {{"bot", kvstore.Counts{Hits: 3}}},
				kvstore.Referrers: {
					{"https://a.example/", kvstore.Counts{Hits: 1}}, {"https://b.example/", kvstore.Counts{Hits: 2}},
				},
				kvstore.StatusCodes: {{"200", kvstore.Counts{Hits: 2}}},
				kvstore.URLs:        {{"/a", kvstore.Counts{Hits: 1}}, {"/b", kvstore.Counts{Hits: 2}}},
			},
		}

		view, err := HostView(store, site, period, filter, 1, lastHour)
		if err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			name string
			list *List
			want string
		}{
			{"clients", view.Clients, "bot 3"},
			{"referrers", view.Referrers, "https://b.example/ 2"},
			{"status codes", view.Status, " 1, 200 2"},
			{"URLs", view.URLs, "/b 2"},
		} {
			if got := keysAndHits(tc.list); got != tc.want {
				t.Errorf("the %s over %s are %s, want %s", tc.name, text, got, tc.want)
			}
		}

		if host := view.URLs.Rows[0].Host; host != nil {
			t.Errorf("a URL over %s has the host %s, want none", text, *host)
		}

		for _, read := range reads {
			read.period = text
			if !slices.Contains(store.asked, read) {
				t.Errorf("the view over %s asked %+v, want %+v among them", text, store.asked, read)
			}
		}
	}

	view, err := HostView(&fixedStore{hosts: []string{site}}, site, dayOf(base), filter, 25, lastHour)
	if err != nil || view.Clients != nil || view.Referrers != nil || view.Status != nil || view.URLs != nil {
		t.Errorf("the view of a day has the lists %+v, %+v, %+v and %+v, %v, want none", view.Clients, view.Referrers,
			view.Status, view.URLs, err)
	}
}

// HostView returns the failure of any of its reads of the store as it is, and no view.
func TestHostViewFails(t *testing.T) {
	for place, read := range map[int]string{
		1: "hosts", 2: "totals", 3: "unique visitors", 4: "totals of every request", 5: "hours", 6: "clients",
		7: "status codes", 8: "referrers", 9: "URLs", 10: "days", 11: "first month's totals",
		12: "first month's unique visitors",
	} {
		store := &fixedStore{failing: place, hosts: []string{site}}

		got, err := HostView(store, site, yearOf(base), Filter{}, 25, lastHour)
		if err != errStore || !reflect.DeepEqual(got, View{}) || len(store.asked) != place {
			t.Errorf("HostView when the read of the %s fails = %+v, %v after %d reads, want no view and %v after %d",
				read, got, err, len(store.asked), errStore, place)
		}
	}
}

// Overview adds up the counters of every host in its totals, what its filter leaves out and its series, and takes its
// ratios and averages from the sums. Its unique visitors are those of all the hosts in one read. It has no host. It
// reads one host as often as the other.
func TestOverview(t *testing.T) {
	const (
		all    = `{"bandwidth":8,"hits":12,"pages":10}`
		each   = `{"bandwidth":2,"hits":4,"pages":8,"visits":10}`
		unique = `{"bandwidth":2,"hits":4,"pages":8,"visits":10,"unique_visitors":7}`
	)

	counts := kvstore.Counts{HitBandwidth: 1, Hits: 2, PageBandwidth: 3, Pages: 4, Visits: 5}

	for _, tc := range []struct {
		period                    Period
		periodText                string
		totals, day, daily, month string
	}{
		{yearOf(base), "2000", unique, "[" + each + "]", "4", "[" + unique + "]"},
		{monthOf(base), "2000-01", unique, "[" + each + "]", "4", "null"},
		{dayOf(base), "2000-01-01", each, "null", "null", "null"},
	} {
		store := &fixedStore{
			all:  map[string]kvstore.Counts{tc.periodText: {HitBandwidth: 5, Hits: 8, Pages: 9, Visits: 5}},
			days: []kvstore.TimePoint{dayPoint(monthOf(base), 0, counts)}, hosts: []string{site, "example.org"},
			hours:  []kvstore.TimePoint{hourPoint(0, counts)},
			totals: map[string]kvstore.Counts{tc.periodText: counts, "2000-01": counts},
			unique: map[string]uint64{tc.periodText: 7, "2000-01": 7},
		}

		view, err := Overview(store, tc.period, Filter{}, 25, lastHour)
		if err != nil {
			t.Fatal(err)
		}

		for _, part := range []struct {
			name string
			got  any
			want string
		}{
			{"filter", view.Filter, `{"audience":"humans","kind":"all","status":"correct"}`},
			{"period", view.Period, `"` + tc.periodText + `"`},
			{"totals", view.Totals, tc.totals},
			{"traffic left out", view.LeftOut, all},
			{"hits per visit", view.Ratios.HitsPerVisit, "0.4"},
			{"hour 0", view.Hours[0], each},
			{"hour 23", view.Hours[23], `{"bandwidth":0,"hits":0,"pages":0,"visits":0}`},
			{"day 1", view.Days[:min(1, len(view.Days))], tc.day},
			{"hits of a day on average", view.Averages.Daily.Hits, tc.daily},
			{"month 1", view.Months[:min(1, len(view.Months))], tc.month},
			{"host", view.Host, "null"},
		} {
			if got, err := json.Marshal(part.got); err != nil || string(got) != part.want {
				t.Errorf("the overview of %s has the %s %s, %v, want %s", tc.periodText, part.name, got, err, part.want)
			}
		}

		reads := map[string]int{} // of each host
		for _, read := range store.asked[1:] {
			reads[read.host]++
		}

		together := reads[site+" example.org"]
		if reads[site] != reads["example.org"] || reads[site]*2+together != len(store.asked)-1 {
			t.Errorf("the overview of %s read %v times each host, want both as often", tc.periodText, reads)
		}
	}
}

// Overview counts under its filter: the totals of errors have no visits, and every read but the totals of every request
// is of the filter. It holds nothing left out under the filter that counts every request.
func TestOverviewFilter(t *testing.T) {
	for _, filter := range []Filter{{Audience: kvstore.Bots, Status: kvstore.Errors}, everything} {
		store := &fixedStore{hosts: []string{site}, totals: map[string]kvstore.Counts{"2000": {Hits: 1}}}

		view, err := Overview(store, yearOf(base), filter, 25, lastHour)
		if err != nil || view.Filter != filter || (view.Totals.Visits != nil) != (filter == everything) ||
			(view.LeftOut == nil) != (filter == everything) {
			t.Errorf("Overview under %+v = %+v, %v, want its filter, and only what applies under it", filter, view, err)
		}

		for place, read := range store.asked[1:] {
			if everyRequest := place == 3; read.filter != kvstore.Filter(filter) && !everyRequest {
				t.Errorf("the overview under %+v asked the store %+v", filter, read)
			}
		}
	}
}

// Overview has the first of its hosts and the total of them all, over a day too. Each host has its unique visitors, but
// not over a day.
func TestOverviewHosts(t *testing.T) {
	const (
		hosts = `{"sort":"pages","dir":"desc","limit":2,"offset":0,"row_count":3,"rows":[` +
			`{"key":"example.org","bandwidth":20,"hits":9,"pages":8,"visits":4<unique 6>},` +
			`{"key":"example.com","bandwidth":10,"hits":5,"pages":3,"visits":2<unique 1>}],` +
			`"total":{"bandwidth":31,"hits":15,"pages":12,"visits":7}}`
		totals = `{"bandwidth":31,"hits":15,"pages":12,"visits":7<unique 5>}`
	)

	for period, unique := range map[Period]string{
		yearOf(base): `,"unique_visitors":$1`, monthOf(base): `,"unique_visitors":$1`, dayOf(base): "",
	} {
		store := &fixedStore{
			hosts: []string{site, "example.net", "example.org"},
			hostTotals: map[string]kvstore.Counts{
				site:          {HitBandwidth: 10, Hits: 5, Pages: 3, Visits: 2},
				"example.net": {HitBandwidth: 1, Hits: 1, Pages: 1, Visits: 1},
				"example.org": {HitBandwidth: 20, Hits: 9, Pages: 8, Visits: 4},
			},
			hostUnique: map[string]uint64{site: 1, "example.org": 6},
			unique:     map[string]uint64{period.String(): 5},
		}

		view, err := Overview(store, period, Filter{}, 2, lastHour)
		if err != nil {
			t.Fatal(err)
		}

		marker := regexp.MustCompile("<unique (.)>")

		for _, part := range []struct {
			name string
			got  any
			want string
		}{{"hosts", view.Hosts, hosts}, {"totals", view.Totals, totals}} {
			want := marker.ReplaceAllString(part.want, unique)
			if got, err := json.Marshal(part.got); err != nil || string(got) != want {
				t.Errorf("the %s of the overview of %s are %s, %v, want %s", part.name, period, got, err, want)
			}
		}
	}
}

// Overview adds up the clients and the status codes of its hosts by key, and orders the sums. The lines with no status
// are those of every host. A day has neither list.
func TestOverviewLists(t *testing.T) {
	const (
		clients = `{"sort":"hits","dir":"desc","limit":3,"offset":0,"row_count":3,"rows":[` +
			`{"key":"bot","bandwidth":50,"hits":7,"pages":5},` +
			`{"key":"desktop","bandwidth":20,"hits":6,"pages":2},` +
			`{"key":"mobile","bandwidth":40,"hits":5,"pages":4}],` +
			`"total":{"bandwidth":110,"hits":18,"pages":11}}`
		status = `{"sort":"key","dir":"asc","limit":4,"offset":0,"row_count":4,"rows":[` +
			`{"key":"","bandwidth":6,"hits":4,"pages":1},` +
			`{"key":"200","bandwidth":50,"hits":7,"pages":5},` +
			`{"key":"304","bandwidth":40,"hits":5,"pages":4},` +
			`{"key":"404","bandwidth":20,"hits":6,"pages":2}],` +
			`"total":{"bandwidth":116,"hits":22,"pages":12}}`
	)

	var (
		firstShared  = kvstore.Counts{HitBandwidth: 10, Hits: 3, Pages: 1}
		secondShared = kvstore.Counts{HitBandwidth: 40, Hits: 4, Pages: 4}
		firstOnly    = kvstore.Counts{HitBandwidth: 20, Hits: 6, Pages: 2}
		secondOnly   = kvstore.Counts{HitBandwidth: 40, Hits: 5, Pages: 4}
	)

	hostValues := map[string]map[kvstore.Dimension][]valueCounts{
		site: {
			kvstore.ClientKinds: {{"bot", firstShared}, {"desktop", firstOnly}},
			kvstore.StatusCodes: {{"200", firstShared}, {"404", firstOnly}},
		},
		"example.org": {
			kvstore.ClientKinds: {{"bot", secondShared}, {"mobile", secondOnly}},
			kvstore.StatusCodes: {{"200", secondShared}, {"304", secondOnly}},
		},
	}

	for _, tc := range []struct {
		period          Period
		clients, status string
	}{
		{yearOf(base), clients, status}, {monthOf(base), clients, status}, {dayOf(base), "null", "null"},
	} {
		store := &fixedStore{
			hosts: []string{site, "example.org"}, hostValues: hostValues,
			totals: map[string]kvstore.Counts{tc.period.String(): {HitBandwidth: 58, Hits: 11, Pages: 6, Visits: 1}},
		}

		view, err := Overview(store, tc.period, Filter{}, 25, lastHour)
		if err != nil {
			t.Fatal(err)
		}

		if got, err := json.Marshal(view.Clients); err != nil || string(got) != tc.clients {
			t.Errorf("the clients of the overview of %s are %s, %v, want %s", tc.period, got, err, tc.clients)
		}

		if got, err := json.Marshal(view.Status); err != nil || string(got) != tc.status {
			t.Errorf("the status codes of the overview of %s are %s, %v, want %s", tc.period, got, err, tc.status)
		}
	}
}

// Overview adds up the referrers of its hosts by key, but for each host's own pages, which are external to those of
// another name, "www." aside. Its origin is the sum of its hosts'. A day has neither.
func TestOverviewReferrers(t *testing.T) {
	const (
		origin    = `{"direct":{"bandwidth":6,"hits":3,"pages":2},"own_pages":{"bandwidth":50,"hits":5,"pages":3}}`
		referrers = `{"sort":"pages","dir":"desc","limit":2,"offset":0,"row_count":3,"rows":[` +
			`{"key":"https://news.example/","bandwidth":80,"hits":8,"pages":7},` +
			`{"key":"https://www.example.com/","bandwidth":60,"hits":6,"pages":5}],` +
			`"total":{"bandwidth":160,"hits":16,"pages":13}}`
	)

	hostValues := map[string]map[kvstore.Dimension][]valueCounts{
		site + ":8443": {kvstore.Referrers: {
			{"https://example.org/", kvstore.Counts{HitBandwidth: 20, Hits: 2, Pages: 1}},
			{"https://news.example/", kvstore.Counts{HitBandwidth: 30, Hits: 3, Pages: 3}},
			{"https://www.example.com/", kvstore.Counts{HitBandwidth: 10, Hits: 1, Pages: 1}},
		}},
		"example.org": {kvstore.Referrers: {
			{"https://example.org/", kvstore.Counts{HitBandwidth: 40, Hits: 4, Pages: 2}},
			{"https://news.example/", kvstore.Counts{HitBandwidth: 50, Hits: 5, Pages: 4}},
			{"https://www.example.com/", kvstore.Counts{HitBandwidth: 60, Hits: 6, Pages: 5}},
		}},
	}

	for _, tc := range []struct {
		period            Period
		origin, referrers string
	}{
		{yearOf(base), origin, referrers}, {monthOf(base), origin, referrers}, {dayOf(base), "null", "null"},
	} {
		store := &fixedStore{
			hosts: []string{site + ":8443", "example.org"}, hostValues: hostValues,
			totals: map[string]kvstore.Counts{tc.period.String(): {HitBandwidth: 108, Hits: 12, Pages: 9}}, // of each
		}

		view, err := Overview(store, tc.period, Filter{}, 2, lastHour)
		if err != nil {
			t.Fatal(err)
		}

		if got, err := json.Marshal(view.Origin); err != nil || string(got) != tc.origin {
			t.Errorf("the origin of the overview of %s is %s, %v, want %s", tc.period, got, err, tc.origin)
		}

		if got, err := json.Marshal(view.Referrers); err != nil || string(got) != tc.referrers {
			t.Errorf("the referrers of the overview of %s are %s, %v, want %s", tc.period, got, err, tc.referrers)
		}
	}
}

// Overview has a URL for each path of each of its hosts, and the total of them all. A day has none.
func TestOverviewURLs(t *testing.T) {
	const urls = `{"sort":"pages","dir":"desc","limit":2,"offset":0,"row_count":3,"rows":[` +
		`{"host":"example.org","key":"/","bandwidth":20,"hits":4,"pages":4,"entries":6,"exits":0},` +
		`{"host":"example.com","key":"/","bandwidth":10,"hits":3,"pages":3,"entries":5,"exits":0}],` +
		`"total":{"bandwidth":31,"hits":8,"pages":8,"entries":11,"exits":0}}`

	for period, want := range map[Period]string{yearOf(base): urls, monthOf(base): urls, dayOf(base): "null"} {
		store := &fixedStore{
			hosts: []string{site, "example.org"},
			hostValues: map[string]map[kvstore.Dimension][]valueCounts{
				site: {
					kvstore.URLs: {
						{"/", kvstore.Counts{HitBandwidth: 10, Hits: 3, Pages: 3}},
						{"/a", kvstore.Counts{HitBandwidth: 1, Hits: 1, Pages: 1}},
					},
					kvstore.Entries: {{"/", kvstore.Counts{Visits: 5}}},
				},
				"example.org": {
					kvstore.URLs:    {{"/", kvstore.Counts{HitBandwidth: 20, Hits: 4, Pages: 4}}},
					kvstore.Entries: {{"/", kvstore.Counts{Visits: 6}}},
				},
			},
		}

		view, err := Overview(store, period, Filter{}, 2, lastHour)
		if err != nil {
			t.Fatal(err)
		}

		if got, err := json.Marshal(view.URLs); err != nil || string(got) != want {
			t.Errorf("the URLs of the overview of %s are %s, %v, want %s", period, got, err, want)
		}
	}
}

// Overview reads only the hosts whose span from first to last day meets its period.
func TestOverviewHostsOfPeriod(t *testing.T) {
	var (
		dayBefore  = base.AddDate(0, 0, -1)
		monthAfter = base.AddDate(0, 1, 0)
		yearAfter  = base.AddDate(1, 0, 0)
	)

	for _, tc := range []struct {
		period      Period
		first, last time.Time
		want        bool
	}{
		{yearOf(base), dayBefore, dayBefore, false},
		{yearOf(base), dayBefore, base, true},
		{yearOf(base), dayBefore, yearAfter, true},
		{yearOf(base), monthAfter, monthAfter, true},
		{yearOf(base), yearAfter, yearAfter, false},
		{monthOf(base), dayBefore, dayBefore, false},
		{monthOf(base), base, base, true},
		{monthOf(base), monthAfter, monthAfter, false},
		{dayOf(base), dayBefore, dayBefore, false},
		{dayOf(base), base, monthAfter, true},
		{dayOf(base), monthAfter, monthAfter, false},
	} {
		store := &fixedStore{others: []kvstore.Host{
			{Name: site, First: dayOf(tc.first).String(), Last: dayOf(tc.last).String()},
		}}

		if _, err := Overview(store, tc.period, Filter{}, 25, lastHour); err != nil {
			t.Fatal(err)
		}

		got := slices.ContainsFunc(store.asked, func(read storeRead) bool { return read.host == site })
		if got != tc.want {
			t.Errorf("the overview of %s reads a host with data from %s to %s: %t, want %t", tc.period,
				dayOf(tc.first), dayOf(tc.last), got, tc.want)
		}
	}
}

// Overview of a store with no hosts has zeros.
func TestOverviewOfNoHosts(t *testing.T) {
	view, err := Overview(&fixedStore{}, monthOf(base), Filter{}, 25, lastHour)
	if err != nil {
		t.Fatal(err)
	}

	const (
		none   = `{"bandwidth":0,"hits":0,"pages":0}`
		totals = `{"bandwidth":0,"hits":0,"pages":0,"visits":0,"unique_visitors":0}`
	)

	for _, part := range []struct {
		name string
		got  any
		want string
	}{
		{"totals", view.Totals, totals},
		{"origin", view.Origin, `{"direct":` + none + `,"own_pages":` + none + `}`},
		{"hits and rows of the hosts", []any{view.Hosts.Total.Hits, view.Hosts.RowCount}, "[0,0]"},
		{"hits and rows of the referrers", []any{view.Referrers.Total.Hits, view.Referrers.RowCount}, "[0,0]"},
		{"hits and rows of the URLs", []any{view.URLs.Total.Hits, view.URLs.RowCount}, "[0,0]"},
	} {
		if got, err := json.Marshal(part.got); err != nil || string(got) != part.want {
			t.Errorf("a store with no hosts has the %s %s, %v, want %s", part.name, got, err, part.want)
		}
	}
}

// Overview refuses a number of rows outside 1 to MaxRows before it reads the store.
func TestOverviewRefusesRows(t *testing.T) {
	for _, rows := range []int{-1, 0, 1001} {
		store := &fixedStore{hosts: []string{site}}
		want := fmt.Sprintf("query: rows %d, want 1 to 1000", rows)

		got, err := Overview(store, yearOf(base), Filter{}, rows, lastHour)
		if err == nil || err.Error() != want || !reflect.DeepEqual(got, View{}) || len(store.asked) != 0 {
			t.Errorf("Overview of %d rows = %+v, %v after %d reads, want %s after none", rows, got, err,
				len(store.asked), want)
		}
	}
}

// Overview returns the failure of any of its reads of the store as it is, and no view.
func TestOverviewFails(t *testing.T) {
	for place, read := range []string{
		"hosts", "totals", "second host's totals", "first host's unique visitors", "second host's unique visitors",
		"unique visitors", "totals of every request", "second host's totals of every request", "hours",
		"second host's hours", "clients", "second host's clients", "status codes", "second host's status codes",
		"referrers", "URLs", "second host's URLs", "days", "second host's days", "first month's totals",
		"second host's first month's totals", "first month's unique visitors",
	} {
		store := &fixedStore{
			failing: place + 1, hosts: []string{site, "example.org"},
			totals: map[string]kvstore.Counts{"2000": {Hits: 1}},
		}

		got, err := Overview(store, yearOf(base), Filter{}, 25, lastHour)
		if err != errStore || !reflect.DeepEqual(got, View{}) || len(store.asked) != place+1 {
			t.Errorf("Overview when the read of the %s fails = %+v, %v after %d reads, want no view and %v after %d",
				read, got, err, len(store.asked), errStore, place+1)
		}
	}
}

// A view in JSON holds by name each part it has and leaves out the others. In a series, a nil time is null.
func TestViewJSON(t *testing.T) {
	const (
		counters = `{"bandwidth":0,"hits":0}`
		list     = `{"sort":"","dir":"","limit":0,"offset":0,"row_count":0,"rows":[],"total":` + counters + `}`
	)

	hours := `"hours":[` + strings.Repeat("null,", 23) + `null]`
	filter := `"filter":{"audience":"humans","kind":"all","status":"correct"}`

	for _, tc := range []struct {
		view View
		want string
	}{
		{View{Period: monthOf(base)}, `{` + filter + `,` + hours + `,"period":"2000-01","totals":` + counters + `}`},
		{
			View{
				Averages: Averages{Daily: TimeAverages{Hits: new(float64(1))}}, Clients: &List{},
				Days: []*TimeCounters{nil}, Host: new(site), Hosts: &List{}, LeftOut: &Counters{},
				Months: []*TimeCounters{nil}, Origin: &Origin{}, Period: yearOf(base),
				Ratios:    Ratios{HitsPerVisit: new(float64(2))},
				Referrers: &List{}, Status: &List{}, URLs: &List{},
			},
			`{"averages":{"daily":{"hits":1}},"clients":` + list + `,"days":[null],` + filter +
				`,"host":"example.com","hosts":` + list + `,` + hours + `,"left_out":` + counters +
				`,"months":[null],"origin":{"direct":` + counters + `,"own_pages":` + counters +
				`},"period":"2000","ratios":{"hits_per_visit":2},"referrers":` + list + `,"status":` + list +
				`,"totals":` + counters + `,"urls":` + list + `}`,
		},
	} {
		if got, err := json.Marshal(tc.view); err != nil || string(got) != tc.want {
			t.Errorf("JSON of a view of %s is %s, %v, want %s", tc.view.Period, got, err, tc.want)
		}
	}
}
