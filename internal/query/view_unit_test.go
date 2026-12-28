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
	"slices"
	"strings"
	"testing"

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
	all     map[string]kvstore.Counts // the totals of every request, by period, instead of those in totals
	asked   []storeRead
	days    []kvstore.TimePoint
	failing int
	hosts   []string
	hours   []kvstore.TimePoint
	totals  map[string]kvstore.Counts // by period
	unique  map[string]uint64         // by period
	values  map[kvstore.Dimension][]valueCounts
}

func (s *fixedStore) ask(asked storeRead) error {
	s.asked = append(s.asked, asked)

	if len(s.asked) == s.failing {
		return errStore
	}

	return nil
}

// Breakdown yields each value of dimensions once, with its counters in each. The next value overwrites them, as in a
// store.
func (s *fixedStore) Breakdown(
	host, period string, filter kvstore.Filter, yield func(value string, counts []kvstore.Counts),
	dimensions ...kvstore.Dimension,
) error {
	var values []string

	byValue := make([]map[string]kvstore.Counts, len(dimensions))

	for place, dimension := range dimensions {
		byValue[place] = map[string]kvstore.Counts{}

		for _, one := range s.values[dimension] {
			byValue[place][one.value] = one.counts

			if !slices.Contains(values, one.value) {
				values = append(values, one.value)
			}
		}
	}

	counts := make([]kvstore.Counts, len(dimensions))

	for _, value := range values {
		for place := range counts {
			counts[place] = byValue[place][value]
		}

		yield(value, counts)
	}

	var read readDimensions

	copy(read[:], dimensions)

	return s.ask(storeRead{"Breakdown", host, period, filter, 0, read})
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
	points := map[kvstore.Step][]kvstore.TimePoint{kvstore.Days: s.days, kvstore.Hours: s.hours}[step]

	return points, s.ask(storeRead{"Series", host, period, filter, step, readDimensions{}})
}

func (s *fixedStore) Totals(host, period string, filter kvstore.Filter) (kvstore.Counts, error) {
	err := s.ask(storeRead{"Totals", host, period, filter, 0, readDimensions{}})
	if all, ok := s.all[period]; ok && Filter(filter) == everything {
		return all, err
	}

	return s.totals[period], err
}

// Unique refuses a day, as a store does.
func (s *fixedStore) Unique(period string, filter kvstore.Filter, hosts ...string) (uint64, error) {
	err := s.ask(storeRead{"Unique", strings.Join(hosts, " "), period, filter, 0, readDimensions{}})
	if len(period) == len(dayLayout) {
		return 0, errors.New("unique visitors of a day")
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

// HostView matches the host in any case, and its view holds the period and the filter it is given and their totals and
// ratios. Only a year or a month of anything but files has unique visitors.
func TestHostView(t *testing.T) {
	const (
		day      = `{"bandwidth":1,"hits":2,"pages":4,"visits":5,"unique_visitors":null}`
		every    = `{"bandwidth":1,"hits":2,"pages":4,"visits":5,"unique_visitors":6}`
		files    = `{"bandwidth":1,"hits":2,"pages":null,"visits":null,"unique_visitors":null}`
		noVisits = `{"bandwidth":1,"hits":2,"pages":4,"visits":null,"unique_visitors":6}`
		zeros    = `{"bandwidth":0,"hits":0,"pages":0,"visits":0,"unique_visitors":0}`

		dayRatios = `{"hits_per_visit":0.4,"kilobytes_per_visit":0,"pages_per_visit":0.8,` +
			`"visits_per_unique_visitor":null}`
		noRatios = `{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
			`"visits_per_unique_visitor":null}`
		ratios = `{"hits_per_visit":0.4,"kilobytes_per_visit":0,"pages_per_visit":0.8,` +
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
		if err != nil || got.Filter != tc.filter || got.Host != site || got.Period != tc.period {
			t.Errorf("HostView of Example.COM over %s under %+v = %+v, %v, want %s and the same period and filter",
				tc.periodText, tc.filter, got, err, site)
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
			`{"bandwidth":40,"hits":30,"pages":5,"visits":null}`,
		},
		{
			Filter{Audience: kvstore.AllAudiences, Kind: kvstore.FileKind, Status: kvstore.AllStatuses},
			kvstore.Counts{HitBandwidth: 70, Hits: 30},
			`{"bandwidth":30,"hits":20,"pages":20,"visits":null}`,
		},
		{Filter{Audience: kvstore.Bots}, all, `{"bandwidth":0,"hits":0,"pages":0,"visits":null}`},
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
			`{"direct":{"bandwidth":40,"hits":9,"pages":4,"visits":null},` +
				`"own_pages":{"bandwidth":30,"hits":6,"pages":4,"visits":null}}`,
		},
		{
			Filter{Kind: kvstore.FileKind},
			referrers,
			`{"direct":{"bandwidth":40,"hits":9,"pages":null,"visits":null},` +
				`"own_pages":{"bandwidth":30,"hits":6,"pages":null,"visits":null}}`,
		},
		{
			Filter{},
			nil,
			`{"direct":{"bandwidth":100,"hits":20,"pages":10,"visits":null},` +
				`"own_pages":{"bandwidth":0,"hits":0,"pages":0,"visits":null}}`,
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
// with no status, and the first referrers and URLs, as many as asked. A day's has none.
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
	for place, read := range []string{
		"hosts", "totals", "unique visitors", "totals of every request", "hours", "clients", "days", "referrers",
		"status codes", "URLs", "month's totals", "month's unique visitors",
	} {
		store := &fixedStore{failing: place + 1, hosts: []string{site}}

		got, err := HostView(store, site, yearOf(base), Filter{}, 25, lastHour)
		if err != errStore || !reflect.DeepEqual(got, View{}) {
			t.Errorf("HostView when the read of the %s fails = %+v, %v, want only %v", read, got, err, errStore)
		}
	}
}

// A view in JSON holds each of its parts by name, and null for a list, a series or an hour left out.
func TestViewJSON(t *testing.T) {
	view := View{
		Host: site, Period: monthOf(base), Status: &List{RowCount: 2},
		Totals: TimeCounters{UniqueVisitors: new(int64(1))},
	}

	none := `{"bandwidth":null,"hits":null,"pages":null,"unique_visitors":null,"visits":null}`
	want := `{"averages":{"daily":` + none + `,"monthly":` + none + `,"weekdays":[` + strings.Repeat(none+",", 6) +
		none + `]},"clients":null,"days":null,"filter":{"audience":"humans","kind":"all","status":"correct"},` +
		`"host":"example.com","hours":[` + strings.Repeat("null,", 23) + `null],` +
		`"left_out":null,"months":null,"origin":null,"period":"2000-01",` +
		`"ratios":{"hits_per_visit":null,"kilobytes_per_visit":null,"pages_per_visit":null,` +
		`"visits_per_unique_visitor":null},"referrers":null,` +
		`"status":{"sort":"","dir":"","limit":0,"offset":0,"row_count":2,"rows":[],` +
		`"total":{"bandwidth":0,"hits":0,"pages":null,"visits":null,"entries":null,"exits":null}},` +
		`"totals":{"bandwidth":0,"hits":0,"pages":null,"visits":null,"unique_visitors":1},"urls":null}`

	if got, err := json.Marshal(view); err != nil || string(got) != want {
		t.Errorf("JSON of %+v is %s, %v, want %s", view, got, err, want)
	}
}
