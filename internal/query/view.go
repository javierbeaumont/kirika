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
	"errors"
	"fmt"
	"slices"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// ErrUnknownHost is the error of a host the store has no data of.
var ErrUnknownHost = errors.New("query: unknown host")

// Store is what a view or a list is read from. It must not change between the reads of one.
type Store interface {
	Breakdown(
		hosts []string, period string, filter kvstore.Filter, yield func(value, host string, counts []kvstore.Counts),
		dimensions ...kvstore.Dimension,
	) error
	Hosts() ([]kvstore.Host, error)
	Series(host string, step kvstore.Step, period string, filter kvstore.Filter) ([]kvstore.TimePoint, error)
	Totals(host, period string, filter kvstore.Filter) (kvstore.Counts, error)
	Unique(period string, filter kvstore.Filter, hosts ...string) (uint64, error)
}

// View is the host, the period and the filter of a report, its totals, ratios and averages, what the filter leaves out,
// each hour of the day added up over the days of the period, each day of a year or a month, each month of a year, the
// origin of the traffic of a year or a month, and the lists of either: the kinds of client and the status codes, whole,
// and the first rows of the URLs and the external referrers. A view of every host has the first rows of the hosts, over
// a day too, instead of a host. What a view does not have is nil, as is LeftOut under the filter that counts every
// request; in Ratios and Averages, only the values can be nil. A month, a day or an hour still to come is nil unless it
// counts something. The JSON leaves out what is nil, and Ratios and Averages with no value, but a nil month, day or
// hour is null, to hold its place.
type View struct {
	Averages  Averages          `json:"averages,omitzero"`
	Clients   *List             `json:"clients,omitempty"`
	Days      []*TimeCounters   `json:"days,omitempty"`
	Filter    Filter            `json:"filter"`
	Host      *string           `json:"host,omitempty"`
	Hosts     *List             `json:"hosts,omitempty"`
	Hours     [24]*TimeCounters `json:"hours"`
	LeftOut   *Counters         `json:"left_out,omitempty"`
	Months    []*TimeCounters   `json:"months,omitempty"`
	Origin    *Origin           `json:"origin,omitempty"`
	Period    Period            `json:"period"`
	Ratios    Ratios            `json:"ratios,omitzero"`
	Referrers *List             `json:"referrers,omitempty"`
	Status    *List             `json:"status,omitempty"`
	Totals    TimeCounters      `json:"totals"`
	URLs      *List             `json:"urls,omitempty"`
}

// HostView returns the view of host over period under filter, as read at moment, with the first referrers and URLs, at
// most rows of each. Rows outside 1 to MaxRows are an error of the caller's. The host is matched in any case, as the
// store keeps it in lowercase; one the store has no data of is ErrUnknownHost, and one with none in period has 0 in
// every counter that applies, except in what is still to come.
func HostView(store Store, host string, period Period, filter Filter, rows int, moment Moment) (View, error) {
	if err := checkRows(rows); err != nil {
		return View{}, err
	}

	name, err := knownHost(store, host)
	if err != nil {
		return View{}, err
	}

	hosts := []string{name}

	counted, err := totals(store, hosts, period, filter)
	if err != nil {
		return View{}, err
	}

	view, err := periodView(store, hosts, period, filter, counted, breakdown, rows, moment)
	if err != nil {
		return View{}, err
	}

	view.Host = &name

	return view, nil
}

// Overview returns the view of every host together over period under filter, as read at moment, with the first hosts,
// referrers and URLs, at most rows of each. Rows must be as in HostView. A host that counts nothing is no row. A client
// is one unique visitor of the view and one of each host it visits. A page of one host is an own page to that host and
// an external referrer to those of another name, "www." aside. The same path in two hosts is two URLs.
func Overview(store Store, period Period, filter Filter, rows int, moment Moment) (View, error) {
	if err := checkRows(rows); err != nil {
		return View{}, err
	}

	hosts, err := hostsOver(store, period)
	if err != nil {
		return View{}, err
	}

	first, counted, err := pagedHosts(store, hosts, period, filter, defaultOrders["hosts"][0], Page{Limit: rows})
	if err != nil {
		return View{}, err
	}

	view, err := periodView(store, hosts, period, filter, counted, breakdownByHost, rows, moment)
	if err != nil {
		return View{}, err
	}

	view.Hosts = first

	return view, nil
}

// Returns the view of hosts together over period under filter, as read at moment, counted being their totals, with the
// first referrers and URLs, at most rows of each, but no host and no list of hosts.
func periodView(
	store Store, hosts []string, period Period, filter Filter, counted kvstore.Counts, readURLs rowReader, rows int,
	moment Moment,
) (view View, err error) {
	view = View{Filter: filter, Period: period}

	if view.Totals, err = periodCounters(store, hosts, period, filter, counted); err != nil {
		return View{}, err
	}

	view.Ratios = filter.ratios(view.Totals)

	if view.LeftOut, err = leftOut(store, hosts, period, filter, counted); err != nil {
		return View{}, err
	}

	if view.Hours, err = hours(store, hosts, period, filter, moment); err != nil {
		return View{}, err
	}

	if period.Day == 0 {
		if view.Clients, err = clients(store, hosts, period, filter); err != nil {
			return View{}, err
		}

		if view.Status, err = statusCodes(store, hosts, period, filter, counted); err != nil {
			return View{}, err
		}

		var referred readCounts

		view.Referrers, referred, err = firstPage(store, hosts, period, filter, "referrers", breakdown, rows)
		if err != nil {
			return View{}, err
		}

		view.Origin = filter.origin(counted, referred)

		if view.URLs, _, err = firstPage(store, hosts, period, filter, "urls", readURLs, rows); err != nil {
			return View{}, err
		}

		if view.Days, err = days(store, hosts, period, filter, moment); err != nil {
			return View{}, err
		}
	}

	if period.Month == 0 {
		if view.Months, err = months(store, hosts, period, filter, moment); err != nil {
			return View{}, err
		}
	}

	view.Averages = averages(period, moment.Today, view.Days, view.Months)

	return view, nil
}

// Returns the counters of hosts over period under filter, added up.
func totals(store Store, hosts []string, period Period, filter Filter) (sum kvstore.Counts, err error) {
	for _, host := range hosts {
		counts, err := store.Totals(host, period.String(), kvstore.Filter(filter))
		if err != nil {
			return kvstore.Counts{}, err
		}

		sum.Add(counts)
	}

	return sum, nil
}

// Returns the counters of the requests to hosts over period that filter leaves out, counted being those it counts, or
// nil under the filter that counts every request. They have no visits, as in AWStats' traffic not viewed:
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L13596-L13635
func leftOut(store Store, hosts []string, period Period, filter Filter, counted kvstore.Counts) (*Counters, error) {
	if filter == everything {
		return nil, nil
	}

	all, err := totals(store, hosts, period, everything)
	if err != nil {
		return nil, err
	}

	rest := remainder(all, counted)

	return &Counters{Bandwidth: rest.HitBandwidth, Hits: rest.Hits, Pages: &rest.Pages}, nil
}

// Returns host in lowercase, as store keeps it, or ErrUnknownHost if store has no data of it.
func knownHost(store Store, host string) (string, error) {
	hosts, err := store.Hosts()
	if err != nil {
		return "", err
	}

	name := kvstore.Lowercase(host)
	if !slices.ContainsFunc(hosts, func(known kvstore.Host) bool { return known.Name == name }) {
		return "", fmt.Errorf("%w: %s", ErrUnknownHost, echoed(host))
	}

	return name, nil
}

// Returns the hosts of store whose span of days meets period. It spares the reads of the others: whoever sends made-up
// hosts leaves many of them.
func hostsOver(store Store, period Period) ([]string, error) {
	known, err := store.Hosts()
	if err != nil {
		return nil, err
	}

	var hosts []string

	periodText := period.String()

	for _, host := range known {
		if host.First[:len(periodText)] <= periodText && periodText <= host.Last[:len(periodText)] {
			hosts = append(hosts, host.Name)
		}
	}

	return hosts, nil
}

// Returns the counters of counts, those of hosts over period under filter, with the unique visitors where they apply.
func periodCounters(
	store Store, hosts []string, period Period, filter Filter, counts kvstore.Counts,
) (TimeCounters, error) {
	unique, err := uniqueVisitors(store, period, filter, hosts...)
	if err != nil {
		return TimeCounters{}, err
	}

	return TimeCounters{Counters: filter.counters(counts), UniqueVisitors: unique}, nil
}

// Returns the unique visitors of hosts together over period under filter, or nil where they do not apply.
func uniqueVisitors(store Store, period Period, filter Filter, hosts ...string) (*int64, error) {
	if !filter.countsUnique(period) {
		return nil, nil
	}

	unique, err := store.Unique(period.String(), kvstore.Filter(filter), hosts...)
	if err != nil {
		return nil, err
	}

	return new(int64(unique)), nil
}
