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

import "math/big"

// Averages are the counters of a day, a month and each day of the week, from Monday, on average over a period, up to
// today and with today's month whole. Days and months with no traffic count too, as days do in AWStats:
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L21677-L21713
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L14451-L14499
//
// The JSON leaves out a part with no value, and a day of the week with none is {}.
type Averages struct {
	Daily    TimeAverages    `json:"daily,omitzero"`
	Monthly  TimeAverages    `json:"monthly,omitzero"`
	Weekdays [7]TimeAverages `json:"weekdays,omitzero"`
}

// TimeAverages are the averages of several TimeCounters, truncated to 2 decimals. One that does not apply, or with
// nothing to divide by, is nil.
type TimeAverages struct {
	Bandwidth      *float64 `json:"bandwidth,omitempty"`
	Hits           *float64 `json:"hits,omitempty"`
	Pages          *float64 `json:"pages,omitempty"`
	UniqueVisitors *float64 `json:"unique_visitors,omitempty"`
	Visits         *float64 `json:"visits,omitempty"`
}

// Returns the averages of the days and the months of period up to today.
func averages(period, today Period, days, months []*TimeCounters) Averages {
	var (
		countedDays, countedMonths []*TimeCounters
		weekdays                   [7][]*TimeCounters
	)

	for place, day := range days {
		date := period.start().AddDate(0, 0, place)
		if date.After(today.start()) {
			break
		}

		weekday := (int(date.Weekday()) + 6) % 7 // Weekday starts on Sunday

		countedDays = append(countedDays, day)
		weekdays[weekday] = append(weekdays[weekday], day)
	}

	for place, month := range months {
		if period.start().AddDate(0, place, 0).After(today.start()) {
			break
		}

		countedMonths = append(countedMonths, month)
	}

	averages := Averages{Daily: timeAverages(countedDays), Monthly: timeAverages(countedMonths)}
	for weekday, counted := range weekdays {
		averages.Weekdays[weekday] = timeAverages(counted)
	}

	return averages
}

// Returns the averages of counters.
func timeAverages(counters []*TimeCounters) TimeAverages {
	return TimeAverages{
		Bandwidth:      average(counters, func(one *TimeCounters) *int64 { return &one.Bandwidth }),
		Hits:           average(counters, func(one *TimeCounters) *int64 { return &one.Hits }),
		Pages:          average(counters, func(one *TimeCounters) *int64 { return one.Pages }),
		UniqueVisitors: average(counters, func(one *TimeCounters) *int64 { return one.UniqueVisitors }),
		Visits:         average(counters, func(one *TimeCounters) *int64 { return one.Visits }),
	}
}

// Returns the average of value over counters, truncated to 2 decimals, or nil if it does not apply or there are no
// counters.
func average(counters []*TimeCounters, value func(*TimeCounters) *int64) *float64 {
	if len(counters) == 0 {
		return nil
	}

	sum := new(big.Int)

	for _, one := range counters {
		counter := value(one)
		if counter == nil {
			return nil
		}

		sum.Add(sum, big.NewInt(*counter))
	}

	return new(quotient(sum, big.NewInt(int64(len(counters)))))
}
