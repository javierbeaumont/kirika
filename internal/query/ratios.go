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
	"math/big"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// Ratios are the averages of a period per visit and per unique visitor, truncated to 2 decimals and with a kilobyte of
// 1024 bytes, as in AWStats: https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L13416-L13434
//
// One that does not apply, or with nothing to divide by, is nil.
type Ratios struct {
	HitsPerVisit           *float64 `json:"hits_per_visit,omitempty"`
	KilobytesPerVisit      *float64 `json:"kilobytes_per_visit,omitempty"`
	PagesPerVisit          *float64 `json:"pages_per_visit,omitempty"`
	VisitsPerUniqueVisitor *float64 `json:"visits_per_unique_visitor,omitempty"`
}

// Returns the ratios of totals, the counters of a period under f. They apply only to correct requests: the others add
// hits but make no visits.
func (f Filter) ratios(totals TimeCounters) Ratios {
	if f.Status != kvstore.Correct {
		return Ratios{}
	}

	return Ratios{
		HitsPerVisit:           ratio(&totals.Hits, totals.Visits, 1),
		KilobytesPerVisit:      ratio(&totals.Bandwidth, totals.Visits, 1024),
		PagesPerVisit:          ratio(totals.Pages, totals.Visits, 1),
		VisitsPerUniqueVisitor: ratio(totals.Visits, totals.UniqueVisitors, 1),
	}
}

// Returns counter / divisor in units of unit, truncated to 2 decimals, or nil if either does not apply or divisor is 0.
func ratio(counter, divisor *int64, unit int64) *float64 {
	if counter == nil || divisor == nil || *divisor == 0 {
		return nil
	}

	return new(quotient(big.NewInt(*counter), new(big.Int).Mul(big.NewInt(*divisor), big.NewInt(unit))))
}

// Returns dividend / divisor truncated to 2 decimals. It truncates in whole numbers: floating point would give 1.14 for
// 115 / 100.
func quotient(dividend, divisor *big.Int) float64 {
	hundredths := new(big.Int).Mul(dividend, big.NewInt(100))
	value, _ := hundredths.Quo(hundredths, divisor).Float64()

	return value / 100
}
