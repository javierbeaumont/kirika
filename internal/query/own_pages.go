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
	"net"
	"strings"

	"github.com/javierbeaumont/kirika/internal/kvstore"
	"github.com/javierbeaumont/kirika/internal/logparse"
)

// Reports whether referrer is a page of site, a host without its port. The name matches whole, on any port and with or
// without "www.", these two as in AWStats:
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L18559
func ownPage(referrer, site string) bool {
	scheme, rest, _ := strings.Cut(referrer, "://")
	if scheme = kvstore.Lowercase(scheme); scheme != "http" && scheme != "https" {
		return false
	}

	authority, _, _ := strings.Cut(rest, "/")
	authority = kvstore.Lowercase(authority[strings.LastIndexByte(authority, '@')+1:])

	// Rules out most other sites without the cost of VHost, but no IPv6 address, as one can be written in several ways.
	if !strings.HasPrefix(authority, "[") && !strings.Contains(authority, strings.TrimPrefix(site, "www.")) {
		return false
	}

	name := withoutPort(logparse.VHost(authority))

	return name != logparse.OtherHost && (name == site || name == "www."+site || "www."+name == site)
}

// Returns host, as logparse.VHost gives it, without its port.
func withoutPort(host string) string {
	// Most hosts have no port, and the error of SplitHostPort is slow to make.
	if !strings.Contains(host, ":") {
		return host
	}

	if name, _, err := net.SplitHostPort(host); err == nil {
		return name
	}

	return host
}
