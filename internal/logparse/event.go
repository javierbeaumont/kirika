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

// Package logparse turns web-server access-log lines into a normalized Event. Each supported log format has its own
// parser.
package logparse

import (
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

// Event is one normalized access-log record. Fields kirika does not use are dropped.
type Event struct {
	ClientIP     string    // client address, without a port
	FirstPart    bool      // the range sent, or else the first one asked for, starts at byte 0
	HasUserAgent bool      // the log carries a User-Agent, empty or not
	Host         string    // vhost as VHost returns it
	Method       string    // HTTP method (GET, POST, ...)
	Path         string    // URI without its query string, its escapes as the log wrote them
	Referer      string    // Referer header, empty when logged as "-"
	Size         int64     // response size in bytes as the log counts it, never negative
	Status       int       // HTTP status code, 100-999, or 0 when the log has none
	Time         time.Time // request time, UTC, in years 1-9999
	UserAgent    string    // User-Agent header, empty when logged as "-"
}

// Returns an error for a field outside the range Event documents.
func (ev Event) check() error {
	switch {
	case ev.Size < 0:
		return errors.New("size is negative")
	case ev.Status != 0 && (ev.Status < 100 || ev.Status > 999):
		return errors.New("status is not a three-digit code")
	case ev.Time.Year() < 1 || ev.Time.Year() > 9999:
		return errors.New("time is outside years 1-9999")
	}

	return nil
}

// Returns a logged Referer or User-Agent as Event documents it. An NCSA log writes "-" for a header not sent, so a "-"
// counts as not sent in every format, as in AWStats:
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L19568
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L20369
func headerValue(logged string) string {
	if logged == "-" {
		return ""
	}

	return logged
}

// Returns a client address without its port, which changes with each connection, and an IPv6 address without its
// brackets.
func clientAddr(addr string) string {
	if h, _, err := net.SplitHostPort(addr); err == nil {
		return h
	}

	return unbracket(addr)
}

// Returns an IPv6 address written as "[addr]" without its brackets.
func unbracket(s string) string {
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		return s[1 : len(s)-1]
	}

	return s
}

// OtherHost replaces a host that is not a valid name or address with an optional port, such as one a scanner sends to a
// catch-all server block. No valid host can be it.
const OtherHost = "(other)"

// VHost returns a host without a name's final dot and without an empty or default port, 80 or 443. Any other port stays
// without its leading zeros, since it usually serves another site. An IPv6 address takes the form of RFC 5952, or that
// of the IPv4 address it maps, and loses its brackets when left without a port. A host that is not a valid name or
// address, or whose port is not a number from 1 to 65535, is OtherHost; an empty one stays empty, as its log names
// none.
func VHost(host string) string {
	if host == "" {
		return ""
	}

	name, port, ok := splitHost(host)
	if !ok {
		return OtherHost
	}

	portNumber, err := strconv.ParseUint(port, 10, 16)

	switch {
	case port == "" || err == nil && (portNumber == 80 || portNumber == 443):
		return name
	case err == nil && portNumber > 0:
		return net.JoinHostPort(name, strconv.FormatUint(portNumber, 10))
	default:
		return OtherHost
	}
}

// Returns the name or address of a host and its port, empty when it has none; ok is false when the host is not a valid
// name or address. A name loses its final dot and an IPv6 address takes the form VHost writes. Brackets hold an IPv6
// address, which may go without them when no port follows.
func splitHost(host string) (name, port string, ok bool) {
	if strings.HasPrefix(host, "[") {
		end := strings.IndexByte(host, ']')
		if end < 0 {
			return "", "", false
		}

		addr, err := netip.ParseAddr(host[1:end])
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return "", "", false
		}

		rest := host[end+1:]
		port, hasPort := strings.CutPrefix(rest, ":")

		return addr.Unmap().String(), port, hasPort || rest == ""
	}

	if strings.Count(host, ":") > 1 {
		addr, err := netip.ParseAddr(host)
		if err != nil || addr.Zone() != "" {
			return "", "", false
		}

		return addr.Unmap().String(), "", true
	}

	name, port, _ = strings.Cut(host, ":")
	if _, err := netip.ParseAddr(name); err == nil {
		return name, port, true // with no colon, an IPv4 address
	}

	name = strings.TrimSuffix(name, ".")

	return name, port, validName(name)
}

// Reports whether name is a valid host name (RFC 1035 and 1123): labels of 1 to 63 letters, digits, '-' or '_' joined
// by dots, none starting or ending with '-', in 253 bytes at most. The last label is not all digits (RFC 3696, section
// 2): such a name is an IPv4 address or invalid. RFC 1123 leaves out '_', which browsers and Go's resolver accept.
func validName(name string) bool {
	if name == "" || len(name) > 253 {
		return false
	}

	labels := strings.Split(name, ".")

	for _, label := range labels {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}

		for _, c := range []byte(label) {
			if !isAlnum(c) && c != '-' && c != '_' {
				return false
			}
		}
	}

	return strings.Trim(labels[len(labels)-1], "0123456789") != ""
}

// Reports whether c is an ASCII letter or digit.
func isAlnum(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9'
}
