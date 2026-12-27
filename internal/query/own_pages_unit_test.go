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
	"testing"

	"github.com/javierbeaumont/kirika/internal/logparse"
)

// The own pages of a host are those of its whole name over HTTP, on any port and with or without "www.". An invalid
// host has none.
func TestOwnPage(t *testing.T) {
	for _, tc := range []struct {
		referrer, host string
		want           bool
	}{
		{"https://example.com/", "example.com", true},
		{"https://example.com", "example.com", true},
		{"http://example.com/a/b", "example.com", true},
		{"HTTPS://WWW.Example.COM/a", "example.com", true},
		{"https://example.com/", "www.example.com", true},
		{"https://www.example.com/", "www.example.com", true},
		{"https://example.com:443/", "example.com", true},
		{"http://example.com.:80/", "example.com", true},
		{"https://example.com:8443/", "example.com:8443", true},
		{"https://example.com:8443/", "example.com", true},
		{"https://example.com/", "example.com:8443", true},
		{"https://user:word@example.com/", "example.com", true},
		{"https://user@example.org@example.com/", "example.com", true},
		{"https://www.www.com/", "www.com", true},
		{"https://www.com/", "www.www.com", true},
		{"http://192.0.2.1/", "192.0.2.1", true},
		{"http://[2001:DB8::1]/", "2001:db8::1", true},
		{"http://[2001:db8::1]:8080/", "2001:db8::1", true},
		{"http://[2001:db8:0:0:0:0:0:1]/", "2001:db8::1", true},
		{"http://[2001:db8::1]/", "[2001:db8::1]:8080", true},
		{"http://[::ffff:c000:201]/", "192.0.2.1", true},
		{"http://[2001:db8::2]/", "2001:db8::1", false},
		{"https://example.com/@example.org", "example.org", false},
		{"https://example.community/", "example.com", false},
		{"https://example.com.example.org/", "example.com", false},
		{"https://blog.example.com/", "example.com", false},
		{"https://example.org/https://example.com/", "example.com", false},
		{"android-app://example.com/", "example.com", false},
		{"example.com", "example.com", false},
		{"//example.com/", "example.com", false},
		{"", "example.com", false},
		{"https:///", "(none)", false},
		{"https://(other)/", logparse.OtherHost, false},
	} {
		if got := ownPage(tc.referrer, withoutPort(tc.host)); got != tc.want {
			t.Errorf("%q is a page of %s: %t, want %t", tc.referrer, tc.host, got, tc.want)
		}
	}
}
