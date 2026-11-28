// kirika: private analytics from HTTP access logs
//
// Copyright (C) 2026 Javier Beaumont <javierbeaumont@users.noreply.github.com>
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

package logparse

import (
	"strings"
	"testing"
)

func TestClientAddr(t *testing.T) {
	for in, want := range map[string]string{
		"":                 "",
		"192.0.2.1":        "192.0.2.1",
		"192.0.2.1:80":     "192.0.2.1",
		"2001:db8::1":      "2001:db8::1",
		"2001:db8::1]":     "2001:db8::1]",
		"[2001:db8::1":     "[2001:db8::1",
		"[2001:db8::1]":    "2001:db8::1",
		"[2001:db8::1]:80": "2001:db8::1",
		"client.example:1": "client.example",
	} {
		if got := clientAddr(in); got != want {
			t.Errorf("clientAddr(%q) = %q, want %q", in, got, want)
		}
	}
}

// VHost drops a default or empty port, a name's final dot, the brackets of an IPv6 address left without a port, and the
// leading zeros of a port. An IPv6 address takes the form of RFC 5952, or that of the IPv4 address it maps.
func TestVHost(t *testing.T) {
	for _, tc := range []struct{ host, want string }{
		{"", ""},
		{"123.example.com", "123.example.com"},
		{"192.0.2.1", "192.0.2.1"},
		{"192.0.2.1:8080", "192.0.2.1:8080"},
		{"1a.example", "1a.example"},
		{"2001:0DB8:0::1", "2001:db8::1"},
		{"::1", "::1"},
		{"::ffff:192.0.2.1", "192.0.2.1"},
		{"EXAMPLE.com", "EXAMPLE.com"},
		{"[2001:0db8:0::1]:8080", "[2001:db8::1]:8080"},
		{"[::1]", "::1"},
		{"[::1]:", "::1"},
		{"[::1]:08080", "[::1]:8080"},
		{"[::1]:443", "::1"},
		{"[::1]:8080", "[::1]:8080"},
		{"[::ffff:192.0.2.1]", "192.0.2.1"},
		{"[::ffff:192.0.2.1]:8080", "192.0.2.1:8080"},
		{"_a.example", "_a.example"},
		{"a-b.example", "a-b.example"},
		{"example.1a", "example.1a"},
		{"example.com", "example.com"},
		{"example.com.", "example.com"},
		{"example.com.:443", "example.com"},
		{"example.com.:8443", "example.com:8443"},
		{"example.com:", "example.com"},
		{"example.com:0443", "example.com"},
		{"example.com:080", "example.com"},
		{"example.com:08443", "example.com:8443"},
		{"example.com:443", "example.com"},
		{"example.com:65535", "example.com:65535"},
		{"example.com:80", "example.com"},
		{"example.com:8443", "example.com:8443"},
		{"localhost", "localhost"},
		{"my_app", "my_app"},
		{"xn--bcher-kva.example", "xn--bcher-kva.example"},
	} {
		if got := VHost(tc.host); got != tc.want {
			t.Errorf("VHost(%q) = %q, want %q", tc.host, got, tc.want)
		}
	}
}

// A host that is not a valid name or address with an optional port from 1 to 65535 is OtherHost; a name at the length
// limits is not.
func TestVHostOther(t *testing.T) {
	label := strings.Repeat("a", 63)
	name := label + "." + label + "." + label + "." + strings.Repeat("a", 61) // 253 bytes

	for _, host := range []string{
		"(none)",
		"(other)",
		"-a.example",
		".",
		".example",
		"01.2.3.4",
		"1.2.3.4.5",
		"123",
		"192.0.2.1.",
		"256.0.0.1",
		":80",
		"[192.0.2.1]",
		"[::1",
		"[::1].",
		"[::1]8080",
		"[::1]:http",
		"[::1]x",
		"[example.com]",
		"[fe80::1%25eth0]",
		"a\x00b",
		"a b.example",
		"a-.example",
		"a..example",
		"a/b",
		"a:b:c",
		name + "a",
		name + "a.",
		label + "a.example",
		"b\u00fccher.example",
		"example..",
		"example.123",
		"example.com:+80",
		"example.com:-1",
		"example.com:0",
		"example.com:00",
		"example.com:070000",
		"example.com:65536",
		"example.com:80:80",
		"example.com:http",
		"fe80::1%eth0",
	} {
		if got := VHost(host); got != OtherHost {
			t.Errorf("VHost(%q) = %q, want %q", host, got, OtherHost)
		}
	}

	for _, host := range []string{name, name + ".", label + ".example"} {
		if got := VHost(host); got != strings.TrimSuffix(host, ".") {
			t.Errorf("VHost(%q) = %q, want it without a final dot", host, got)
		}
	}
}
