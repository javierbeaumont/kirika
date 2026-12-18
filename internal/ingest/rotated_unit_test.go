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

package ingest

import (
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/logparse"
)

// The names logrotate's dateext gives a rotated access.log, with a date after a dash by default or, with its
// dateformat, after a dot.
var (
	datedName  = "access.log-" + base.Format("20060102")
	dottedName = "access.log." + base.Format("20060102")
)

// An escaped name matches only itself: *, ? and [ each in a class, and a backslash escaped.
func TestEscapeGlob(t *testing.T) {
	name := `a*b?c[d]e\f`
	if got := escapeGlob(name); got != `a[*]b[?]c[[]d]e\\f` {
		t.Errorf("escapeGlob(%q) = %q", name, got)
	}

	for _, other := range []string{name, "aXbYc[d]e\\f", "axbycde\\f"} {
		if ok, err := filepath.Match(escapeGlob(name), other); ok != (other == name) || err != nil {
			t.Errorf("escapeGlob(%q) matches %q: %v, %v", name, other, ok, err)
		}
	}
}

// A file's information with only its modification time.
type timedInfo struct {
	fs.FileInfo

	modified time.Time
}

func (i timedInfo) ModTime() time.Time { return i.modified }

// Rotated files order newer first by the time of their first dated line, whatever their names and modification times;
// then by modification time, then by name, the later first.
func TestNewerFirst(t *testing.T) {
	rotated := func(name string, firstHours, modifiedHours int) rotatedFile {
		return rotatedFile{
			info:  timedInfo{modified: base.Add(time.Duration(modifiedHours) * time.Hour)},
			name:  name,
			first: base.Add(time.Duration(firstHours) * time.Hour),
		}
	}

	nextDay := "access.log." + base.AddDate(0, 0, 1).Format("20060102")

	for _, tc := range []struct {
		a, b rotatedFile
		want int
	}{
		{rotated(dottedName, 1, 2), rotated(nextDay, 2, 1), 1},
		{rotated("access.log.2.gz", 1, 2), rotated("access.log.1", 2, 1), 1},
		{rotated("access.log.10", 1, 2), rotated("access.log.9", 2, 1), 1},
		{rotated("access.log.11", 1, 1), rotated("access.log.10", 2, 1), 1},
		{rotated("paco", 2, 1), rotated("pedro", 1, 2), -1},
		{rotated("access.log.1", 1, 2), rotated("access.log.2.gz", 1, 1), -1},
		{rotated(datedName, 1, 1), rotated("access.log-"+base.AddDate(0, 0, 1).Format("20060102"), 1, 1), 1},
	} {
		if got := newerFirst(tc.a, tc.b); got != tc.want {
			t.Errorf("newerFirst(%q, %q) = %d, want %d", tc.a.name, tc.b.name, got, tc.want)
		}
	}
}

// Of the compressed formats other than gzip, bzip2 wants its block size and block magic after "BZh", which a line of
// text may start with; xz and zstd their own magic.
func TestOtherCompression(t *testing.T) {
	for head, want := range map[string]bool{
		"BZh91AY&SY":       true,
		"BZh9":             false,
		"BZh9xxxxxx":       false,
		"BZhX1AY&SY":       false,
		"BZhang-pc":        false,
		"\xfd7zXZ\x00":     true,
		"\x28\xb5\x2f\xfd": true,
		"\x1f\x8b":         false,
		"192.0.2.1":        false,
	} {
		if got := otherCompression([]byte(head)); got != want {
			t.Errorf("otherCompression(%q) = %v, want %v", head, got, want)
		}
	}
}

// New takes a relative glob of rotated files from the log's escaped directory, and an absolute one as it is; with none
// it has none, and it refuses a malformed glob.
func TestNewRotated(t *testing.T) {
	path := filepath.Join(string(filepath.Separator)+"logs", "[a]", "access.log")
	dir := "/logs/[[]a]/"

	for _, tc := range []struct {
		rotated, want []string
	}{
		{nil, nil},
		{[]string{}, nil},
		{[]string{"old/*.gz", "/archive/access.log.*"}, []string{dir + "old/*.gz", "/archive/access.log.*"}},
	} {
		options := DefaultOptions()
		options.Rotated = tc.rotated

		logReader, err := New(nil, path, logparse.ParseNCSA, options)
		if err != nil {
			t.Fatalf("New with the globs %q: %v", tc.rotated, err)
		}

		if !slices.Equal(logReader.rotated, tc.want) {
			t.Errorf("New with the globs %q: %q; want %q", tc.rotated, logReader.rotated, tc.want)
		}
	}

	options := DefaultOptions()
	options.Rotated = []string{"access.log.["}

	if _, err := New(nil, path, logparse.ParseNCSA, options); !errors.Is(err, filepath.ErrBadPattern) {
		t.Errorf("New with a malformed glob: %v, want filepath.ErrBadPattern", err)
	}
}
