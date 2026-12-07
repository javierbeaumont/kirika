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

package kvstore

import (
	"strings"
	"testing"
)

// The extension is the word characters of any script after the last dot, in lowercase and with its escapes decoded;
// anything else there leaves the path with none.
func TestExtension(t *testing.T) {
	for path, want := range map[string]string{
		"":               "",
		"/":              "",
		"/a":             "",
		"/a.":            "",
		"/a.b":           "b",
		"/A.PNG":         "png",
		"/a.abcdefg":     "abcdefg",
		"/a.b_9":         "b_9",
		"/a.b-c":         "",
		"/a.\u00f1":      "\u00f1",
		"/A.\u00d1":      "\u00f1",
		"/a.n\u0303":     "n\u0303",
		"/a.\u2160":      "\u2170",
		"/a.\u24b6":      "\u24d0",
		"/a.b\u203fc":    "b\u203fc",
		"/a.b\u200dc":    "b\u200dc",
		"/a.\u20ac":      "",
		"/a.\xff":        "",
		"/a.%C3%B1":      "\u00f1",
		"/a.b%E2%80%8Dc": "b\u200dc",
		"/A.%c3%91":      "\u00f1",
		"/a.p%6Eg":       "png",
		"/a.%E9":         "",
		"/a.b%2Fc":       "",
		"/a.b%":          "",
		"/a.b%2":         "",
		"/v1.2/docs":     "",
		"/x.tar.gz":      "gz",
		"/.htaccess":     "htaccess",
		".css":           "css",
		"/dir.d/file":    "",
		"png":            "",
	} {
		if got := extension(path); got != want {
			t.Errorf("extension(%q) = %q, want %q", path, got, want)
		}
	}
}

// An extension has no length limit.
func TestExtensionLength(t *testing.T) {
	long := strings.Repeat("a", 100)
	if got := extension("/a." + long); got != long {
		t.Errorf("extension of a %d-letter extension = %q, want it whole", len(long), got)
	}
}

// The file types the tests of isPage and notPageSet name.
var namedFileTypes = []string{
	"appimage", "atom", "avif", "css", "dll", "env", "exe", "flatpak", "flatpakref", "gz", "heic", "htaccess", "js",
	"json", "m3u8", "map", "mjs", "mp4", "otf", "pdf", "png", "rpm", "sha1", "sha256", "sig", "snap", "sql", "torrent",
	"ts", "ttf", "txt", "wasm", "webmanifest", "woff2", "xml", "yml", "zst",
}

// A path with no extension, or with one that the set does not hold, is a page, and one with an extension of the set is
// not. The extension is the one after the last dot, in any letter case.
func TestIsPage(t *testing.T) {
	notPage := map[string]bool{}
	for _, fileType := range namedFileTypes {
		notPage[fileType] = true
	}

	for path, want := range map[string]bool{
		"":                 true,
		"/":                true,
		"/blog/post":       true,
		"/blog/post-1":     true,
		"/v1.2":            true,
		"/index.html":      true,
		"/INDEX.HTML":      true,
		"/search.php":      true,
		"/app.css":         false,
		"/APP.JS":          false,
		"/feed.xml":        false,
		"/font.woff2":      false,
		"/logo.png":        false,
		"/photo.heic":      false,
		"/doc.pdf":         false,
		"/notes.txt":       false,
		"/video.mp4":       false,
		"/x.tar.gz":        false,
		"/pkgs/kirika.rpm": false,
		"/kirika.AppImage": false,
		"/kirika.flatpak":  false,
		"/kirika.snap":     false,
		"/kirika.tar.zst":  false,
		"/app.flatpakref":  false,
		"/setup.exe":       false,
		"/photo.avif":      false,
		"/live.m3u8":       false,
		"/live0.ts":        false,
		"/app.mjs":         false,
		"/app.wasm":        false,
		"/app.js.map":      false,
		"/font.ttf":        false,
		"/font.otf":        false,
		"/a.webmanifest":   false,
		"/feed.atom":       false,
		"/data.json":       false,
		"/lib.dll":         false,
		"/kirika.sig":      false,
		"/kirika.sha256":   false,
		"/lib.jar.sha1":    false,
		"/kirika.torrent":  false,
		"/.env":            false,
		"/.htaccess":       false,
		"/dump.sql":        false,
		"/config.yml":      false,
		"/pages.html/a.js": false,
	} {
		if got := isPage(path, notPage); got != want {
			t.Errorf("isPage(%q) = %v, want %v", path, got, want)
		}
	}
}

// The set holds the file types by default, and neither html, php nor a number. NotPages adds to the file types and
// Pages takes from both, in any letter case. Neither reaches another set.
func TestNotPageSet(t *testing.T) {
	notPage := notPageSet(nil, nil)

	for _, fileType := range namedFileTypes {
		if !notPage[fileType] {
			t.Errorf("the default set does not hold %q", fileType)
		}
	}

	for _, pageType := range []string{"", "2", "html", "php"} {
		if notPage[pageType] {
			t.Errorf("the default set holds %q", pageType)
		}
	}

	notPage = notPageSet([]string{"ACTION", "Txt", "\u00d1"}, []string{"JSON", "txt"})

	for extension, want := range map[string]bool{
		"": false, "action": true, "css": true, "json": false, "txt": false, "\u00f1": true,
	} {
		if got := notPage[extension]; got != want {
			t.Errorf("the set with both lists holds %q = %v, want %v", extension, got, want)
		}
	}

	if notPage = notPageSet(nil, nil); notPage["action"] || !notPage["json"] {
		t.Errorf("one set's lists reached the file types: action %v, json %v", notPage["action"], notPage["json"])
	}
}

// An empty NotPages entry leaves a path with no extension a page.
func TestIsPageEmptyEntry(t *testing.T) {
	if !isPage("/", setOf("")) {
		t.Error(`isPage("/") with an empty entry listed = false, want true`)
	}
}

// A path folds only when it ends in "/" and an index page, in the same case.
func TestFold(t *testing.T) {
	suffixes := []string{"/index.html", "/index.php"}

	for path, want := range map[string]string{
		"/index.html":     "/",
		"/blog/index.php": "/blog/",
		"/blog/":          "/blog/",
		"/INDEX.HTML":     "/INDEX.HTML",
		"/myindex.html":   "/myindex.html",
		"/index.html/":    "/index.html/",
		"index.html":      "index.html",
	} {
		if got := fold(path, suffixes); got != want {
			t.Errorf("fold(%q) = %q, want %q", path, got, want)
		}
	}
}

// A string is cut at the first of chars, and kept whole without any.
func TestCutAt(t *testing.T) {
	for _, tc := range []struct{ value, chars, want string }{
		{"/a?q", "?", "/a"},
		{"/a;s?q", "?;", "/a"},
		{"/a?q;s", "?;", "/a"},
		{"/a;s", "?", "/a;s"},
		{"/a", "?;", "/a"},
		{"?q", "?", ""},
		{"/a#f?q", "#?", "/a"},
		{"/a?q#f", "#?", "/a"},
	} {
		if got := cutAt(tc.value, tc.chars); got != tc.want {
			t.Errorf("cutAt(%q, %q) = %q, want %q", tc.value, tc.chars, got, tc.want)
		}
	}
}

// A change to the options returned does not reach the defaults.
func TestDefaultOptions(t *testing.T) {
	options := DefaultOptions()
	options.IndexPages[0] = "x"
	options.ValidCodes[0] = 0

	if defaults := DefaultOptions(); defaults.IndexPages[0] == "x" || defaults.ValidCodes[0] == 0 {
		t.Errorf("a change to the returned options reached the defaults: %+v", defaults)
	}
}
