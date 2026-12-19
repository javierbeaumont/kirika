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

//go:build integration

package ingest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
	"github.com/javierbeaumont/kirika/internal/logparse"
	"github.com/javierbeaumont/kirika/internal/uaclass"
	bolt "go.etcd.io/bbolt"
)

// Returns a store in UTC.
func openStore(t *testing.T) *kvstore.DB {
	t.Helper()

	return openZone(t, "UTC")
}

// Returns a store in zone in a fresh directory, closed when the test ends.
func openZone(t *testing.T, zone string) *kvstore.DB {
	t.Helper()

	return openAt(t, filepath.Join(t.TempDir(), "kirika.db"), zone)
}

// Returns the store at store in zone, closed when the test ends.
func openAt(t *testing.T, store, zone string) *kvstore.DB {
	t.Helper()

	db, err := kvstore.Open(store, time.Second, zone)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	return db
}

// Returns an NCSA Combined line of a request by client for path with method, answered with 200 at tm.
func ncsa(client, method, path string, tm time.Time) string {
	return fmt.Sprintf("%s - - [%s] \"%s %s HTTP/1.1\" 200 1 \"-\" \"Mozilla/5.0 (X11; Linux x86_64)\"", client,
		tm.Format("02/Jan/2006:15:04:05 -0700"), method, path)
}

// Returns n lines of GET requests at base, each with its newline, from distinct clients numbered from first.
func gets(first, n int) string {
	var b strings.Builder
	for i := first; i < first+n; i++ {
		b.WriteString(ncsa(fmt.Sprintf("10.0.%d.%d", i>>8&255, i&255), "GET", "/", base) + "\n")
	}

	return b.String()
}

// Writes text as the whole log at path.
func writeLog(t *testing.T, path, text string) {
	t.Helper()

	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// Appends text to the log at path.
func appendLog(t *testing.T, path, text string) {
	t.Helper()

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}

	if _, err := f.WriteString(text); err != nil {
		t.Fatalf("append to %s: %v", path, err)
	}

	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

// Returns the reader New returns, closed when the test ends.
func newReader(t *testing.T, db *kvstore.DB, path string, parse logparse.Parser, options Options) *Reader {
	t.Helper()

	logReader, err := New(db, path, parse, options)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	t.Cleanup(func() {
		if err := logReader.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	return logReader
}

// The glob of the tests' rotated files: logrotate's names of access.log, numbered or dated after a dot.
var rotatedGlobs = []string{"access.log.*"}

// Returns a reader of the NCSA log at path into db, with the default options, the default host h, the clock at base and
// rotatedGlobs.
func reader(t *testing.T, db *kvstore.DB, path string) *Reader {
	t.Helper()

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Now = func() time.Time { return base }
	options.Rotated = rotatedGlobs

	return newReader(t, db, path, logparse.ParseNCSA, options)
}

// Returns a reader as reader does, but parsing with parse and logging to logged at info level.
func loggedReader(t *testing.T, db *kvstore.DB, path string, parse logparse.Parser, logged *bytes.Buffer) *Reader {
	t.Helper()

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Log = slog.New(slog.NewTextHandler(logged, nil))
	options.Now = func() time.Time { return base }
	options.Rotated = rotatedGlobs

	return newReader(t, db, path, parse, options)
}

// Returns the logged warning that the log at path has no access line yet.
func noAccessWarning(path string) string {
	return `level=WARN msg="no access line yet, so a new reader starts the log over" path=` + path + "\n"
}

// Reads logReader, failing the test on error.
func read(t *testing.T, logReader *Reader) Result {
	t.Helper()

	result, _, err := logReader.Read(t.Context())
	if err != nil {
		t.Fatalf("Read: %v", err)
	}

	return result
}

// A read tells how many of its counted lines are pages with a client of a year the store had closed before their flush:
// none of a year their own flush closes, nor of the year after the last closed one.
func TestReadClosedYearPages(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 3)+ncsa("192.0.2.1", "GET", "/", base.AddDate(1, 1, 0))+"\n")

	options := DefaultOptions()
	options.Now = func() time.Time { return base.AddDate(1, 1, 0) }
	logReader := newReader(t, db, path, logparse.ParseNCSA, options)
	logReader.chunk = 2

	if got := read(t, logReader); got != (Result{Counted: 4}) {
		t.Errorf("Read = %+v, want 4 counted, no page of a closed year", got)
	}

	appendLog(t, path, gets(3, 3)+ncsa("192.0.2.2", "GET", "/", base.AddDate(1, 0, 0))+"\n"+
		ncsa("192.0.2.1", "GET", "/logo.png", base)+"\n")

	if got := read(t, logReader); got != (Result{Counted: 5, ClosedYearPages: 3}) {
		t.Errorf("Read = %+v, want 5 counted, 3 pages of a closed year", got)
	}
}

// A chunk whose page closes a year makes that year's pages in the next chunks pages of a closed year, which a read
// stopped after their flush still counts.
func TestChunksClosedYearPages(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, ncsa("192.0.2.1", "GET", "/", base.AddDate(1, 1, 0))+"\n"+gets(0, 3))

	options := DefaultOptions()
	options.Now = func() time.Time { return base.AddDate(1, 1, 0) }
	logReader := newReader(t, db, path, logparse.ParseNCSA, options)
	logReader.chunk = 2

	// The checks before the four lines.
	got, _, err := logReader.Read(&countdown{Context: t.Context(), n: 4})
	if got != (Result{Counted: 4, ClosedYearPages: 2}) || !errors.Is(err, context.Canceled) {
		t.Errorf("stopped Read = %+v, %v; want 4 counted, 2 pages of a closed year, context.Canceled", got, err)
	}
}

// A read returns the days that each of its flushes changed, a stopped one those of the chunks it flushed, and a read
// that changes no day, with a flush or not, returns none.
func TestChunksChanged(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")

	// Requests for files, which open no visit to end later.
	var text string
	for i, days := range []int{0, 0, 1, 1, 2} {
		text += ncsa(fmt.Sprintf("192.0.2.%d", i), "GET", "/logo.png", base.AddDate(0, 0, days)) + "\n"
	}

	writeLog(t, path, text)

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Now = func() time.Time { return base.AddDate(0, 0, 2) }
	logReader := newReader(t, db, path, logparse.ParseNCSA, options)
	logReader.chunk = 2

	day := func(days int) string { return base.AddDate(0, 0, days).Format("2006-01-02") }

	// The checks before the three lines: the third is read, not flushed.
	_, got, err := logReader.Read(&countdown{Context: t.Context(), n: 3})
	if want := (kvstore.Changes{"h": {day(0): true}}); !reflect.DeepEqual(got, want) ||
		!errors.Is(err, context.Canceled) {
		t.Errorf("stopped Read changed %v, %v; want %v, context.Canceled", got, err, want)
	}

	for _, want := range []kvstore.Changes{{"h": {day(1): true, day(2): true}}, nil} {
		if _, got, err := logReader.Read(t.Context()); !reflect.DeepEqual(got, want) || err != nil {
			t.Errorf("Read changed %v, %v; want %v, nil", got, err, want)
		}
	}

	// A dropped line, whose flush writes only the log's state.
	appendLog(t, path, ncsa("192.0.2.5", "TRACE", "/", base)+"\n")

	if got, changed, err := logReader.Read(t.Context()); got != (Result{Dropped: 1}) || changed != nil || err != nil {
		t.Errorf("Read of a dropped line = %+v, %v, %v; want 1 dropped, nil, nil", got, changed, err)
	}
}

// Returns the counters of host h in 2000 under filter.
func totals(t *testing.T, db *kvstore.DB, filter kvstore.Filter) kvstore.Counts {
	t.Helper()

	var sum kvstore.Counts

	err := db.View(func(snapshot *kvstore.Snapshot) (err error) {
		sum, err = snapshot.Totals("h", "2000", filter)

		return err
	})
	if err != nil {
		t.Fatalf("Totals: %v", err)
	}

	return sum
}

// Returns the hits of host h in 2000.
func hits(t *testing.T, db *kvstore.DB) int64 {
	t.Helper()

	return totals(t, db, kvstore.Filter{}).Hits
}

// A read counts each new line once, under the default host: the next one goes on after the last line read, and finds
// nothing until the log grows.
func TestRead(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 3))
	r := reader(t, db, path)

	for _, tc := range []struct {
		grow string
		want Result
		hits int64
	}{
		{"", Result{Counted: 3}, 3},
		{"", Result{}, 3},
		{gets(3, 2), Result{Counted: 2}, 5},
		{"", Result{}, 5},
	} {
		appendLog(t, path, tc.grow)

		if got := read(t, r); got != tc.want || hits(t, db) != tc.hits {
			t.Errorf("after %d more bytes: %+v, %d hits; want %+v, %d", len(tc.grow), got, hits(t, db), tc.want,
				tc.hits)
		}
	}
}

// A log the path holds anew is read from its start, whether it grew past the old offset, is shorter or is empty, and so
// is a log in the place of a missing one.
func TestReadNewLog(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	logReader := reader(t, db, path)

	if _, _, err := logReader.Read(t.Context()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Read of a missing log: %v, want os.ErrNotExist", err)
	}

	for _, tc := range []struct {
		log  string
		want int
	}{
		{gets(0, 3), 3},
		{gets(100, 5), 5},
		{gets(200, 1), 1},
		{"", 0},
		{gets(300, 2), 2},
	} {
		writeLog(t, path, tc.log)

		if got := read(t, logReader); got.Counted != tc.want {
			t.Errorf("a new log of %d bytes: %d lines counted, want %d", len(tc.log), got.Counted, tc.want)
		}
	}

	if got := hits(t, db); got != 11 {
		t.Errorf("hits = %d, want 11", got)
	}
}

// A last line with no newline waits for the next read, and then counts once.
func TestReadPartialLine(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	whole := gets(1, 1)
	writeLog(t, path, gets(0, 1)+whole[:20])
	logReader := reader(t, db, path)

	if got := read(t, logReader); got != (Result{Counted: 1}) {
		t.Errorf("Read with a line cut = %+v, want 1 counted", got)
	}

	appendLog(t, path, whole[20:])

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("Read of the rest = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}
}

// A log whose lines end with CRLF reads and resumes as one with LF.
func TestReadCRLF(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	crlf := func(text string) string { return strings.ReplaceAll(text, "\n", "\r\n") }
	writeLog(t, path, crlf(gets(0, 2)))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, crlf(gets(2, 1)))

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 3 {
		t.Errorf("Read after CRLF lines = %+v, %d hits; want 1 counted, 3 hits", got, hits(t, db))
	}
}

// A read that ends on a line longer than 1 MiB goes on after it.
func TestReadLongLastLine(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1)+strings.Repeat("x", maxLine+1)+"\n")
	logReader := reader(t, db, path)

	if got := read(t, logReader); got != (Result{Counted: 1, TooLong: 1}) {
		t.Errorf("first Read = %+v, want 1 counted and 1 too long", got)
	}

	appendLog(t, path, gets(1, 1))

	if got := read(t, logReader); got != (Result{Counted: 1}) {
		t.Errorf("next Read = %+v, want 1 counted", got)
	}
}

// Reads a log with a counted line, one of each fate not counted but notAccess, a line dated 24 hours ahead of the read,
// one a second later and one before the year 1000. Returns its lines, what the read counted and its debug reports.
func readReasons(t *testing.T) (lines []string, got Result, logged string) {
	t.Helper()

	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	lines = []string{
		ncsa("192.0.2.1", "GET", "/", base),
		"",
		"\x00" + ncsa("192.0.2.1", "GET", "/", base),
		strings.Repeat("x", maxLine+1),
		"192.0.2.1 garbage",
		ncsa("192.0.2.1", "TRACE", "/", base),
		ncsa("192.0.2.1", "GET", "/", base.Add(24*time.Hour)),
		ncsa("192.0.2.1", "GET", "/", base.Add(24*time.Hour+time.Second)),
		ncsa("192.0.2.1", "GET", "/", base.AddDate(-1001, 0, 0)),
	}
	writeLog(t, path, strings.Join(lines, "\n")+"\n")

	var reports bytes.Buffer

	options := DefaultOptions()
	options.Log = slog.New(slog.NewTextHandler(&reports, &slog.HandlerOptions{Level: slog.LevelDebug}))
	options.Now = func() time.Time { return base }

	got = read(t, newReader(t, db, path, logparse.ParseNCSA, options))

	return lines, got, reports.String()
}

// Each line of a read adds to the counter of its fate. A line dated 24 hours ahead of the read counts, and one a second
// later does not.
func TestReadReasonsCounted(t *testing.T) {
	_, got, _ := readReasons(t)

	want := Result{Counted: 2, Blank: 1, Dropped: 1, Malformed: 1, Binary: 1, TooLong: 1, BadDate: 2}
	if got != want {
		t.Errorf("Read = %+v, want %+v", got, want)
	}
}

// Each line not counted is told once at debug level with its number, offset and reason; a counted one, even dated 24
// hours ahead of the read, is not told.
func TestReadReasonsTold(t *testing.T) {
	lines, _, logged := readReasons(t)
	offset := 0

	for i, text := range lines {
		want := 1
		if i == 0 || i == 6 {
			want = 0
		}

		if told := strings.Count(logged, fmt.Sprintf("line=%d offset=%d ", i+1, offset)); told != want {
			t.Errorf("%d reports of line %d at offset %d, want %d", told, i+1, offset, want)
		}

		offset += len(text) + 1
	}

	for _, reason := range []string{
		"blank", "binary", "longer than 1 MiB", "malformed", "method not counted",
		"dated more than 24 hours ahead or out of years 1000-9999", "method=TRACE", "error=",
	} {
		if !strings.Contains(logged, reason) {
			t.Errorf("no report says %q", reason)
		}
	}
}

// No report of a line not counted holds its client address.
func TestReadReasonsNoClient(t *testing.T) {
	if _, _, logged := readReasons(t); strings.Contains(logged, "192.0.2.1") {
		t.Errorf("a report holds a client address:\n%s", logged)
	}
}

// A line keeps its number from the start of its log across reads, in the reports and the state, and a new log numbers
// its lines from 1 again.
func TestReadLineNumbers(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 2))

	var logged bytes.Buffer

	options := DefaultOptions()
	options.Log = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	options.Now = func() time.Time { return base }

	logReader := newReader(t, db, path, logparse.ParseNCSA, options)

	for _, tc := range []struct {
		name, log         string
		grow              bool
		badLine, lastLine int64
	}{
		{"the first read", "", true, 0, 2},
		{"the next read", "garbage\n", true, 3, 3},
		{"a new log", "garbage\n" + gets(5, 1), false, 1, 2},
	} {
		logged.Reset()

		if tc.grow {
			appendLog(t, path, tc.log)
		} else {
			writeLog(t, path, tc.log)
		}

		read(t, logReader)

		if tc.badLine != 0 && !strings.Contains(logged.String(), fmt.Sprintf("line=%d ", tc.badLine)) {
			t.Errorf("%s: no report of line %d in %q", tc.name, tc.badLine, logged.String())
		}

		if state, _, err := db.State(logReader.path); err != nil || state.Line != tc.lastLine {
			t.Errorf("%s: state at line %d, %v; want %d", tc.name, state.Line, err, tc.lastLine)
		}
	}
}

// The first read of a path fails and writes nothing when it finds an unreadable line and none counted or dropped, and
// its error names the first unreadable line and why. With only blank lines, it writes nothing either, and warns.
func TestFirstRead(t *testing.T) {
	const refused = "ingest: no readable line in the first read of a log; "

	for _, tc := range []struct {
		name, log, err string
		state, warned  bool
	}{
		{"empty", "", "", false, false},
		{"blank", "\n\n", "", false, true},
		{
			"malformed", "\ngarbage\n\x00\n", refused + "line 2 is malformed: ncsa: ident is missing at offset 7",
			false, false,
		},
		{"binary", "\x00\n", refused + "line 1 is binary", false, false},
		{"too long", strings.Repeat("x", maxLine+1) + "\n", refused + "line 1 is longer than 1 MiB", false, false},
		{
			"dated ahead", ncsa("192.0.2.1", "GET", "/", base.Add(2*ahead)) + "\n",
			refused + "line 1 is dated more than 24 hours ahead or out of years 1000-9999", false, false,
		},
		{"malformed and a counted one", "garbage\n" + gets(0, 1), "", true, false},
		{"malformed and a dropped one", "garbage\n" + ncsa("192.0.2.1", "TRACE", "/", base) + "\n", "", true, false},
	} {
		db := openStore(t)
		path := filepath.Join(t.TempDir(), "access.log")
		writeLog(t, path, tc.log)

		var logged bytes.Buffer

		_, _, err := loggedReader(t, db, path, logparse.ParseNCSA, &logged).Read(t.Context())
		if got := fmt.Sprint(err); tc.err == "" && err != nil || tc.err != "" && (got != tc.err ||
			!errors.Is(err, ErrUnreadable)) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.err)
		}

		if _, ok, err := db.State(path); err != nil || ok != tc.state {
			t.Errorf("%s: a state %v, %v; want %v", tc.name, ok, err, tc.state)
		}

		if warned := strings.Contains(logged.String(), noAccessWarning(path)); warned != tc.warned {
			t.Errorf("%s: warned %v, want %v", tc.name, warned, tc.warned)
		}
	}
}

// A first read that writes nothing leaves the path without a state, and the reader's next read goes on after the lines
// it took: after blank lines, an unreadable one fails it, again at each read, and a readable one then counts and gives
// the path a state, which the next read goes by. In chunks of a line, the reads before the readable one flush nothing.
func TestFirstReadAgain(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "\n")
	logReader := reader(t, db, path)
	logReader.chunk = 1

	if got := read(t, logReader); got != (Result{Blank: 1}) {
		t.Errorf("Read of a blank line = %+v, want 1 blank", got)
	}

	appendLog(t, path, "\n")

	if got := read(t, logReader); got != (Result{Blank: 1}) {
		t.Errorf("Read of one more blank line = %+v, want 1 blank", got)
	}

	appendLog(t, path, "garbage\n")

	for range 2 {
		got, _, err := logReader.Read(t.Context())
		if got != (Result{}) || !errors.Is(err, ErrUnreadable) || !strings.Contains(fmt.Sprint(err),
			"line 3 is malformed") {
			t.Errorf("Read of an unreadable line = %+v, %v; want nothing and ErrUnreadable for line 3", got, err)
		}
	}

	if _, ok, err := db.State(path); ok || err != nil {
		t.Errorf("a state before a readable line %v, %v; want none", ok, err)
	}

	appendLog(t, path, gets(0, 1))

	if got := read(t, logReader); got != (Result{Counted: 1, Malformed: 1}) || hits(t, db) != 1 {
		t.Errorf("Read of a readable line = %+v, %d hits; want 1 counted, 1 malformed, 1 hit", got, hits(t, db))
	}

	if got := read(t, logReader); got != (Result{}) || hits(t, db) != 1 {
		t.Errorf("Read once the path has a state = %+v, %d hits; want nothing, 1 hit", got, hits(t, db))
	}
}

// The place in a log with no state yet is the reader's alone: a new reader starts the log over, and so does the same
// one once closed. A read with no new line or stopped keeps it.
func TestFirstReadPlace(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "\n")
	logReader := reader(t, db, path)

	for _, want := range []Result{{Blank: 1}, {}} {
		if got := read(t, logReader); got != want {
			t.Errorf("Read = %+v, want %+v", got, want)
		}
	}

	appendLog(t, path, "\n\n")

	// The check before the first new line.
	if got, _, err := logReader.Read(&countdown{Context: t.Context(), n: 1}); got != (Result{}) || !errors.Is(err,
		context.Canceled) {
		t.Errorf("stopped Read = %+v, %v; want nothing, context.Canceled", got, err)
	}

	if got := read(t, logReader); got != (Result{Blank: 2}) {
		t.Errorf("Read after a stopped one = %+v, want 2 blank", got)
	}

	if got := read(t, reader(t, db, path)); got != (Result{Blank: 3}) {
		t.Errorf("a new reader's Read = %+v, want 3 blank", got)
	}

	if err := logReader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := read(t, logReader); got != (Result{Blank: 3}) {
		t.Errorf("Read once closed = %+v, want 3 blank", got)
	}
}

// A reader's place in a log with no state is not looked for among the rotated files, as a stored state is: after that
// log is deleted, the reader takes the next one from its start and no rotated file.
func TestFirstReadDeleted(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "\n")
	logReader := reader(t, db, path)
	read(t, logReader)
	writeLog(t, path+".1", "\n\n\n") // it starts as the log does

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	read(t, logReader)
	writeLog(t, path, "\n")

	if got := read(t, logReader); got != (Result{Blank: 1}) {
		t.Errorf("Read of the next log = %+v, want 1 blank", got)
	}
}

// A first read of entries that are not accesses, as in Caddy's runtime log, writes nothing and warns. Later reads warn
// no more and take only the new lines; the last counts an access line.
func TestFirstReadNotAccess(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "caddy.log")
	runtimeEntry := `{"level":"info","logger":"tls","msg":"cleaning storage unit"}` + "\n"
	writeLog(t, path, runtimeEntry)

	var logged bytes.Buffer

	logReader := loggedReader(t, db, path, logparse.ParseCaddyJSON, &logged)

	for range 2 {
		if got := read(t, logReader); got != (Result{NotAccess: 1}) {
			t.Errorf("Read = %+v, want 1 not an access", got)
		}

		appendLog(t, path, runtimeEntry)
	}

	appendLog(t, path, `{"ts":946684800,"request":{"method":"GET","uri":"/","host":"h","remote_ip":"192.0.2.1"},`+
		`"status":200}`+"\n")

	if got := read(t, logReader); got != (Result{Counted: 1, NotAccess: 1}) || hits(t, db) != 1 {
		t.Errorf("third read = %+v, %d hits; want 1 counted, 1 not an access and 1 hit", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), noAccessWarning(path)); warnings != 1 {
		t.Errorf("%d warnings of no access line, want 1:\n%s", warnings, logged.String())
	}
}

// A line in the year 10000 of the store's zone is unreadable: its nine-digit day key would break Hosts for the whole
// store.
func TestReadYear10000(t *testing.T) {
	db := openZone(t, "Pacific/Kiritimati")
	path := filepath.Join(t.TempDir(), "access.log")
	end := base.AddDate(8000, 0, 0).Add(-14 * time.Hour) // the first instant of the year 10000 in the store's zone
	writeLog(t, path, ncsa("192.0.2.1", "GET", "/", end.Add(-time.Second))+"\n"+ncsa("192.0.2.1", "GET", "/", end)+"\n")

	options := DefaultOptions()
	options.Now = func() time.Time { return end }

	if got := read(t, newReader(t, db, path, logparse.ParseNCSA, options)); got != (Result{Counted: 1, BadDate: 1}) {
		t.Errorf("Read = %+v, want 1 counted and 1 badly dated", got)
	}

	err := db.View(func(snapshot *kvstore.Snapshot) error {
		_, err := snapshot.Hosts()

		return err
	})
	if err != nil {
		t.Errorf("Hosts: %v", err)
	}
}

// Once the path has a state, a read skips unreadable lines with none readable and goes on after them, and so does the
// read of a new log in its place.
func TestReadSkipsUnreadable(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)

	for _, tc := range []struct {
		name string
		log  func()
		want Result
	}{
		{"lines appended", func() { appendLog(t, path, strings.Repeat("garbage\n", 100)) }, Result{Malformed: 100}},
		{"no new line", func() {}, Result{}},
		{"a new log", func() { writeLog(t, path, "junk\n") }, Result{Malformed: 1}},
		{"no new line in it", func() {}, Result{}},
	} {
		tc.log()

		if got := read(t, logReader); got != tc.want {
			t.Errorf("%s: Read = %+v, want %+v", tc.name, got, tc.want)
		}
	}

	if got := hits(t, db); got != 1 {
		t.Errorf("hits = %d, want 1", got)
	}
}

// A context that ends after its first n checks.
type countdown struct {
	context.Context

	n int
}

func (c *countdown) Err() error {
	if c.n--; c.n < 0 {
		return context.Canceled
	}

	return nil
}

// A read whose context ends stops before its next line, writes nothing past its last flush and counts no line it did
// not flush.
func TestReadStopped(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 3))
	logReader := reader(t, db, path)

	for _, checks := range []int{0, 2} {
		result, _, err := logReader.Read(&countdown{Context: t.Context(), n: checks})
		if result != (Result{}) || !errors.Is(err, context.Canceled) {
			t.Errorf("Read stopped after %d checks = %+v, %v; want nothing, context.Canceled", checks, result, err)
		}
	}

	if _, ok, err := db.State(path); ok || err != nil || hits(t, db) != 0 {
		t.Errorf("the stopped reads wrote: a state %v, %v, %d hits", ok, err, hits(t, db))
	}

	if got := read(t, logReader); got != (Result{Counted: 3}) {
		t.Errorf("next Read = %+v, want 3 counted", got)
	}
}

// A read flushes every chunk lines, each flush with its state: one stopped keeps what it flushed, counts only those
// lines, and the next goes on after it.
func TestChunks(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 5))
	logReader := reader(t, db, path)
	logReader.chunk = 2

	// The checks before the first three lines.
	result, _, err := logReader.Read(&countdown{Context: t.Context(), n: 3})
	if result != (Result{Counted: 2}) || !errors.Is(err, context.Canceled) || hits(t, db) != 2 {
		t.Errorf("stopped Read = %+v, %v, %d hits; want 2 counted, context.Canceled, 2 hits", result, err, hits(t, db))
	}

	if got := read(t, logReader); got != (Result{Counted: 3}) || hits(t, db) != 5 {
		t.Errorf("next Read = %+v, %d hits; want 3 counted, 5 hits", got, hits(t, db))
	}
}

// A first read flushes no chunk before a readable line, so one of unreadable lines alone still writes nothing. Once the
// path has a state, a read flushes its chunks of unreadable lines too.
func TestChunksUnreadable(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "garbage\ngarbage\ngarbage\n")
	logReader := reader(t, db, path)
	logReader.chunk = 2

	if _, _, err := logReader.Read(t.Context()); !errors.Is(err, ErrUnreadable) {
		t.Errorf("first Read = %v, want ErrUnreadable", err)
	}

	if _, ok, err := db.State(path); ok || err != nil {
		t.Errorf("a state after the first read %v, %v; want none", ok, err)
	}

	appendLog(t, path, gets(0, 1))
	read(t, logReader)
	appendLog(t, path, "garbage\ngarbage\ngarbage\n")

	// The checks before the first two lines.
	result, _, err := logReader.Read(&countdown{Context: t.Context(), n: 2})
	if result != (Result{Malformed: 2}) || !errors.Is(err, context.Canceled) {
		t.Errorf("stopped Read = %+v, %v; want 2 malformed, context.Canceled", result, err)
	}

	if got := read(t, logReader); got != (Result{Malformed: 1}) {
		t.Errorf("next Read = %+v, want 1 malformed after the 2 flushed", got)
	}
}

// A first read whose first chunk holds no readable line flushes at its first readable line.
func TestChunksLateReadable(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "garbage\ngarbage\n"+gets(0, 2))
	logReader := reader(t, db, path)
	logReader.chunk = 2

	// The checks before the four lines.
	result, _, err := logReader.Read(&countdown{Context: t.Context(), n: 4})
	if result != (Result{Counted: 1, Malformed: 2}) || !errors.Is(err, context.Canceled) || hits(t, db) != 1 {
		t.Errorf("stopped Read = %+v, %v, %d hits; want 1 counted, 2 malformed, context.Canceled, 1 hit", result, err,
			hits(t, db))
	}
}

// A chunk flushed in the new log after a rotation lets the old file go: a read stopped after it goes on in the new log.
func TestChunksRotate(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	logReader.chunk = 2
	read(t, logReader)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, gets(2, 3))

	// The checks before the old file's line, its end and the new log's first two lines.
	result, _, err := logReader.Read(&countdown{Context: t.Context(), n: 4})
	if result != (Result{Counted: 2}) || !errors.Is(err, context.Canceled) || hits(t, db) != 3 {
		t.Errorf("stopped Read = %+v, %v, %d hits; want 2 counted, context.Canceled, 3 hits", result, err, hits(t, db))
	}

	if count := opened(t, path+".1"); count != 0 {
		t.Errorf("the old file is open %d times after the chunk, want 0", count)
	}

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 5 {
		t.Errorf("next Read = %+v, %d hits; want 2 counted, 5 hits", got, hits(t, db))
	}
}

// A chunk whose flush fails in the new log after a rotation keeps the old file.
func TestChunksRotateFlushError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	db := corruptStore(t, filepath.Join(dir, "kirika.db"), base.AddDate(0, 0, 1))
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	logReader.chunk = 2
	read(t, logReader)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, ncsa("192.0.2.1", "GET", "/", base.AddDate(0, 0, 1))+"\n")

	if _, _, err := logReader.Read(t.Context()); err == nil {
		t.Error("Read onto a corrupt store: no error")
	}

	if count := opened(t, path+".1"); count != 1 {
		t.Errorf("the old file is open %d times after the failed chunk, want 1", count)
	}
}

// A reader keeps the log it opened even when its first read finds no line, so a rotation before the next read loses
// nothing that log gained.
func TestRotateAfterEmptyRead(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "")
	logReader := reader(t, db, path)

	if got := read(t, logReader); got != (Result{}) {
		t.Errorf("Read of an empty log = %+v, want nothing", got)
	}

	appendLog(t, path, gets(0, 1))
	rename(t, path, path+".1")
	writeLog(t, path, gets(1, 1))

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 2 {
		t.Errorf("Read after the rotation = %+v, %d hits; want 2 counted, 2 hits", got, hits(t, db))
	}
}

// A log rotated in with no line yet is the one a read keeps, so a second rotation before the next read loses nothing
// that log gained.
func TestRotateTwice(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	read(t, logReader)
	appendLog(t, path, gets(1, 2))
	rename(t, path+".1", path+".2")
	rename(t, path, path+".1")
	writeLog(t, path, gets(3, 1))

	if got := read(t, logReader); got != (Result{Counted: 3}) || hits(t, db) != 4 {
		t.Errorf("Read after the second rotation = %+v, %d hits; want 3 counted, 4 hits", got, hits(t, db))
	}
}

// A read that takes lines flushes them even when it leaves the state as it was, whether or not it flushed a chunk
// before: a log moved to that gained only a line equal to the last of the log before, and was rotated in its turn.
func TestRotateSameState(t *testing.T) {
	for _, lines := range []int{chunk, 1} {
		db := openStore(t)
		path := filepath.Join(t.TempDir(), "access.log")
		writeLog(t, path, gets(0, 1))
		logReader := reader(t, db, path)
		logReader.chunk = lines
		read(t, logReader)
		rename(t, path, path+".1")
		writeLog(t, path, "")
		read(t, logReader)
		appendLog(t, path, gets(0, 1))
		rename(t, path+".1", path+".2")
		rename(t, path, path+".1")
		writeLog(t, path, "")

		if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 2 {
			t.Errorf("chunks of %d: Read after the second rotation = %+v, %d hits; want 1 counted, 2 hits", lines, got,
				hits(t, db))
		}

		want := noLineState(t, 1)
		if state, _, err := db.State(path); state != want || err != nil {
			t.Errorf("chunks of %d: state after the second rotation = %+v, %v; want %+v", lines, state, err, want)
		}
	}
}

// With no state yet, a read after a rotation takes what the old log gained after the reader's place, then the new log,
// which it keeps: the next read goes on in it.
func TestRotateNoState(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "\n")
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, "\n")
	rename(t, path, path+".1")
	writeLog(t, path, "\n\n")

	for _, want := range []Result{{Blank: 3}, {}} {
		if got := read(t, logReader); got != want {
			t.Errorf("Read = %+v, want %+v", got, want)
		}

		if count := opened(t, path+".1"); count != 0 {
			t.Errorf("the old file is open %d times after the read, want 0", count)
		}
	}
}

// Returns the state of no line read that keeps the last line of gets(0, lines), dated base.
func noLineState(t *testing.T, lines int) kvstore.LogState {
	t.Helper()

	last, _, _, err := next(bufio.NewReader(strings.NewReader(gets(lines-1, 1))), 0)
	if err != nil {
		t.Fatalf("next: %v", err)
	}

	return kvstore.LogState{Offset: int64(len(gets(0, lines-1))), Sum: last.sum, Unix: base.Unix()}
}

// A state of no line read takes the log from its start, even when its first line has the state's checksum.
func TestReadNoLineState(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))

	batch := db.NewBatch(kvstore.DefaultOptions())
	batch.SetState(path, noLineState(t, 1))

	if _, _, err := db.Flush(batch); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 1}) {
		t.Errorf("Read = %+v, want 1 counted", got)
	}
}

// A failed read of a deleted log keeps it, so the next read takes the rest.
func TestDeletedStopped(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(1, 2))

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	// The check before the first line it gained.
	if _, _, err := logReader.Read(&countdown{Context: t.Context(), n: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped Read: %v, want context.Canceled", err)
	}

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("next Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}
}

// A failed read releases the log it opened.
func TestReadFailedCloses(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, "garbage\n")

	if _, _, err := reader(t, db, path).Read(t.Context()); !errors.Is(err, ErrUnreadable) {
		t.Fatalf("Read: %v, want ErrUnreadable", err)
	}

	if count := opened(t, path); count != 0 {
		t.Errorf("the log is open %d times after a failed read, want 0", count)
	}
}

// After a rotation into a log with no whole line yet, a read records that log with no line read and the old file's last
// line read, keeps the new log and lets the old file go, whether or not it took lines of the old file. Once the new log
// has whole lines, the next read takes them all, even when that log begins as the old one did.
func TestRotateNoWholeLine(t *testing.T) {
	for _, gained := range []int{0, 1} {
		db := openStore(t)
		path := filepath.Join(t.TempDir(), "access.log")
		writeLog(t, path, gets(0, 1))
		logReader := reader(t, db, path)
		read(t, logReader)
		appendLog(t, path, gets(1, gained))
		rename(t, path, path+".1")
		writeLog(t, path, strings.TrimSuffix(gets(0, 1), "\n")) // the old log's first line, with no newline yet

		got, old, current := read(t, logReader), opened(t, path+".1"), opened(t, path)
		if got != (Result{Counted: gained}) || old != 0 || current != 1 {
			t.Errorf("%d gained: Read of a new log with no whole line = %+v, the old file open %d times and the new "+
				"one %d; want %d counted, 0 and 1", gained, got, old, current, gained)
		}

		want := noLineState(t, 1+gained)
		if state, _, err := db.State(path); state != want || err != nil {
			t.Errorf("%d gained: state after the rotation = %+v, %v; want %+v", gained, state, err, want)
		}

		appendLog(t, path, "\n"+gets(1, 1))

		if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != int64(3+gained) {
			t.Errorf("%d gained: next Read = %+v, %d hits; want 2 counted, %d hits", gained, got, hits(t, db), 3+gained)
		}
	}
}

// A read after a rotation by rename takes what the old file gained, then the new log from its start, even when it
// begins as the old one did, and goes on in the new one; what the old file gains after that is lost.
func TestRotateRename(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 2))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(2, 1))
	rename(t, path, path+".1")
	writeLog(t, path, gets(0, 3))

	if got := read(t, logReader); got != (Result{Counted: 4}) || hits(t, db) != 6 {
		t.Errorf("Read after the rotation = %+v, %d hits; want 4 counted, 6 hits", got, hits(t, db))
	}

	appendLog(t, path+".1", gets(5, 1))
	appendLog(t, path, gets(6, 1))

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 7 {
		t.Errorf("next Read = %+v, %d hits; want 1 counted, 7 hits", got, hits(t, db))
	}
}

// After a rotation by rename, while the path names no file, a read fails and keeps the old file; so does a read stopped
// in the new log. The next read takes what the old file gained, then the new log.
func TestRotateFailed(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".1")

	if _, _, err := logReader.Read(t.Context()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Read with no log at the path: %v, want os.ErrNotExist", err)
	}

	writeLog(t, path, gets(2, 1))

	// The checks before the old file's line, its end and the new log's line.
	result, _, err := logReader.Read(&countdown{Context: t.Context(), n: 3})
	if result != (Result{}) || !errors.Is(err, context.Canceled) {
		t.Errorf("Read stopped in the new log = %+v, %v; want nothing, context.Canceled", result, err)
	}

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("next Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}
}

// While the path names no file, a read takes what a deleted log gained and releases it. The next read fails; once a new
// log is there, a read takes it from its start.
func TestDeleted(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(1, 1))

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if count := opened(t, path+" (deleted)"); count != 1 {
		t.Errorf("the deleted log is open %d times before the read, want 1", count)
	}

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("Read of the deleted log = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}

	if count := opened(t, path+" (deleted)"); count != 0 {
		t.Errorf("the deleted log is open %d times after the read, want 0", count)
	}

	if _, _, err := logReader.Read(t.Context()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("next Read: %v, want os.ErrNotExist", err)
	}

	writeLog(t, path, gets(2, 1))

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 3 {
		t.Errorf("Read of a new log = %+v, %d hits; want 1 counted, 3 hits", got, hits(t, db))
	}
}

// A read after the log it keeps was deleted and a new one written at its path takes what the old one gained, then the
// new log from its start, which it keeps, and lets the old one go.
func TestDeletedReplaced(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(1, 1))

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	writeLog(t, path, gets(2, 1))

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read after the log was replaced = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if old, current := opened(t, path+" (deleted)"), opened(t, path); old != 0 || current != 1 {
		t.Errorf("the deleted log is open %d times after the read and the new one %d; want 0 and 1", old, current)
	}
}

// While the path of a deleted log fails to open for another reason than naming no file, a read fails with that reason
// and keeps the log; once the path names no file, a read takes what it gained.
func TestDeletedPathFails(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(1, 1))

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if err := os.Symlink(path, path); err != nil { // a link to itself fails to open, for root too
		t.Fatalf("symlink: %v", err)
	}

	if result, _, err := logReader.Read(t.Context()); result != (Result{}) || !errors.Is(err, syscall.ELOOP) {
		t.Errorf("Read with a path that links to itself = %+v, %v; want nothing, syscall.ELOOP", result, err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("next Read = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}
}

// A reader keeps its log open between reads, and Close releases it. Close before a read and a second Close do nothing,
// and a read after Close opens the log again.
func TestClose(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)

	if err := logReader.Close(); err != nil {
		t.Errorf("Close before a read: %v", err)
	}

	read(t, logReader)

	if count := opened(t, path); count != 1 {
		t.Errorf("the log is open %d times after a read, want 1", count)
	}

	for i := range 2 {
		if err := logReader.Close(); err != nil {
			t.Errorf("Close %d: %v", i+1, err)
		}
	}

	if count := opened(t, path); count != 0 {
		t.Errorf("the log is open %d times after Close, want 0", count)
	}

	appendLog(t, path, gets(1, 1))

	if got := read(t, logReader); got != (Result{Counted: 1}) {
		t.Errorf("Read after Close = %+v, want 1 counted", got)
	}
}

// Renames the file at from to to.
func rename(t *testing.T, from, to string) {
	t.Helper()

	if err := os.Rename(from, to); err != nil {
		t.Fatalf("rename: %v", err)
	}
}

// Returns how many of the process's open files are the one at path, as Linux lists them.
func opened(t *testing.T, path string) int {
	t.Helper()

	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("list open files: %v", err)
	}

	count := 0

	for _, entry := range entries {
		if target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name())); err == nil && target == path {
			count++
		}
	}

	return count
}

// Writes v under key into the bucket bkt of the store at store, which must be closed.
func putRaw(t *testing.T, store, bkt, key string, v []byte) {
	t.Helper()

	b, err := bolt.Open(store, 0o600, nil)
	if err != nil {
		t.Fatalf("bolt open: %v", err)
	}

	err = b.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte(bkt)).Put([]byte(key), v) })
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("bolt close: %v", err)
	}
}

// A read fails on a log state it cannot use: unreadable, or with a negative offset.
func TestReadBadState(t *testing.T) {
	for name, stored := range map[string][]byte{
		"unreadable":      []byte("bad"),
		"negative offset": append([]byte{1, 2, 1}, make([]byte, 8)...), // version 1, line 1, offset -1
	} {
		dir := t.TempDir()
		store, path := filepath.Join(dir, "kirika.db"), filepath.Join(dir, "access.log")
		writeLog(t, path, gets(0, 1))

		db, err := kvstore.Open(store, time.Second, "UTC")
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		if err := db.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		putRaw(t, store, "state", path, stored)

		db, err = kvstore.Open(store, time.Second, "UTC")
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}

		if _, _, err := reader(t, db, path).Read(t.Context()); err == nil {
			t.Errorf("Read with a state %s: no error", name)
		}

		if err := db.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
}

// Returns the store at store, closed when the test ends, whose day key of host h on day holds a value no tally reads.
func corruptStore(t *testing.T, store string, day time.Time) *kvstore.DB {
	t.Helper()

	db, err := kvstore.Open(store, time.Second, "UTC")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// The key as kvstore lays it out.
	putRaw(t, store, "agg", "\x02td\x01h"+day.Format("20060102"), []byte{0})

	return openAt(t, store, "UTC")
}

// A read whose flush fails, of a chunk or at its end, stops there and fails, and its Result counts no line of that
// flush.
func TestFlushError(t *testing.T) {
	for _, tc := range []struct{ chunk, told int }{{chunk, 1}, {1, 0}} {
		dir := t.TempDir()
		path := filepath.Join(dir, "access.log")
		db := corruptStore(t, filepath.Join(dir, "kirika.db"), base)
		writeLog(t, path, gets(0, 1)+ncsa("192.0.2.1", "TRACE", "/", base)+"\n")

		var logged bytes.Buffer

		logReader := debugReader(t, db, path, &logged)
		logReader.chunk = tc.chunk

		if result, _, err := logReader.Read(t.Context()); result != (Result{}) || err == nil {
			t.Errorf("chunks of %d: Read onto a corrupt store = %+v, %v; want nothing and an error", tc.chunk, result,
				err)
		}

		if told := strings.Count(logged.String(), "line dropped"); told != tc.told {
			t.Errorf("chunks of %d: %d dropped lines told, want %d", tc.chunk, told, tc.told)
		}
	}
}

// A read of a path that is a directory fails, whether or not the path has a state.
func TestReadDirectory(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	for _, dir := range []string{path, t.TempDir()} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}

		if _, _, err := reader(t, db, dir).Read(t.Context()); err == nil {
			t.Errorf("Read of the directory %s: no error", dir)
		}
	}
}

// A relative path names the same log, and so the same state, as its absolute form.
func TestReadRelativePath(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	db := openStore(t)
	writeLog(t, "access.log", gets(0, 2))
	read(t, reader(t, db, "access.log"))

	if got := read(t, reader(t, db, filepath.Join(dir, "access.log"))); got != (Result{}) {
		t.Errorf("Read by the absolute path = %+v, want nothing new", got)
	}
}

// The counting rules of the options reach the store: with 404 the only valid code, a 200 is another status.
func TestReadCountOptions(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))

	options := DefaultOptions()
	options.Count.ValidCodes = []int{404}
	options.DefaultHost = "h"
	options.Now = func() time.Time { return base }

	logReader := newReader(t, db, path, logparse.ParseNCSA, options)

	read(t, logReader)

	if got := hits(t, db); got != 0 {
		t.Errorf("hits of correct requests = %d, want 0", got)
	}

	if got := totals(t, db, kvstore.Filter{Status: kvstore.AllStatuses}).Hits; got != 1 {
		t.Errorf("hits of every status = %d, want 1", got)
	}
}

// With NoUserAgent, a client is a human of kind unknown, whether its line names a browser or none.
func TestReadNoUserAgent(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	browser := ncsa("10.0.0.1", "GET", "/", base)
	noClient := strings.Replace(ncsa("10.0.0.2", "GET", "/", base), `"Mozilla/5.0 (X11; Linux x86_64)"`, `"-"`, 1)
	writeLog(t, path, browser+"\n"+noClient+"\n")

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.NoUserAgent = true
	options.Now = func() time.Time { return base }

	read(t, newReader(t, db, path, logparse.ParseNCSA, options))

	kinds := map[string]kvstore.Counts{}

	err := db.View(func(snapshot *kvstore.Snapshot) error {
		return snapshot.Breakdown("h", "2000", kvstore.Filter{}, func(kind string, counts []kvstore.Counts) {
			kinds[kind] = counts[0]
		}, kvstore.ClientKinds)
	})
	if err != nil {
		t.Fatalf("Breakdown: %v", err)
	}

	if len(kinds) != 1 || kinds[uaclass.Unknown].Hits != 2 {
		t.Errorf("human hits per client kind = %v, want 2 of %s", kinds, uaclass.Unknown)
	}
}

// Without a clock, a read measures the 24 hours a line may be ahead from the time it runs.
func TestReadWithoutClock(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	now := time.Now()
	writeLog(t, path, ncsa("10.0.0.1", "GET", "/", now)+"\n"+ncsa("10.0.0.2", "GET", "/", now.Add(2*ahead))+"\n")

	logReader := newReader(t, db, path, logparse.ParseNCSA, DefaultOptions())

	if got := read(t, logReader); got != (Result{Counted: 1, BadDate: 1}) {
		t.Errorf("Read = %+v, want 1 counted and 1 dated ahead", got)
	}
}
