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
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
	"github.com/javierbeaumont/kirika/internal/logparse"
)

// Writes text to the file name, gzipped.
func writeGzip(t *testing.T, name, text string) {
	t.Helper()

	var zipped bytes.Buffer

	writer := gzip.NewWriter(&zipped)
	if _, err := writer.Write([]byte(text)); err != nil {
		t.Fatalf("gzip: %v", err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("gzip: %v", err)
	}

	writeLog(t, name, zipped.String())
}

// Sets the modification time of the file name to base plus hours.
func touch(t *testing.T, name string, hours int) {
	t.Helper()

	at := base.Add(time.Duration(hours) * time.Hour)
	if err := os.Chtimes(name, at, at); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
}

// Returns a reader as reader does, but logging to logged at debug level.
func debugReader(t *testing.T, db *kvstore.DB, path string, logged *bytes.Buffer) *Reader {
	t.Helper()

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Log = slog.New(slog.NewTextHandler(logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	options.Now = func() time.Time { return base }
	options.Rotated = rotatedGlobs

	return newReader(t, db, path, logparse.ParseNCSA, options)
}

// Returns a reader as reader does, but with globs as Options.Rotated.
func globReader(t *testing.T, db *kvstore.DB, path string, globs ...string) *Reader {
	t.Helper()

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Now = func() time.Time { return base }
	options.Rotated = globs

	return newReader(t, db, path, logparse.ParseNCSA, options)
}

// Reads a new log of one line at path into db with a reader that stops, then adds a line and rotates the log to the
// file rotated, modified an hour after the lines' time.
func rotateOnce(t *testing.T, db *kvstore.DB, path, rotated string) {
	t.Helper()

	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, rotated)
	touch(t, rotated, 1)
}

// Reads the log at path into db with a first reader, which then stops.
func readOnce(t *testing.T, db *kvstore.DB, path string) {
	t.Helper()

	first := reader(t, db, path)
	read(t, first)

	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// A new reader whose log still holds the last line read takes nothing and looks in no rotated file, so it does not
// warn.
func TestRestartSameLog(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 2))
	readOnce(t, db, path)

	var logged bytes.Buffer

	logReader := debugReader(t, db, path, &logged)

	for range 2 {
		if got := read(t, logReader); got != (Result{}) || hits(t, db) != 2 {
			t.Errorf("Read of a new reader = %+v, %d hits; want nothing, 2 hits", got, hits(t, db))
		}
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// With nothing gained, a new reader whose state of no line read names a line a rotated file still holds writes nothing
// to the store.
func TestRestartWritesNothing(t *testing.T) {
	dir := t.TempDir()
	store, path := filepath.Join(dir, "kirika.db"), filepath.Join(dir, "access.log")
	db := openAt(t, store, "UTC")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)

	before, err := os.ReadFile(store)
	if err != nil {
		t.Fatalf("read the store: %v", err)
	}

	readOnce(t, db, path)

	if after, err := os.ReadFile(store); err != nil || !bytes.Equal(before, after) {
		t.Errorf("a read with nothing gained changed the store's file, or reading it failed: %v", err)
	}
}

// Writes at path a log rotated while no reader ran: a first reader read its first line into db, then the log gained two
// lines and one of a method not counted and was rotated to path.1; the new log holds a line and one of that method.
func rotateWithDropped(t *testing.T, db *kvstore.DB, path string) {
	t.Helper()

	trace := ncsa("192.0.2.1", "TRACE", "/", base) + "\n"

	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 2)+trace)
	rename(t, path, path+".1")
	writeLog(t, path, gets(3, 1)+trace)
}

// A new reader whose log was rotated while none ran takes the rest of the rotated file and the new log.
func TestRestartAfterRotation(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	rotateWithDropped(t, db, path)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 3, Dropped: 2}) || hits(t, db) != 4 {
		t.Errorf("Read = %+v, %d hits; want 3 counted, 2 dropped, 4 hits", got, hits(t, db))
	}
}

// A new reader whose log was rotated while none ran tells the rotated file's dropped lines first, then the new log's:
// its reports of a rotated file's lines name that file and give the line's number in it, and those of the new log's
// name no file.
func TestRestartAfterRotationReports(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	rotateWithDropped(t, db, path)

	var logged bytes.Buffer

	read(t, debugReader(t, db, path, &logged))

	var reports []string

	for report := range strings.Lines(logged.String()) {
		if strings.Contains(report, "line dropped") {
			reports = append(reports, report)
		}
	}

	if len(reports) != 2 {
		t.Fatalf("%d reports of a dropped line, want 2:\n%s", len(reports), logged.String())
	}

	if !strings.Contains(reports[0], "line=4 ") || !strings.Contains(reports[0], "file="+path+".1") {
		t.Errorf("the first report of a dropped line is %q, want line 4 of %s.1", reports[0], path)
	}

	if !strings.Contains(reports[1], "line=2 ") || strings.Contains(reports[1], "file=") {
		t.Errorf("the second report of a dropped line is %q, want line 2 of the new log", reports[1])
	}
}

// After several rotations, a new reader takes the rest of the rotated file the last read stopped in, then each newer
// one whole, oldest first, compressed or not, then the new log.
func TestRestartAfterRotations(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	writeGzip(t, path+".3.gz", gets(0, 2))
	writeGzip(t, path+".2.gz", gets(2, 2))
	writeLog(t, path+".1", gets(4, 1))
	writeLog(t, path, gets(5, 1))
	touch(t, path+".3.gz", 1)
	touch(t, path+".2.gz", 2)
	touch(t, path+".1", 3)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 5}) || hits(t, db) != 6 {
		t.Errorf("Read = %+v, %d hits; want 5 counted, 6 hits", got, hits(t, db))
	}
}

// When no rotated file holds the last line read, a read warns and records the new log with no line read; the next reads
// neither look for that line again nor warn.
func TestRotatedNotFound(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	writeLog(t, path, strings.TrimSuffix(gets(1, 1), "\n"))

	var logged bytes.Buffer

	logReader := debugReader(t, db, path, &logged)

	for _, want := range []Result{{}, {Counted: 1}, {Counted: 1}} {
		if got := read(t, logReader); got != want {
			t.Errorf("Read = %+v, want %+v", got, want)
		}

		appendLog(t, path, "\n"+strings.TrimSuffix(gets(2, 1), "\n"))
	}

	warning := `level=WARN msg="the last line read is in no rotated file`
	if warnings := strings.Count(logged.String(), warning); warnings != 1 {
		t.Errorf("%d warnings of no rotated file, want 1:\n%s", warnings, logged.String())
	}
}

// With no glob of rotated files, a new reader whose log was rotated takes the new log from its start and warns that
// lines may be lost.
func TestRotatedNoGlob(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, gets(2, 1))

	var logged bytes.Buffer

	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Log = slog.New(slog.NewTextHandler(&logged, nil))
	options.Now = func() time.Time { return base }

	if got := read(t, newReader(t, db, path, logparse.ParseNCSA, options)); got != (Result{Counted: 1}) ||
		hits(t, db) != 2 {
		t.Errorf("Read = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "the last line read is in no rotated file"); warnings != 1 {
		t.Errorf("%d warnings of no rotated file, want 1:\n%s", warnings, logged.String())
	}
}

// A new reader whose state of no line read names a line no rotated file holds any longer takes the log from its start
// and does not warn: the log before may be gone with nothing lost.
func TestRotatedNoLineNotFound(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)

	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	appendLog(t, path, gets(1, 1))

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("Read = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A read that takes what a deleted log gained records the state of no line read, so the read of the next log does not
// warn.
func TestRotatedAfterDeleted(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))

	var logged bytes.Buffer

	logReader := debugReader(t, db, path, &logged)
	read(t, logReader)
	appendLog(t, path, gets(1, 1))

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	read(t, logReader)
	writeLog(t, path, gets(2, 1))

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 3 {
		t.Errorf("Read of the new log = %+v, %d hits; want 1 counted, 3 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A read that lets a deleted log go records the state of no line read with that log's last line read, in that read or
// an earlier one. A new reader finds that line in the compressed copy a rotation left of the log, and takes each log
// written since.
func TestRestartAfterDeleted(t *testing.T) {
	for _, gained := range []int{0, 1} {
		db := openStore(t)
		path := filepath.Join(t.TempDir(), "access.log")
		writeLog(t, path, gets(0, 1))
		logReader := reader(t, db, path)
		read(t, logReader)
		appendLog(t, path, gets(1, gained))
		writeGzip(t, path+".1.gz", gets(0, 1+gained))

		if err := os.Remove(path); err != nil {
			t.Fatalf("remove: %v", err)
		}

		read(t, logReader)

		want := noLineState(t, 1+gained)
		if state, _, err := db.State(path); state != want || err != nil {
			t.Errorf("%d gained: state after the deleted log = %+v, %v; want %+v", gained, state, err, want)
		}

		if err := logReader.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		rename(t, path+".1.gz", path+".2.gz")
		writeLog(t, path+".1", gets(2, 1))
		writeLog(t, path, gets(3, 1))
		touch(t, path+".2.gz", 1)
		touch(t, path+".1", 2)

		if got := read(t, reader(t, db, path)); got != (Result{Counted: 2}) || hits(t, db) != int64(3+gained) {
			t.Errorf("%d gained: Read of a new reader = %+v, %d hits; want 2 counted, %d hits", gained, got,
				hits(t, db), 3+gained)
		}
	}
}

// Once no rotated file holds the line a state of no line read names, the state names none but keeps its time, and a new
// reader reads the rotated files that start after it, with no warning.
func TestRotatedNothingBefore(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)

	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	readOnce(t, db, path)

	want := kvstore.LogState{Offset: -1, Unix: base.Unix()}
	if state, ok, err := db.State(path); state != want || !ok || err != nil {
		t.Errorf("state = %+v, %v, %v; want %+v", state, ok, err, want)
	}

	appendLog(t, path, at(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, at(2, 2))

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A reader that keeps its log open does not look in the rotated files: of a log copied aside and truncated in place, it
// takes only the lines the log holds now.
func TestRotateCopyTruncate(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	logReader := reader(t, db, path)
	read(t, logReader)
	appendLog(t, path, gets(1, 2))
	writeLog(t, path+".1", gets(0, 3))
	writeLog(t, path, gets(3, 1))
	touch(t, path+".1", 1)

	if got := read(t, logReader); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("Read = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}
}

// A rotated file in another compression than gzip, or a gzip one whose header fails, is not read; when modified after
// the last line read, one warning says why.
func TestRotatedNotRead(t *testing.T) {
	for _, tc := range []struct{ name, suffix, text, why string }{
		{"bzip2", ".1.bz2", "BZh91AY&SY" + gets(2, 1), "compressed in a format a read cannot take"},
		{"gzip header", ".1.gz", "\x1f\x8bnot gzip\n", "gzip: invalid header"},
		{"xz", ".1.xz", "\xfd7zXZ\x00" + gets(2, 1), "compressed in a format a read cannot take"},
		{"zstd", ".1.zst", "\x28\xb5\x2f\xfd" + gets(2, 1), "compressed in a format a read cannot take"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openStore(t)
			path := filepath.Join(t.TempDir(), "access.log")
			rotateOnce(t, db, path, path+".2")
			writeLog(t, path+tc.suffix, tc.text)
			writeLog(t, path, gets(3, 1))
			touch(t, path+tc.suffix, 2)

			var logged bytes.Buffer

			if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
				t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
			}

			warning := fmt.Sprintf(`msg="a rotated file is not read" path=%s file=%s why=%q`, path, path+tc.suffix,
				tc.why)

			warnings, all := strings.Count(logged.String(), warning), strings.Count(logged.String(), "level=WARN")
			if warnings != 1 || all != 1 {
				t.Errorf("%d warnings say %q, of %d; want 1 of 1:\n%s", warnings, warning, all, logged.String())
			}
		})
	}
}

// A read warns of each rotated file it leaves out that was modified after the last line read.
func TestRotatedLeftOutEach(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	rotateOnce(t, db, path, path+".3")
	writeLog(t, path+".2.xz", "\xfd7zXZ\x00"+gets(2, 1))
	writeLog(t, path+".1.gz", "\x1f\x8bnot gzip\n")
	writeLog(t, path, gets(3, 1))
	touch(t, path+".2.xz", 2)
	touch(t, path+".1.gz", 3)

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "level=WARN"); warnings != 2 {
		t.Errorf("%d warnings, want 2:\n%s", warnings, logged.String())
	}

	for _, suffix := range []string{".2.xz", ".1.gz"} {
		warning := `msg="a rotated file is not read" path=` + path + " file=" + path + suffix + " "
		if warnings := strings.Count(logged.String(), warning); warnings != 1 {
			t.Errorf("%d warnings say %q, want 1:\n%s", warnings, warning, logged.String())
		}
	}
}

// A gzip rotated file cut short is read up to the cut, with one warning.
func TestRotatedCut(t *testing.T) {
	db := openStore(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	rotateOnce(t, db, path, path+".2")
	writeGzip(t, filepath.Join(dir, "whole.gz"), gets(2, 2))

	whole, err := os.ReadFile(filepath.Join(dir, "whole.gz"))
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	writeLog(t, path+".1.gz", string(whole[:len(whole)-8])) // with no trailer
	writeLog(t, path, gets(4, 1))
	touch(t, path+".1.gz", 2)

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 4}) || hits(t, db) != 5 {
		t.Errorf("Read = %+v, %d hits; want 4 counted, 5 hits", got, hits(t, db))
	}

	if warnings, all := strings.Count(logged.String(), "unreadable from here on"),
		strings.Count(logged.String(), "level=WARN"); warnings != 1 || all != 1 {
		t.Errorf("%d warnings of a file unreadable from here on, of %d; want 1 of 1:\n%s", warnings, all,
			logged.String())
	}
}

// A gzip rotated file cut short before its first line is not read, with one warning, and the read goes on.
func TestRotatedCutBeforeLine(t *testing.T) {
	db := openStore(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	writeLog(t, path, gets(0, 2))
	readOnce(t, db, path)
	appendLog(t, path, gets(2, 1))
	rename(t, path, path+".2")
	writeGzip(t, filepath.Join(dir, "whole.gz"), gets(3, 3))

	whole, err := os.ReadFile(filepath.Join(dir, "whole.gz"))
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	writeLog(t, path+".1.gz", string(whole[:20]))
	writeLog(t, path, gets(6, 1))
	touch(t, path+".2", 1)
	touch(t, path+".1.gz", 2)

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 4 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 4 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "a rotated file is not read"); warnings != 1 {
		t.Errorf("%d warnings of a file not read, want 1:\n%s", warnings, logged.String())
	}
}

// A copy compressed after the next rotation, so modified after the file that rotation made, is older than it, as its
// lines show.
func TestRotatedCompressedLater(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 10))
	readOnce(t, db, path)
	appendLog(t, path, at(1, 11))
	rename(t, path, path+".1")
	writeGzip(t, path+".2.gz", at(5, 1)+at(6, 2)+at(7, 3))
	writeLog(t, path, at(9, 12))
	touch(t, path+".1", 24)
	touch(t, path+".2.gz", 25)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}
}

// Returns a line of a GET request from client at minutes after base, with its newline.
func at(client, minutes int) string {
	return ncsa(fmt.Sprintf("10.0.0.%d", client), "GET", "/", base.Add(time.Duration(minutes)*time.Minute)) + "\n"
}

// Rotated files named with a date after a dot, as logrotate's dateformat may name them, order by the times of their
// first dated lines, whatever their modification times.
func TestRotatedDatedAfterDot(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	appendLog(t, path, at(1, 1))

	older, newer := path+"."+base.Format("20060102"), path+"."+base.AddDate(0, 0, 1).Format("20060102")
	rename(t, path, older)
	writeLog(t, newer, at(2, 2)+at(3, 3))
	writeLog(t, path, at(4, 4))
	touch(t, older, 2)
	touch(t, newer, -1)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 4}) || hits(t, db) != 5 {
		t.Errorf("Read = %+v, %d hits; want 4 counted, 5 hits", got, hits(t, db))
	}
}

// A rotated file's first time, plain or through gzip, is that of its first whole line within its first bytes that the
// parser takes with a valid date, whatever its method; else the error says why there is none.
func TestRotatedFirstTime(t *testing.T) {
	dir := t.TempDir()
	logReader := reader(t, openStore(t), filepath.Join(dir, "access.log"))
	line := at(1, 60)
	late := ncsa("10.0.0.2", "GET", "/", base.AddDate(2, 0, 0)) + "\n"
	refused := strings.Repeat("x\n", firstBytes/2)

	for name, tc := range map[string]struct {
		err    error
		text   string
		zipped bool
	}{
		"after a line of maxLine bytes": {nil, strings.Repeat("x", maxLine) + "\n" + line, false},
		"after its first bytes":         {errNoDatedLine, refused + line, false},
		"after limit":                   {nil, late + line, false},
		"dropped method":                {nil, "x\n" + strings.Replace(line, "GET", "TRACE", 1), false},
		"empty":                         {errEmpty, "", false},
		"empty gzip":                    {errEmpty, "", true},
		"gzip":                          {nil, "x\n" + line, true},
		"gzip header fails":             {gzip.ErrHeader, "\x1f\x8b" + line, false},
		"no dated line":                 {errNoDatedLine, refused, false},
		"no newline":                    {errNoDatedLine, strings.TrimSuffix(line, "\n"), false},
		"plain":                         {nil, "x\n" + line, false},
		"zstd":                          {errOtherCompression, "\x28\xb5\x2f\xfd" + line, false},
	} {
		path := filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
		if tc.zipped {
			writeGzip(t, path, tc.text)
		} else {
			writeLog(t, path, tc.text)
		}

		file, err := os.Open(path)
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		want := time.Time{}
		if tc.err == nil {
			want = base.Add(time.Hour)
		}

		got, err := logReader.firstTime(rotatedFile{file: file, name: path}, base.AddDate(1, 0, 0))
		if !got.Equal(want) || !errors.Is(err, tc.err) {
			t.Errorf("%s: firstTime = %v, %v; want %v, %v", name, got, err, want, tc.err)
		}

		_ = file.Close() // read only: a failed close loses nothing
	}
}

// A rotated file goes where the time of its first dated line puts it, whatever its name.
func TestRotatedAnyName(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	appendLog(t, path, at(1, 1))
	rename(t, path, path+".2")
	writeLog(t, path+".1.bak", at(2, 2))
	writeLog(t, path+".1", at(3, 3))
	writeLog(t, path, at(4, 4))

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 4}) || hits(t, db) != 5 {
		t.Errorf("Read = %+v, %d hits; want 4 counted, 5 hits", got, hits(t, db))
	}
}

// A rotated file with no dated line at its start is left out, with a warning, even when it holds the last line read.
func TestRotatedUndated(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	rename(t, path, path+".2")
	writeLog(t, path, "not a log line\n")
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, gets(2, 1))
	touch(t, path+".2", 1)
	touch(t, path+".1", 2)

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("Read = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "no dated line at its start"); warnings != 1 {
		t.Errorf("%d warnings of a file with no dated line, want 1:\n%s", warnings, logged.String())
	}
}

// An empty rotated file, plain or gzip, as logrotate's ifempty leaves of a quiet log, is left out with no warning.
func TestRotatedEmpty(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".3")
	writeGzip(t, path+".2.gz", "")
	writeLog(t, path+".1", "")
	writeLog(t, path, gets(2, 1))

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A gzip rotated file cut short before the offset a read looks for does not hold its line, and is read whole after, up
// to the cut, as a newer one, with one warning.
func TestRotatedCutNewer(t *testing.T) {
	db := openStore(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	writeLog(t, path, gets(0, 6))
	readOnce(t, db, path)
	appendLog(t, path, gets(6, 1))
	rename(t, path, path+".2")
	writeGzip(t, filepath.Join(dir, "whole.gz"), gets(7, 2))

	whole, err := os.ReadFile(filepath.Join(dir, "whole.gz"))
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	writeLog(t, path+".1.gz", string(whole[:len(whole)-8])) // with no trailer
	writeLog(t, path, gets(9, 1))
	touch(t, path+".2", 1)
	touch(t, path+".1.gz", 2)

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 4}) || hits(t, db) != 10 {
		t.Errorf("Read = %+v, %d hits; want 4 counted, 10 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "unreadable from here on"); warnings != 1 {
		t.Errorf("%d warnings of an unreadable file, want 1:\n%s", warnings, logged.String())
	}
}

// A move to a log with no line yet keeps the last line read before, even when the read took no line of the log before:
// a new reader finds that log, then takes the one moved to once it is rotated in its turn, whether the reader that
// moved kept its log open or not.
func TestRotatedNothingGained(t *testing.T) {
	for _, kept := range []bool{false, true} {
		db := openStore(t)
		path := filepath.Join(t.TempDir(), "access.log")
		writeLog(t, path, gets(0, 1))

		first := reader(t, db, path)
		read(t, first)

		if !kept {
			if err := first.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}

		rename(t, path, path+".1")
		writeLog(t, path, "")
		read(t, first)

		if err := first.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		appendLog(t, path, gets(1, 2))
		rename(t, path+".1", path+".2")
		rename(t, path, path+".1")
		writeLog(t, path, gets(3, 1))
		touch(t, path+".2", 1)
		touch(t, path+".1", 2)

		if got := read(t, reader(t, db, path)); got != (Result{Counted: 3}) || hits(t, db) != 4 {
			t.Errorf("kept %v: Read = %+v, %d hits; want 3 counted, 4 hits", kept, got, hits(t, db))
		}
	}
}

// Of two daily runs, the first, right after a rotation, takes the rest of the rotated log and moves to an empty new
// one; the next finds the rotated log again after the next rotation and takes the one moved to whole.
func TestRotatedAfterEmptyLog(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)
	appendLog(t, path, gets(2, 2))
	rename(t, path+".1", path+".2")
	rename(t, path, path+".1")
	writeLog(t, path, gets(4, 1))
	touch(t, path+".2", 1)
	touch(t, path+".1", 2)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 3}) || hits(t, db) != 5 {
		t.Errorf("Read = %+v, %d hits; want 3 counted, 5 hits", got, hits(t, db))
	}
}

// Rotated files newer than the one a read stopped in are read oldest first, so a read stopped in one of them goes on in
// the next.
func TestRotatedOrder(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	rename(t, path, path+".3")
	writeLog(t, path+".2", gets(1, 1))
	writeLog(t, path+".1", gets(2, 1))
	writeLog(t, path, gets(3, 1))

	for hours, name := range []string{path + ".3", path + ".2", path + ".1"} {
		touch(t, name, hours)
	}

	logReader := reader(t, db, path)
	logReader.chunk = 1

	// The checks before each of the three rotated files is dated and looked in, the oldest one's end, and the next
	// one's line and end.
	if _, _, err := logReader.Read(&countdown{Context: t.Context(), n: 9}); !errors.Is(err, context.Canceled) ||
		hits(t, db) != 2 {
		t.Errorf("stopped Read: %v, %d hits; want context.Canceled, 2 hits", err, hits(t, db))
	}

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 4 {
		t.Errorf("next Read = %+v, %d hits; want 2 counted, 4 hits", got, hits(t, db))
	}
}

// Returns a store and the path of a log that rotateOnce has rotated to rotated, a name in its directory.
func rotatedIn(t *testing.T, rotated string) (*kvstore.DB, string) {
	t.Helper()

	db := openStore(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "access.log")
	rotateOnce(t, db, path, filepath.Join(dir, rotated))

	return db, path
}

// Reads with logReader into db and checks that the read counted counted lines and the store holds one hit more, of the
// line read before.
func wantRead(t *testing.T, logReader *Reader, db *kvstore.DB, counted int) {
	t.Helper()

	if got := read(t, logReader); got != (Result{Counted: counted}) || hits(t, db) != int64(counted+1) {
		t.Errorf("Read = %+v, %d hits; want %d counted, %d hits", got, hits(t, db), counted, counted+1)
	}
}

// A relative glob of Options.Rotated is taken from the log's directory, even one whose name holds pattern characters.
func TestRotatedOptionRelative(t *testing.T) {
	db := openStore(t)
	dir := filepath.Join(t.TempDir(), "[logs]")

	if err := os.MkdirAll(filepath.Join(dir, "old"), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	path := filepath.Join(dir, "access.log")
	rotateOnce(t, db, path, filepath.Join(dir, "old", "access.log.1"))
	writeLog(t, path, gets(2, 1))
	wantRead(t, globReader(t, db, path, "old/access.log.*"), db, 2)
}

// A file two globs of Options.Rotated match is read once.
func TestRotatedOptionTwice(t *testing.T) {
	db, path := rotatedIn(t, "access.log.2")
	writeLog(t, path+".1", gets(2, 1))
	touch(t, path+".1", 2)
	writeLog(t, path, gets(3, 1))
	wantRead(t, globReader(t, db, path, "access.log.*", "access.log.[0-9]"), db, 3)
}

// The log a glob of Options.Rotated matches is no rotated file of itself.
func TestRotatedOptionLog(t *testing.T) {
	db, path := rotatedIn(t, "access.log.1")
	writeLog(t, path, gets(2, 1))
	wantRead(t, globReader(t, db, path, "access.log*"), db, 2)
}

// A rotated file shorter than the last line read's offset does not hold it.
func TestRotatedShort(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 2))
	readOnce(t, db, path)
	appendLog(t, path, gets(2, 1))
	rename(t, path, path+".2")
	writeGzip(t, path+".1.gz", ncsa("1.0.0.3", "GET", "/", base)+"\n")
	writeLog(t, path, gets(4, 1))
	touch(t, path+".2", 1)
	touch(t, path+".1.gz", 2)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 3}) || hits(t, db) != 5 {
		t.Errorf("Read = %+v, %d hits; want 3 counted, 5 hits", got, hits(t, db))
	}
}

// A newer rotated file read whole counts its unreadable lines too.
func TestRotatedNewerUnreadable(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".2")
	writeLog(t, path+".1", gets(2, 1)+"not a log line\n")
	writeLog(t, path, gets(3, 1))
	touch(t, path+".2", 1)
	touch(t, path+".1", 2)

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 3, Malformed: 1}) || hits(t, db) != 4 {
		t.Errorf("Read = %+v, %d hits; want 3 counted, 1 malformed, 4 hits", got, hits(t, db))
	}
}

// When the rotated file that held the last line read is gone, a new reader reads the rotated files that start after
// that line's time, and warns that lines may be lost.
func TestRotatedHolderGone(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	appendLog(t, path, at(1, 1))
	rename(t, path, path+".2")
	writeLog(t, path+".1", at(2, 2))
	writeLog(t, path, at(3, 3))

	if err := os.Remove(path + ".2"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "the last line read is in no rotated file"); warnings != 1 {
		t.Errorf("%d warnings of no rotated file, want 1:\n%s", warnings, logged.String())
	}
}

// When a reader moved to a log with no line yet, the log it moved to was rotated in its turn and the one before is
// gone, a new reader reads the rotated log it moved to, as it starts after the last line read, with no warning.
func TestRotatedNoLineHolderGone(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)
	appendLog(t, path, at(1, 1))
	rename(t, path+".1", path+".2")
	rename(t, path, path+".1")
	writeLog(t, path, at(2, 2))

	if err := os.Remove(path + ".2"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A rotated file whose first line is dated after the last line read, as lines out of order may be, is still looked in
// for that line, and not read whole again.
func TestRotatedOutOfOrder(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 10)+at(1, 5))
	readOnce(t, db, path)
	appendLog(t, path, at(2, 11))
	rename(t, path, path+".1")
	writeLog(t, path, at(3, 12))

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 2}) || hits(t, db) != 4 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 4 hits", got, hits(t, db))
	}
}

// The state keeps the second of the last dated line read in any year a read allows, five centuries back among them.
func TestRotatedStateYear(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	old := base.AddDate(-500, 0, 0)
	writeLog(t, path, ncsa("10.0.0.1", "GET", "/", old)+"\n")
	readOnce(t, db, path)

	if state, _, err := db.State(path); state.Unix != old.Unix() || err != nil {
		t.Errorf("state = %+v, %v; want the time %d", state, err, old.Unix())
	}
}

// The state's time is that of the last line a read dates: a dropped line with a date a read refuses, or a resumed read
// of undated lines, leaves it as it was.
func TestRotatedStateTime(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0)+ncsa("10.0.0.1", "TRACE", "/", base.AddDate(100, 0, 0))+"\n")
	readOnce(t, db, path)
	appendLog(t, path, "not a log line\n")
	readOnce(t, db, path)

	if state, _, err := db.State(path); state.Line != 3 || state.Unix != base.Unix() || err != nil {
		t.Errorf("state = %+v, %v; want line 3 and the time %d", state, err, base.Unix())
	}
}

// After a read that lost the file of the last line read, the next rotation loses nothing: the state keeps the time, and
// the rotated log that starts after it is read with no warning.
func TestRotatedHolderGoneTwice(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	rename(t, path, path+".1")

	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	writeLog(t, path, "")
	readOnce(t, db, path)
	appendLog(t, path, at(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, at(2, 2))

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// Returns a Caddy JSON line of a GET request from client at when, with its newline.
func caddyLine(client int, when time.Time) string {
	return fmt.Sprintf(`{"ts":%d.%09d,"request":{"client_ip":"10.0.0.%d","method":"GET","uri":"/","host":"h",`+
		`"headers":{}},"status":200,"size":1}`, when.Unix(), when.Nanosecond(), client) + "\n"
}

// When the file of the last line read is gone, a rotated file that starts in the same second as that line is taken as
// read, even with times finer than a second.
func TestRotatedSameSecond(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	options := DefaultOptions()
	options.DefaultHost = "h"
	options.Now = func() time.Time { return base }
	options.Rotated = rotatedGlobs

	writeLog(t, path, caddyLine(1, base.Add(100*time.Millisecond)))

	first := newReader(t, db, path, logparse.ParseCaddyJSON, options)
	read(t, first)

	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rename(t, path, path+".2")
	writeLog(t, path+".1", caddyLine(2, base.Add(900*time.Millisecond)))
	writeLog(t, path, caddyLine(3, base.Add(2*time.Second)))

	if err := os.Remove(path + ".2"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if got := read(t, newReader(t, db, path, logparse.ParseCaddyJSON, options)); got != (Result{Counted: 1}) {
		t.Errorf("Read = %+v, want 1 counted", got)
	}
}

// When a reader moved to a log with no line yet, the log it moved to was rotated in its turn and the one before is
// gone, a new reader does not read the rotated log it moved to if that log starts no later than the last line read, as
// a slow request logged first may, and warns of it, modified in that line's second, but not of a file modified earlier.
func TestRotatedNoLineNotAfter(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path+".3", at(3, -5))
	touch(t, path+".3", -1)
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)
	appendLog(t, path, at(1, -1))
	rename(t, path+".1", path+".2")
	rename(t, path, path+".1")
	touch(t, path+".1", 0)
	writeLog(t, path, at(2, 2))

	if err := os.Remove(path + ".2"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 1}) || hits(t, db) != 2 {
		t.Errorf("Read = %+v, %d hits; want 1 counted, 2 hits", got, hits(t, db))
	}

	warning := `msg="a rotated file is not read" path=` + path + " file=" + path + ".1" +
		` why="starts no later than the second of the last line read, so it may repeat lines counted"`

	warnings, all := strings.Count(logged.String(), warning), strings.Count(logged.String(), "level=WARN")
	if warnings != 1 || all != 1 {
		t.Errorf("%d warnings say %q, of %d; want 1 of 1:\n%s", warnings, warning, all, logged.String())
	}
}

// With a state with no time whose line no rotated file holds, a new reader reads no rotated file whole.
func TestRotatedNoTimeHolderGone(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path+".2", at(0, 0))
	writeLog(t, path, ncsa("10.0.0.1", "TRACE", "/", base.AddDate(100, 0, 0))+"\n")
	readOnce(t, db, path)
	appendLog(t, path, at(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path, at(2, 2))

	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 1}) || hits(t, db) != 1 {
		t.Errorf("Read = %+v, %d hits; want 1 counted, 1 hit", got, hits(t, db))
	}
}

// With a state of no line read whose line no rotated file holds, a file left out modified after the state's time is
// warned of.
func TestRotatedNoLineLeftOut(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path, "")
	readOnce(t, db, path)

	if err := os.Remove(path + ".1"); err != nil {
		t.Fatalf("remove: %v", err)
	}

	writeLog(t, path+".1.zst", "\x28\xb5\x2f\xfd"+at(1, 1))
	touch(t, path+".1.zst", 1)
	appendLog(t, path, at(2, 2))

	var logged bytes.Buffer

	read(t, debugReader(t, db, path, &logged))

	if warnings := strings.Count(logged.String(), "a rotated file is not read"); warnings != 1 {
		t.Errorf("%d warnings of a file not read, want 1:\n%s", warnings, logged.String())
	}
}

// When a file holds the last line read, a file left out modified before that line, though after the start of the file
// that holds it, is not warned of.
func TestRotatedLeftOutBeforeLine(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, at(0, 0)+at(1, 600))
	readOnce(t, db, path)
	rename(t, path, path+".1")
	writeLog(t, path+".2.zst", "\x28\xb5\x2f\xfd"+at(2, 1))
	touch(t, path+".2.zst", 5)
	writeLog(t, path, at(3, 700))

	var logged bytes.Buffer

	read(t, debugReader(t, db, path, &logged))

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A rotated file left out, modified before the start of the file that holds the last line read, is not warned of: it
// holds no line written since.
func TestRotatedOlderLeftOut(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".1")
	writeLog(t, path+".2.zst", "\x28\xb5\x2f\xfd"+gets(2, 1))
	writeLog(t, path, gets(3, 1))
	touch(t, path+".2.zst", -1)
	touch(t, path+".1", 1)

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A read whose context ends while it dates the rotated files fails with the context's error, closes them and writes
// nothing.
func TestRotatedStoppedDating(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	rename(t, path, path+".3")
	writeLog(t, path+".2", gets(1, 1))
	writeLog(t, path+".1", gets(2, 1))
	writeLog(t, path, gets(3, 1))

	// The read stops at the check before the second rotated file is dated.
	_, _, err := reader(t, db, path).Read(&countdown{Context: t.Context(), n: 1})
	if !errors.Is(err, context.Canceled) || hits(t, db) != 1 {
		t.Errorf("Read: %v, %d hits; want context.Canceled, 1 hit", err, hits(t, db))
	}

	for _, suffix := range []string{".1", ".2", ".3"} {
		if count := opened(t, path+suffix); count != 0 {
			t.Errorf("%s is open %d times after the read, want 0", path+suffix, count)
		}
	}
}

// A rotated file that cannot be read, as one compressed in another format than gzip, does not hold the line a read
// looks for, with a warning.
func TestReadRotatedFileUnreadable(t *testing.T) {
	dir := t.TempDir()

	var logged bytes.Buffer

	logReader := debugReader(t, openStore(t), filepath.Join(dir, "access.log"), &logged)
	path := filepath.Join(dir, "access.log.1.zst")
	writeLog(t, path, "\x28\xb5\x2f\xfd"+gets(0, 1))

	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	state := kvstore.LogState{Line: 1}

	found, err := logReader.readRotatedFile(t.Context(), rotatedFile{file: file, name: path}, &state, base, &scan{})
	if found || err != nil {
		t.Errorf("readRotatedFile = %v, %v; want false, nil", found, err)
	}

	_ = file.Close() // read only: a failed close loses nothing

	if warnings := strings.Count(logged.String(), "a rotated file is not read"); warnings != 1 {
		t.Errorf("%d warnings of a file not read, want 1:\n%s", warnings, logged.String())
	}
}

// A rotated file that cannot be read is no file readNewer read.
func TestReadNewerUnreadable(t *testing.T) {
	dir := t.TempDir()
	logReader := reader(t, openStore(t), filepath.Join(dir, "access.log"))
	path := filepath.Join(dir, "access.log.1.zst")
	writeLog(t, path, "\x28\xb5\x2f\xfd"+gets(0, 1))

	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	if read, err := logReader.readNewer(t.Context(), []rotatedFile{{file: file, name: path}}, base, &scan{}); read ||
		err != nil {
		t.Errorf("readNewer = %v, %v; want false, nil", read, err)
	}

	_ = file.Close() // read only: a failed close loses nothing
}

// Reads the log at path into db as wantRead does, at debug level, and checks that the read warned of nothing.
func wantQuietRead(t *testing.T, db *kvstore.DB, path string, counted int) {
	t.Helper()

	var logged bytes.Buffer

	wantRead(t, debugReader(t, db, path, &logged), db, counted)

	if strings.Contains(logged.String(), "level=WARN") {
		t.Errorf("warned:\n%s", logged.String())
	}
}

// A rotated file under two names is read once, with no warning.
func TestRotatedTwoNames(t *testing.T) {
	db, path := rotatedIn(t, "access.log.2")
	writeLog(t, path+".1", gets(2, 1))

	if err := os.Link(path+".1", path+".1-link"); err != nil {
		t.Fatalf("link: %v", err)
	}

	touch(t, path+".1", 2)
	writeLog(t, path, gets(3, 1))
	wantQuietRead(t, db, path, 3)
}

// A rotated file beside its gzip copy is read once, with no warning.
func TestRotatedGzipCopy(t *testing.T) {
	db, path := rotatedIn(t, "access.log.2")
	writeLog(t, path+".1", gets(2, 1))
	writeGzip(t, path+".1.gz", gets(2, 1))
	touch(t, path+".1", 2)
	touch(t, path+".1.gz", 2)
	writeLog(t, path, gets(3, 1))
	wantQuietRead(t, db, path, 3)
}

// A directory with a rotated file's name is no rotated file, and a read does not warn of it.
func TestRotatedDirectory(t *testing.T) {
	db, path := rotatedIn(t, "access.log.2")

	if err := os.Mkdir(path+".1", 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	writeLog(t, path, gets(2, 1))
	wantQuietRead(t, db, path, 2)
}

// A dangling link with a rotated file's name is no rotated file, and a read does not warn of it.
func TestRotatedDanglingLink(t *testing.T) {
	db, path := rotatedIn(t, "access.log.2")

	if err := os.Symlink(path+".gone", path+".1"); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	writeLog(t, path, gets(2, 1))
	wantQuietRead(t, db, path, 2)
}

// A rotated file whose first line starts as a bzip2 file is read as text, with no warning.
func TestRotatedTextLikeBzip2(t *testing.T) {
	db, path := rotatedIn(t, "access.log.2")
	writeLog(t, path+".1", ncsa("BZhang-pc.lan", "GET", "/", base)+"\n")
	touch(t, path+".1", 2)
	writeLog(t, path, gets(2, 1))
	wantQuietRead(t, db, path, 3)
}

// A read leaves no rotated file open: not one it read, one under a second name, a gzip copy beside its source or one it
// leaves out; nor a directory with a rotated file's name.
func TestRotatedClosed(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	rotateOnce(t, db, path, path+".3")
	writeLog(t, path+".2", gets(2, 1))
	writeGzip(t, path+".2.gz", gets(2, 1))

	if err := os.Link(path+".2", path+".2-link"); err != nil {
		t.Fatalf("link: %v", err)
	}

	if err := os.Mkdir(path+".1", 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	writeLog(t, path+".0.xz", "\xfd7zXZ\x00"+gets(3, 1))
	writeLog(t, path, gets(4, 1))
	touch(t, path+".2", 2)
	touch(t, path+".2.gz", 2)

	defer debug.SetGCPercent(debug.SetGCPercent(-1)) // a collection would close a file left open

	if got := read(t, reader(t, db, path)); got != (Result{Counted: 3}) || hits(t, db) != 4 {
		t.Errorf("Read = %+v, %d hits; want 3 counted, 4 hits", got, hits(t, db))
	}

	for _, suffix := range []string{".3", ".2", ".2.gz", ".2-link", ".1", ".0.xz"} {
		if count := opened(t, path+suffix); count != 0 {
			t.Errorf("%s is open %d times after the read, want 0", path+suffix, count)
		}
	}
}

// A rotated file that cannot be opened, as a link to itself, is skipped with a warning.
func TestRotatedNoAccess(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 1))
	rename(t, path, path+".2")
	writeLog(t, path, gets(2, 1))

	if err := os.Symlink(path+".1", path+".1"); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	var logged bytes.Buffer

	if got := read(t, debugReader(t, db, path, &logged)); got != (Result{Counted: 2}) || hits(t, db) != 3 {
		t.Errorf("Read = %+v, %d hits; want 2 counted, 3 hits", got, hits(t, db))
	}

	if warnings := strings.Count(logged.String(), "cannot be opened"); warnings != 1 {
		t.Errorf("%d warnings of a file that cannot be opened, want 1:\n%s", warnings, logged.String())
	}
}

// A read stopped in a rotated file keeps the chunks it flushed there, and the next read finds that file again by its
// line and goes on after it.
func TestRotatedStopped(t *testing.T) {
	db := openStore(t)
	path := filepath.Join(t.TempDir(), "access.log")
	writeLog(t, path, gets(0, 1))
	readOnce(t, db, path)
	appendLog(t, path, gets(1, 2))
	rename(t, path, path+".1")
	writeLog(t, path, gets(3, 1))

	logReader := reader(t, db, path)
	logReader.chunk = 1

	// The checks before the rotated file is dated and looked in, and before its first line a read takes.
	if _, _, err := logReader.Read(&countdown{Context: t.Context(), n: 3}); !errors.Is(err, context.Canceled) ||
		hits(t, db) != 2 {
		t.Errorf("stopped Read: %v, %d hits; want context.Canceled, 2 hits", err, hits(t, db))
	}

	if got := read(t, logReader); got != (Result{Counted: 2}) || hits(t, db) != 4 {
		t.Errorf("next Read = %+v, %d hits; want 2 counted, 4 hits", got, hits(t, db))
	}
}
