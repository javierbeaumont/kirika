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

package kvstore

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
)

// Runs update in one transaction on the bbolt file at path, created if missing, opened with options.
func updateFile(t *testing.T, path string, options *bolt.Options, update func(*bolt.Tx) error) {
	t.Helper()

	file, err := bolt.Open(path, 0o600, options)
	if err != nil {
		t.Fatalf("bolt open: %v", err)
	}

	if err := file.Update(update); err != nil {
		t.Fatalf("update %s: %v", filepath.Base(path), err)
	}

	if err := file.Close(); err != nil {
		t.Fatalf("bolt close: %v", err)
	}
}

// Fails the test unless the file at path opens to write, as when no process holds its lock.
func checkUnlocked(t *testing.T, path string) {
	t.Helper()

	file, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 50 * time.Millisecond})
	if err != nil {
		t.Errorf("open %s to write: %v", filepath.Base(path), err)

		return
	}

	if err := file.Close(); err != nil {
		t.Errorf("bolt close: %v", err)
	}
}

// Writes a raw meta value under key into the store at path.
func setMeta(t *testing.T, path string, key, v []byte) {
	t.Helper()

	updateFile(t, path, nil, func(tx *bolt.Tx) error {
		return tx.Bucket(bktMeta).Put(key, v)
	})
}

// Closes db, failing the test on error.
func closeStore(t *testing.T, db *DB) {
	t.Helper()

	if err := db.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
}

// Returns the path of a store created and closed in a fresh directory.
func storePath(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "kirika.db")

	db, err := Open(path, time.Second, "UTC")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	closeStore(t, db)

	return path
}

// Open creates the store file for its owner alone, with its buckets and its schema version, 1.
func TestOpen(t *testing.T) {
	path := storePath(t)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}

	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("mode = %o, want 600", perm)
	}

	db, err := Open(path, time.Second, "UTC")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}

	defer closeStore(t, db)

	err = db.file.View(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{bktAgg, bktKeys, bktSess, bktState, bktUniq} {
			if tx.Bucket(name) == nil {
				t.Errorf("no %s bucket", name)
			}
		}

		if schema := tx.Bucket(bktMeta).Get(metaSchema); !bytes.Equal(schema, []byte{1}) {
			t.Errorf("schema = %x, want 01", schema)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("view: %v", err)
	}
}

// Open fails on a directory, on a path in a missing one and on a file that is no bbolt file.
func TestOpenErrors(t *testing.T) {
	dir := t.TempDir()

	notStore := filepath.Join(dir, "access.log")
	if err := os.WriteFile(notStore, []byte("not a bbolt file\n"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	for _, path := range []string{dir, filepath.Join(dir, "missing", "kirika.db"), notStore} {
		if _, err := Open(path, time.Second, "UTC"); err == nil || errors.Is(err, berrors.ErrTimeout) {
			t.Errorf("Open(%s): err = %v, want an error other than the lock timeout", path, err)
		}
	}
}

// Fails the test unless err is the lock timeout and says that another process holds the file.
func checkHeld(t *testing.T, held string, err error) {
	t.Helper()

	if !errors.Is(err, berrors.ErrTimeout) {
		t.Errorf("open of a store held to %s: err = %v, want the lock timeout", held, err)
	} else if !strings.Contains(err.Error(), "another process holds it") {
		t.Errorf("open of a store held to %s: err = %v, want it to say another process holds it", held, err)
	}
}

// Open of a file held to write or to read fails with the lock timeout, saying that another process holds it, and opens
// once the file is released.
func TestOpenLocked(t *testing.T) {
	path := storePath(t)

	db, err := Open(path, time.Second, "UTC")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	_, err = Open(path, 50*time.Millisecond, "UTC")
	checkHeld(t, "write", err)
	closeStore(t, db)

	reader, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatalf("bolt open to read: %v", err)
	}

	_, err = Open(path, 50*time.Millisecond, "UTC")
	checkHeld(t, "read", err)

	if err := reader.Close(); err != nil {
		t.Fatalf("bolt close: %v", err)
	}

	db, err = Open(path, time.Second, "UTC")
	if err != nil {
		t.Fatalf("open after close: %v", err)
	}

	closeStore(t, db)
}

// Each bad stored version is refused with its error, and a refused store releases its lock.
func TestOpenSchema(t *testing.T) {
	for _, tc := range []struct {
		v    []byte
		want error
	}{
		{[]byte{}, errSchemaCorrupt},
		{[]byte{0}, errSchemaCorrupt},
		{[]byte{schemaVersion, 0}, errSchemaCorrupt},
		{[]byte{2}, errSchemaNewer},
	} {
		path := storePath(t)
		setMeta(t, path, metaSchema, tc.v)

		db, err := Open(path, time.Second, "UTC")
		if err == nil {
			closeStore(t, db)
		}

		if !errors.Is(err, tc.want) {
			t.Errorf("schema %q: err = %v, want %v", tc.v, err, tc.want)
		}

		checkUnlocked(t, path)
	}
}

// A file with buckets but no schema version, such as another program's, is refused and left as it was, even one saved
// without its free-page list, which bbolt writes to when it opens it to write. A refused file releases its lock.
func TestOpenNotStore(t *testing.T) {
	dir := t.TempDir()
	foreign := filepath.Join(dir, "other.db")
	noFreelist := filepath.Join(dir, "no-freelist.db")

	for path, options := range map[string]*bolt.Options{foreign: nil, noFreelist: {NoFreelistSync: true}} {
		updateFile(t, path, options, func(tx *bolt.Tx) error {
			bucket, err := tx.CreateBucket([]byte("other"))
			if err != nil {
				return err
			}

			return bucket.Put([]byte("key"), []byte("value"))
		})
	}

	noSchema := storePath(t)
	updateFile(t, noSchema, nil, func(tx *bolt.Tx) error {
		return tx.Bucket(bktMeta).Delete(metaSchema)
	})

	for _, path := range []string{foreign, noFreelist, noSchema} {
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read: %v", err)
		}

		db, err := Open(path, time.Second, "UTC")
		if err == nil {
			closeStore(t, db)
		}

		if !errors.Is(err, errNotStore) {
			t.Errorf("Open(%s): err = %v, want %v", filepath.Base(path), err, errNotStore)
		}

		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read: %v", err)
		}

		if !bytes.Equal(after, before) {
			t.Errorf("Open(%s) changed the file", filepath.Base(path))
		}

		checkUnlocked(t, path)
	}
}

// init refuses what probe refuses, as the file may change between the two opens.
func TestInitRefuses(t *testing.T) {
	foreign := filepath.Join(t.TempDir(), "other.db")
	updateFile(t, foreign, nil, func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("other"))

		return err
	})

	newer := storePath(t)
	setMeta(t, newer, metaSchema, []byte{schemaVersion + 1})

	for path, want := range map[string]error{foreign: errNotStore, newer: errSchemaNewer} {
		file, err := bolt.Open(path, 0o600, nil)
		if err != nil {
			t.Fatalf("bolt open: %v", err)
		}

		if err := (&DB{file: file}).init("UTC"); !errors.Is(err, want) {
			t.Errorf("init(%s): err = %v, want %v", filepath.Base(path), err, want)
		}

		if err := file.Close(); err != nil {
			t.Fatalf("bolt close: %v", err)
		}
	}
}

// A file with no bucket, even an empty one, becomes a new store.
func TestOpenEmptyFile(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.db")
	noBucket := filepath.Join(dir, "no-bucket.db")

	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	updateFile(t, noBucket, nil, func(*bolt.Tx) error { return nil })

	for _, path := range []string{empty, noBucket} {
		db, err := Open(path, time.Second, "UTC")
		if err != nil {
			t.Errorf("Open(%s): %v", filepath.Base(path), err)

			continue
		}

		err = db.file.View(func(tx *bolt.Tx) error {
			if version := tx.Bucket(bktMeta).Get(metaSchema); !bytes.Equal(version, []byte{schemaVersion}) {
				t.Errorf("Open(%s): schema = %x, want %x", filepath.Base(path), version, schemaVersion)
			}

			return nil
		})
		if err != nil {
			t.Errorf("view: %v", err)
		}

		closeStore(t, db)
	}
}

// Every read of a closed store is an error.
func TestReadClosedStore(t *testing.T) {
	db := openStore(t)
	closeStore(t, db)

	for name, read := range map[string]func() error{
		"State": func() error {
			_, _, err := db.State("/a.log")

			return err
		},
		"View": func() error {
			return db.View(func(*Snapshot) error { return nil })
		},
	} {
		if err := read(); !errors.Is(err, berrors.ErrDatabaseNotOpen) {
			t.Errorf("%s: err = %v, want ErrDatabaseNotOpen", name, err)
		}
	}
}

// A store's salt is 16 bytes, generated on its first open, kept on reopening and its own.
func TestOpenSalt(t *testing.T) {
	salts := make([][]byte, 0, 4)

	for range 2 {
		path := filepath.Join(t.TempDir(), "kirika.db")

		for range 2 {
			db, err := Open(path, time.Second, "UTC")
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			salts = append(salts, db.salt)
			closeStore(t, db)
		}
	}

	if len(salts[0]) != 16 {
		t.Errorf("salt of %d bytes, want 16", len(salts[0]))
	}

	if !bytes.Equal(salts[0], salts[1]) {
		t.Errorf("the salt of the first open, %x, changed on reopening to %x", salts[0], salts[1])
	}

	if bytes.Equal(salts[0], salts[2]) {
		t.Error("two stores have the same salt")
	}
}

// A stored salt of another size is refused, and the refused store releases its lock.
func TestOpenSaltCorrupt(t *testing.T) {
	for _, salt := range [][]byte{{}, make([]byte, saltLen-1), make([]byte, saltLen+1)} {
		path := storePath(t)
		setMeta(t, path, metaSalt, salt)

		for _, timeout := range []time.Duration{time.Second, 50 * time.Millisecond} {
			db, err := Open(path, timeout, "UTC")
			if err == nil {
				closeStore(t, db)
			}

			if !errors.Is(err, errSaltCorrupt) {
				t.Errorf("salt of %d bytes, timeout %v: err = %v, want errSaltCorrupt", len(salt), timeout, err)
			}
		}
	}
}

// A salt read from the store does not point into the file's mapping, which bbolt releases on Close.
func TestOpenSaltOutlivesMapping(t *testing.T) {
	path := storePath(t)
	setMeta(t, path, []byte("filler"), make([]byte, 4096)) // a meta bucket this large is not inline

	db, err := Open(path, time.Second, "UTC")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	salt, want := db.salt, bytes.Clone(db.salt)
	closeStore(t, db)

	// A read of the released mapping panics, rather than stopping the test binary.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if fault := recover(); fault != nil {
			t.Errorf("salt read after Close: %v", fault)
		}
	}()

	if !bytes.Equal(salt, want) {
		t.Errorf("salt after Close = %x, want %x", salt, want)
	}
}

// Opens the store at path with zone and returns the names of the zone it counts in and of the one it replaced.
func openZone(t *testing.T, path, zone string) (location, replaced string, err error) {
	t.Helper()

	db, err := Open(path, time.Second, zone)
	if err != nil {
		return "", "", err
	}

	defer closeStore(t, db)

	return db.Location().String(), db.ReplacedZone(), nil
}

// Zones Open refuses: each run's own, and one the system does not know.
var refusedZones = []string{"Local", "localtime", "Nowhere/Nothing"}

// Reports whether err refuses zone as it should: with errLocalZone, or with any error when the system does not know it.
func refuses(zone string, err error) bool {
	return err != nil && (zone == "Nowhere/Nothing" || errors.Is(err, errLocalZone))
}

// Returns, for a failure message, the error refuses wants for zone.
func refusal(zone string) string {
	if zone == "Nowhere/Nothing" {
		return "an error"
	}

	return "errLocalZone"
}

// A new store with no zone configured takes the environment's, and is refused when that is Local, localtime or a zone
// the system does not know.
func TestOpenZoneEnvironment(t *testing.T) {
	for _, zone := range refusedZones {
		t.Setenv("TZ", zone)

		if _, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), ""); !refuses(zone, err) {
			t.Errorf("system zone %s: err = %v, want %s", zone, err, refusal(zone))
		}
	}

	t.Setenv("TZ", "America/Sao_Paulo")

	if got, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), ""); got != "America/Sao_Paulo" {
		t.Errorf("new store, no zone: %q, %v; want the system's America/Sao_Paulo", got, err)
	}
}

// A new store keeps the configured zone over the environment's. Local, localtime or a zone the system does not know is
// refused and never kept: with no zone configured, the store then takes the environment's.
func TestOpenZoneConfigured(t *testing.T) {
	t.Setenv("TZ", "America/Sao_Paulo")

	path := filepath.Join(t.TempDir(), "kirika.db")
	for _, zone := range refusedZones {
		if _, _, err := openZone(t, path, zone); !refuses(zone, err) {
			t.Errorf("configured zone %s: err = %v, want %s", zone, err, refusal(zone))
		}
	}

	if got, _, err := openZone(t, path, ""); got != "America/Sao_Paulo" {
		t.Errorf("no zone after the refused ones: %q, %v; want the system's America/Sao_Paulo", got, err)
	}

	if got, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), "UTC"); got != "UTC" {
		t.Errorf("new store in UTC: %q, %v; want UTC over the system's", got, err)
	}
}

// A reopened store keeps its zone, whatever the environment's, until another is configured, which replaces it.
func TestOpenZoneStored(t *testing.T) {
	t.Setenv("TZ", "America/Sao_Paulo")

	path := filepath.Join(t.TempDir(), "kirika.db")
	if got, _, err := openZone(t, path, ""); got != "America/Sao_Paulo" {
		t.Fatalf("new store, no zone: %q, %v; want the system's America/Sao_Paulo", got, err)
	}

	t.Setenv("TZ", "Africa/Nairobi")

	// Each reopening: the zone configured, the zone the store counts in and the one it replaced.
	for _, reopen := range []struct{ zone, want, replaced string }{
		{"", "America/Sao_Paulo", ""},
		{"America/Sao_Paulo", "America/Sao_Paulo", ""},
		{"Asia/Tokyo", "Asia/Tokyo", "America/Sao_Paulo"},
		{"", "Asia/Tokyo", ""},
	} {
		got, replaced, err := openZone(t, path, reopen.zone)
		if got != reopen.want || replaced != reopen.replaced {
			t.Errorf("reopened with %q: %q, replacing %q, %v; want %s, replacing %q",
				reopen.zone, got, replaced, err, reopen.want, reopen.replaced)
		}
	}
}

// A stored zone that is Local, localtime or one the system does not know is refused, and a configured zone replaces it.
func TestOpenZoneStoredRefused(t *testing.T) {
	path := storePath(t)

	for _, zone := range refusedZones {
		setMeta(t, path, metaZone, []byte(zone))

		if _, _, err := openZone(t, path, ""); !refuses(zone, err) {
			t.Errorf("stored zone %s: err = %v, want %s", zone, err, refusal(zone))
		}

		if got, replaced, err := openZone(t, path, "UTC"); got != "UTC" || replaced != zone {
			t.Errorf("stored zone %s, opened with UTC: %q, replacing %q, %v; want UTC, replacing %s",
				zone, got, replaced, err, zone)
		}
	}
}

// A new store takes the system's zone from the real environment and file system: TZ holds the path of a link into a
// zoneinfo directory.
func TestOpenSystemZone(t *testing.T) {
	link := filepath.Join(t.TempDir(), "localtime")
	if err := os.Symlink("/usr/share/zoneinfo/Pacific/Auckland", link); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	t.Setenv("TZ", link)

	if got, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), ""); got != "Pacific/Auckland" {
		t.Errorf("TZ links to Pacific/Auckland: %q, %v; want Pacific/Auckland", got, err)
	}
}

// The environment's zone, when of the tz database's posix/ or right/ copies, counts without that prefix. Either prefix
// alone is refused.
func TestOpenPlainZoneEnvironment(t *testing.T) {
	t.Setenv("TZ", "/usr/share/zoneinfo/right/Africa/Nairobi")

	if got, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), ""); got != "Africa/Nairobi" {
		t.Errorf("system zone right/Africa/Nairobi: %q, %v; want Africa/Nairobi", got, err)
	}

	for _, zone := range []string{"posix/", "right/"} {
		t.Setenv("TZ", "/usr/share/zoneinfo/"+zone)

		if _, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), ""); err == nil {
			t.Errorf("system zone %s: no error", zone)
		}
	}
}

// A configured zone of the tz database's posix/ or right/ copies counts without that prefix, in a new store and in one
// that already counts in it. Either prefix alone is refused.
func TestOpenPlainZoneConfigured(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kirika.db")
	if _, _, err := openZone(t, path, "Africa/Nairobi"); err != nil {
		t.Fatalf("new store in Africa/Nairobi: %v", err)
	}

	for _, zone := range []string{"posix/Africa/Nairobi", "right/Africa/Nairobi"} {
		if got, _, err := openZone(t, path, zone); got != "Africa/Nairobi" {
			t.Errorf("reopened with %s: %q, %v; want Africa/Nairobi", zone, got, err)
		}
	}

	got, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), "posix/America/Sao_Paulo")
	if got != "America/Sao_Paulo" {
		t.Errorf("new store in posix/America/Sao_Paulo: %q, %v; want America/Sao_Paulo", got, err)
	}

	for _, zone := range []string{"posix/", "right/"} {
		if _, _, err := openZone(t, filepath.Join(t.TempDir(), "kirika.db"), zone); err == nil {
			t.Errorf("new store in %s: no error", zone)
		}
	}
}

// A stored zone of the tz database's posix/ or right/ copies counts without that prefix, and the same zone configured,
// with the prefix or not, does not replace it.
func TestOpenPlainZoneStored(t *testing.T) {
	stored := storePath(t)
	setMeta(t, stored, metaZone, []byte("right/Africa/Nairobi"))

	for _, zone := range []string{"", "Africa/Nairobi", "right/Africa/Nairobi"} {
		if got, replaced, err := openZone(t, stored, zone); got != "Africa/Nairobi" || replaced != "" {
			t.Errorf("stored right/Africa/Nairobi, opened with %q: %q, replacing %q, %v; "+
				"want Africa/Nairobi, replacing none", zone, got, replaced, err)
		}
	}
}

// Returns what read gives from a snapshot of db.
func viewed[T any](db *DB, read func(*Snapshot) (T, error)) (T, error) {
	var got T

	err := db.View(func(snapshot *Snapshot) error {
		var err error

		got, err = read(snapshot)

		return err
	})

	return got, err
}

// Every read of a snapshot shares one read transaction, and View returns the error of its function.
func TestView(t *testing.T) {
	db := openStore(t)
	before := db.file.Stats().TxN
	failed := errors.New("failed")

	err := db.View(func(snapshot *Snapshot) error {
		_, totalsErr := snapshot.Totals("h", "2000", Filter{})
		_, seriesErr := snapshot.Series("h", Days, "2000", Filter{})
		breakdownErr := snapshot.Breakdown([]string{"h"}, "2000", Filter{}, discard, URLs)
		_, hostsErr := snapshot.Hosts()
		_, uniqueErr := snapshot.Unique("2000", Filter{}, "h")

		if err := errors.Join(totalsErr, seriesErr, breakdownErr, hostsErr, uniqueErr); err != nil {
			t.Errorf("reads of a snapshot: %v", err)
		}

		return failed
	})
	if !errors.Is(err, failed) {
		t.Errorf("View: err = %v, want its function's", err)
	}

	if got := db.file.Stats().TxN - before; got != 1 {
		t.Errorf("a view with five reads started %d read transactions, want 1", got)
	}
}

// A read of a snapshot panics after its View returns.
func TestViewEnds(t *testing.T) {
	db := openStore(t)

	var kept *Snapshot

	err := db.View(func(snapshot *Snapshot) error {
		kept = snapshot

		return nil
	})
	if err != nil {
		t.Fatalf("View: %v", err)
	}

	if got := panicOf(func() { _, _ = kept.Hosts() }); got != outsideView {
		t.Errorf("Hosts after View panicked with %q, want %q", got, outsideView)
	}
}

// Returns a store in UTC in a fresh directory, closed when the test ends.
func openStore(t *testing.T) *DB {
	t.Helper()

	return openStoreIn(t, "UTC")
}

// Returns a store in zone in a fresh directory, closed when the test ends.
func openStoreIn(t *testing.T, zone string) *DB {
	t.Helper()

	db, err := Open(filepath.Join(t.TempDir(), "kirika.db"), time.Second, zone)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(func() { closeStore(t, db) })

	return db
}

// Stores a raw value under key in a bucket.
func putRaw(t *testing.T, db *DB, bkt, key, v []byte) {
	t.Helper()

	err := db.file.Update(func(tx *bolt.Tx) error { return tx.Bucket(bkt).Put(key, v) })
	if err != nil {
		t.Fatalf("put: %v", err)
	}
}
