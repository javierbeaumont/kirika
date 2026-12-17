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

package kvstore

import (
	"encoding/binary"
	"errors"
	"maps"
	"slices"

	bolt "go.etcd.io/bbolt"
)

// The format of a log state value this build writes.
const stateVersion = 1

var errBadState = errors.New("kvstore: corrupt or unknown log state")

// LogState is where reading a log stopped: the number and offset of the last line read, and a checksum of that line,
// which tells whether the path still holds that log; and the time of the last dated line read, which tells the rotated
// files written after it.
type LogState struct {
	Line   int64 // counted from 1; 0 when no line of the log was read yet, where the others may name another's
	Offset int64
	Sum    [8]byte
	Unix   int64 // in seconds; 0 when no dated line was read
}

// SetState sets the state of the log at path, which DB.Flush writes with the batch.
func (b *Batch) SetState(path string, s LogState) {
	b.state[path] = s
}

// State returns the stored state of the log at path; ok is false when it has none. An unreadable state is an error,
// since reading the log again would count it twice.
func (db *DB) State(path string) (s LogState, ok bool, err error) {
	err = db.file.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(bktState).Get([]byte(path))
		if v == nil {
			return nil
		}

		s, ok = decodeState(v)
		if !ok {
			return errBadState
		}

		return nil
	})

	return s, ok, err
}

// Puts each log state under its path, in place of the stored one, in path order.
func writeState(bucket bucketWriter, state map[string]LogState) error {
	for _, path := range slices.Sorted(maps.Keys(state)) {
		if err := bucket.Put([]byte(path), encodeState(state[path])); err != nil {
			return err
		}
	}

	return nil
}

// Writes s as its format version, its line, its offset and its time as varints, then its checksum.
func encodeState(s LogState) []byte {
	b := binary.AppendVarint([]byte{stateVersion}, s.Line)
	b = binary.AppendVarint(b, s.Offset)
	b = binary.AppendVarint(b, s.Unix)

	return append(b, s.Sum[:]...)
}

// Reads a value written by encodeState; for anything else, ok is false.
func decodeState(b []byte) (s LogState, ok bool) {
	if len(b) == 0 || b[0] != stateVersion {
		return LogState{}, false
	}

	line, n := binary.Varint(b[1:])
	if n <= 0 {
		return LogState{}, false
	}

	off, m := binary.Varint(b[1+n:])
	if m <= 0 {
		return LogState{}, false
	}

	unix, k := binary.Varint(b[1+n+m:])
	if k <= 0 || len(b) != 1+n+m+k+len(s.Sum) {
		return LogState{}, false
	}

	s.Line, s.Offset, s.Unix = line, off, unix
	copy(s.Sum[:], b[1+n+m+k:])

	return s, true
}
