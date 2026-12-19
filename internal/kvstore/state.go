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
	"fmt"
	"maps"
	"slices"

	bolt "go.etcd.io/bbolt"
)

// The format of a log state value this build writes.
const stateVersion = 1

var (
	errBadState      = errors.New("kvstore: corrupt or unknown log state")
	errUnusableState = errors.New("kvstore: log state of a negative line or of a line with a negative offset")
)

// LogState is where reading a log stopped: the number and offset of the last line read, and a checksum of that line,
// which tells whether the path still holds that log; and the time of the last dated line read, which tells the rotated
// files written after it.
type LogState struct {
	Line   int64 // counted from 1; 0 when no line of the log was read yet, where the others may name another's
	Offset int64
	Sum    [8]byte
	Unix   int64 // in seconds; 0 when no dated line was read
}

// SetState sets the state of the log at path, which DB.Flush writes with the batch; one a read cannot use fails it.
func (b *Batch) SetState(path string, state LogState) {
	b.state[path] = state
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

// Tells whether a read can use s: its line is not negative, nor its offset once a line was read.
func (s LogState) usable() bool {
	return s.Line == 0 || s.Line > 0 && s.Offset >= 0
}

// Puts each log state under its path, in place of the stored one, in path order; one a read cannot use is an error.
func writeState(bucket bucketWriter, state map[string]LogState) error {
	for _, path := range slices.Sorted(maps.Keys(state)) {
		if !state[path].usable() {
			return fmt.Errorf("%w: %s", errUnusableState, path)
		}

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

// Reads a value written by encodeState; for anything else, or for a state a read cannot use, ok is false.
func decodeState(value []byte) (state LogState, ok bool) {
	if len(value) == 0 || value[0] != stateVersion {
		return LogState{}, false
	}

	line, lineSize := binary.Varint(value[1:])
	if lineSize <= 0 {
		return LogState{}, false
	}

	offset, offsetSize := binary.Varint(value[1+lineSize:])
	if offsetSize <= 0 {
		return LogState{}, false
	}

	unix, unixSize := binary.Varint(value[1+lineSize+offsetSize:])
	if unixSize <= 0 || len(value) != 1+lineSize+offsetSize+unixSize+len(state.Sum) {
		return LogState{}, false
	}

	state.Line, state.Offset, state.Unix = line, offset, unix
	copy(state.Sum[:], value[1+lineSize+offsetSize+unixSize:])

	if !state.usable() {
		return LogState{}, false
	}

	return state, true
}
