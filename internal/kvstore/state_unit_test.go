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
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
)

// Log states and their encodings, which open with the format version, 1.
var encodedStates = []struct {
	state   LogState
	encoded []byte
}{
	{LogState{}, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
	{LogState{Offset: -1, Sum: [8]byte{1}, Unix: -1}, []byte{1, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0}},
	{LogState{Line: 7, Offset: 300, Unix: 2}, []byte{1, 14, 0xd8, 0x04, 4, 0, 0, 0, 0, 0, 0, 0, 0}},
	{LogState{Line: 7, Offset: 300, Unix: -2}, []byte{1, 14, 0xd8, 0x04, 3, 0, 0, 0, 0, 0, 0, 0, 0}},
	{
		LogState{
			Line: math.MaxInt64, Offset: math.MaxInt64, Sum: [8]byte{0xff, 0, 0, 0, 0, 0, 0, 0xff}, Unix: math.MaxInt64,
		},
		[]byte{
			1, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
			0xff, 0xff, 0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0xff, 0, 0, 0, 0, 0, 0, 0xff,
		},
	},
}

// A log state is written as its format version, its line, its offset and its time as varints, then its checksum.
func TestEncodeState(t *testing.T) {
	for _, tc := range encodedStates {
		if got := encodeState(tc.state); !bytes.Equal(got, tc.encoded) {
			t.Errorf("encodeState(%+v) = %x, want %x", tc.state, got, tc.encoded)
		}
	}
}

// A written log state is read with its checksum and with its line, its offset and its time up to math.MaxInt64, with a
// negative time, and with a negative offset when no line was read.
func TestDecodeState(t *testing.T) {
	for _, tc := range encodedStates {
		if got, ok := decodeState(tc.encoded); !ok || got != tc.state {
			t.Errorf("decodeState(%x) = %+v, %v; want %+v", tc.encoded, got, ok, tc.state)
		}
	}
}

// A value of another format, with a line cut or too long, with an offset or a time cut or missing, or with a checksum
// of another size reads as no log state, and so does a state with a negative line or with a line and a negative offset.
func TestDecodeStateRefuses(t *testing.T) {
	good := []byte{stateVersion, 14, 0xd8, 0x04, 4, 1, 2, 3, 4, 5, 6, 7, 8} // line 7, offset 300, time 2 and a checksum

	for name, encoded := range map[string][]byte{
		"empty":                        {},
		"version 0":                    append([]byte{0}, good[1:]...),
		"cut line":                     append([]byte{stateVersion}, bytes.Repeat([]byte{0x80}, 8)...),
		"line overflow":                append([]byte{stateVersion}, bytes.Repeat([]byte{0xff}, 11)...),
		"cut offset":                   append([]byte{stateVersion, 14}, bytes.Repeat([]byte{0x80}, 8)...),
		"no offset":                    {stateVersion, 14, 1, 2, 3, 4, 5, 6, 7, 8},
		"cut time":                     append([]byte{stateVersion, 14, 0xd8, 0x04}, bytes.Repeat([]byte{0x80}, 8)...),
		"no time":                      {stateVersion, 14, 0xd8, 0x04, 1, 2, 3, 4, 5, 6, 7, 8},
		"short checksum":               good[:len(good)-1],
		"trailing byte":                append(bytes.Clone(good), 0),
		"negative line":                append([]byte{stateVersion, 1, 0, 0}, good[5:]...),
		"negative offset after a line": append([]byte{stateVersion, 14, 1, 4}, good[5:]...),
	} {
		if _, ok := decodeState(encoded); ok {
			t.Errorf("%s %x: decoded", name, encoded)
		}
	}
}

// The states are put in path order, each in place of the stored one, and a failed put stops the rest.
func TestWriteState(t *testing.T) {
	state := map[string]LogState{}
	for i := range 64 {
		state[fmt.Sprintf("/log%02d", i)] = LogState{Line: int64(i)}
	}

	// The stored state is of line 99, and the one put in its place of line 5.
	bucket := &fakeBucket{stored: map[string][]byte{"/log05": {stateVersion, 0xc6, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}}
	if err := writeState(bucket, state); err != nil {
		t.Fatalf("writeState: %v", err)
	}

	if len(bucket.puts) != 64 || !slices.IsSorted(bucket.puts) {
		t.Errorf("puts = %q, want the 64 paths in order", bucket.puts)
	}

	want := []byte{stateVersion, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	if got := bucket.stored["/log05"]; !bytes.Equal(got, want) {
		t.Errorf("/log05 = %x, want %x, of line 5", got, want)
	}

	failing := &fakeBucket{failKey: "/log10", stored: map[string][]byte{}}
	if err := writeState(failing, state); !errors.Is(err, errFakePut) || len(failing.puts) != 10 {
		t.Errorf("writeState = %v after %d puts, want errFakePut after 10", err, len(failing.puts))
	}
}

// A state a read cannot use fails writeState and is not put.
func TestWriteStateRefuses(t *testing.T) {
	for name, state := range map[string]LogState{
		"negative line":                {Line: -1},
		"negative offset after a line": {Line: 1, Offset: -1},
	} {
		bucket := &fakeBucket{stored: map[string][]byte{}}

		err := writeState(bucket, map[string]LogState{"/a.log": state})
		if !errors.Is(err, errUnusableState) || len(bucket.puts) != 0 {
			t.Errorf("writeState of a state with a %s = %v after %d puts, want errUnusableState after 0", name, err,
				len(bucket.puts))
		}
	}
}
