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

package ingest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// The length of a file's first bytes that tell its compression: the longest is bzip2's header and block magic.
const magicLen = 10

// The first bytes of gzip, which a read decompresses, and of xz and zstd, which it cannot.
var (
	gzipMagic = []byte{0x1f, 0x8b}
	xzMagic   = []byte{0xfd, '7', 'z', 'X', 'Z', 0x00}
	zstdMagic = []byte{0x28, 0xb5, 0x2f, 0xfd}
)

// Reports whether head, a file's first bytes, opens bzip2, xz or zstd. bzip2's "BZh" alone could open a line of text,
// so it wants the block size and the first block's magic too.
func otherCompression(head []byte) bool {
	bzip2 := len(head) >= magicLen && bytes.HasPrefix(head, []byte("BZh")) && head[3] >= '1' && head[3] <= '9' &&
		string(head[4:magicLen]) == "1AY&SY"

	return bzip2 || bytes.HasPrefix(head, xzMagic) || bytes.HasPrefix(head, zstdMagic)
}

// Returns name with the characters filepath.Match reads as a pattern escaped: each of *, ? and [ in a class of its own,
// which Windows takes too, and a backslash with a backslash, but on Windows, where it separates paths.
func escapeGlob(name string) string {
	var escaped strings.Builder

	for _, char := range name {
		switch {
		case strings.ContainsRune("*?[", char):
			escaped.WriteString("[" + string(char) + "]")
		case char == '\\' && filepath.Separator != '\\':
			escaped.WriteString(`\\`)
		default:
			escaped.WriteRune(char)
		}
	}

	return escaped.String()
}

// A rotated file of the log, open, so that a rotation after it was found does not change the file read.
type rotatedFile struct {
	file  *os.File
	first time.Time // of its first dated line
	info  fs.FileInfo
	name  string
}

// A rotated file left out of the search, as firstTime finds no time for it, and why.
type leftOut struct {
	err      error
	modified time.Time
	name     string
}

// Returns the regular files r.rotated matches, but current: those firstTime dates, open and newest first, and the
// others, but empty ones. Of two names of one file, or of a file and its gzip copy, it keeps one: the first, or the
// copy's source. It warns of a file it cannot open. Once ctx ends, it closes the files and fails with ctx's error. The
// caller closes the files.
func (r *Reader) rotatedFiles(ctx context.Context, current *os.File, limit time.Time) (dated []rotatedFile,
	left []leftOut, err error,
) {
	currentInfo, err := current.Stat()
	if err != nil {
		return nil, nil, err
	}

	var files []rotatedFile

	for _, pattern := range r.rotated {
		names, err := filepath.Glob(pattern)
		if err != nil {
			closeRotated(files)

			return nil, nil, err
		}

		for _, name := range names {
			if rotated, ok := r.openRotated(name, currentInfo, files); ok {
				files = append(files, rotated)
			}
		}
	}

	files = slices.DeleteFunc(files, func(file rotatedFile) bool {
		source, zipped := strings.CutSuffix(file.name, ".gz")
		copied := zipped && slices.ContainsFunc(files, func(other rotatedFile) bool { return other.name == source })

		if copied {
			_ = file.file.Close() // read only: a failed close loses nothing
		}

		return copied
	})

	dated = files[:0]

	for i, file := range files {
		if err := ctx.Err(); err != nil {
			closeRotated(dated)
			closeRotated(files[i:])

			return nil, nil, err
		}

		if file.first, err = r.firstTime(file, limit); err == nil {
			dated = append(dated, file)

			continue
		}

		if !errors.Is(err, errEmpty) {
			left = append(left, leftOut{err: err, modified: file.info.ModTime(), name: file.name})
		}

		_ = file.file.Close() // read only: a failed close loses nothing
	}

	slices.SortFunc(dated, newerFirst)

	return dated, left, nil
}

// Returns the file name open, unless it is no regular file, current, one of files or gone; it warns of one it cannot
// open.
func (r *Reader) openRotated(name string, currentInfo fs.FileInfo, files []rotatedFile) (rotated rotatedFile,
	ok bool,
) {
	file, err := os.Open(name)
	if errors.Is(err, fs.ErrNotExist) { // compressed or deleted since the glob
		return rotatedFile{}, false
	}

	if err != nil {
		r.log.Warn("a rotated file cannot be opened", "path", r.path, "file", name, "error", err)

		return rotatedFile{}, false
	}

	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || os.SameFile(info, currentInfo) ||
		slices.ContainsFunc(files, func(other rotatedFile) bool { return os.SameFile(other.info, info) }) {
		_ = file.Close() // read only: a failed close loses nothing

		return rotatedFile{}, false
	}

	return rotatedFile{file: file, info: info, name: name}, true
}

// Closes files.
func closeRotated(files []rotatedFile) {
	for _, file := range files {
		_ = file.file.Close() // read only: a failed close loses nothing
	}
}

// Orders the rotated files a and b newer first: by the time of their first dated line, as neither their names nor their
// modification times are sure to follow their order; then by modification time, then by name, the later the newer.
func newerFirst(a, b rotatedFile) int {
	if order := b.first.Compare(a.first); order != 0 {
		return order
	}

	if order := b.info.ModTime().Compare(a.info.ModTime()); order != 0 {
		return order
	}

	return strings.Compare(b.name, a.name)
}

// The most bytes of a rotated file's start a read looks through for its first dated line: room for a line of maxLine
// bytes and a dated one after it.
const firstBytes = 2 * maxLine

// Why firstTime finds no time for a rotated file, but an error of its content.
var (
	errEmpty            = errors.New("empty")
	errNoDatedLine      = errors.New("no dated line at its start")
	errOtherCompression = errors.New("compressed in a format a read cannot take")
)

// Why readRotated leaves out a rotated file when none holds the last line read.
var errNotAfter = errors.New("starts no later than the second of the last line read, so it may repeat lines counted")

// Returns the time of the first whole line at the rotated file's start that the parser takes with a date badTime
// allows, whatever its method; else an error that says why there is none.
func (r *Reader) firstTime(rotated rotatedFile, limit time.Time) (time.Time, error) {
	text, _, err := r.rotatedText(rotated)
	if err != nil {
		return time.Time{}, err
	}

	lines := bufio.NewReader(io.LimitReader(text, firstBytes))

	var length int64

	for {
		logLine, size, more, err := next(lines, 0)
		if err != nil {
			return time.Time{}, err
		}

		length += size

		switch {
		case !more && length == 0:
			return time.Time{}, errEmpty
		case !more:
			return time.Time{}, errNoDatedLine
		}

		if event, err := r.parse(logLine.text); err == nil && !badTime(event.Time, limit, r.db.Location()) {
			return event.Time, nil
		}
	}
}

// Returns the text of the rotated file from its start, through gzip, and whether it is gzip; else an error,
// errOtherCompression for another compressed format.
func (r *Reader) rotatedText(rotated rotatedFile) (text *bufio.Reader, zipped bool, err error) {
	if _, err := rotated.file.Seek(0, io.SeekStart); err != nil {
		return nil, false, err
	}

	text = bufio.NewReader(contentReader{rotated.file})
	head, _ := text.Peek(magicLen) // an error comes back on the next read

	switch {
	case bytes.HasPrefix(head, gzipMagic):
		unzipped, err := gzip.NewReader(text)
		if err != nil {
			return nil, false, err
		}

		return bufio.NewReader(contentReader{unzipped}), true, nil
	case otherCompression(head):
		return nil, false, errOtherCompression
	}

	return text, false, nil
}

// Reads the rest of the rotated file that holds state's line, then each rotated file newer than it, as readNewer does;
// when none holds it and the state has a time, it reads whole the files that start after that second, and warns of each
// of the others modified in or after it. It reports whether it read a rotated file. A state of no line read names the
// last line of the log before, which a read looks for the same way. When a file holds that line, it warns of each file
// left out that may hold lines written after it. Else, when the state has a time or names a line of the log it read
// last, it warns of each file left out modified after that time, or of all with no time; and when it names such a line,
// that lines written since may be lost.
func (r *Reader) readRotated(ctx context.Context, current *os.File, state kvstore.LogState, limit time.Time,
	progress *scan,
) (bool, error) {
	files, left, err := r.rotatedFiles(ctx, current, limit)
	if err != nil {
		return false, err
	}

	defer closeRotated(files)

	var dated time.Time
	if state.Unix != 0 {
		dated = time.Unix(state.Unix, 0)
	}

	for i, file := range files {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		if state.Offset < 0 { // no line to look for
			break
		}

		found, err := r.readRotatedFile(ctx, file, &state, limit, progress)
		if err != nil {
			return false, err
		}

		if found {
			r.warnLeftOut(left, laterOf(file.first, dated))

			_, err := r.readNewer(ctx, files[:i], limit, progress)

			return true, err
		}
	}

	if state.Line > 0 || !dated.IsZero() {
		r.warnLeftOut(left, dated)
	}

	if state.Line > 0 {
		r.log.Warn("the last line read is in no rotated file, so lines written since may be lost", "path", r.path,
			"rotated", r.rotated)
	}

	if dated.IsZero() {
		return false, nil
	}

	newer := slices.IndexFunc(files, func(file rotatedFile) bool { return file.first.Unix() <= state.Unix })
	if newer < 0 {
		newer = len(files)
	}

	for _, file := range files[newer:] {
		if !file.info.ModTime().Before(dated) {
			r.notRead(file.name, errNotAfter)
		}
	}

	return r.readNewer(ctx, files[:newer], limit, progress)
}

// Returns the later of a and b.
func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}

	return b
}

// Warns of each file left out modified after since.
func (r *Reader) warnLeftOut(left []leftOut, since time.Time) {
	for _, file := range left {
		if file.modified.After(since) {
			r.notRead(file.name, file.err)
		}
	}
}

// Reads each of files whole, oldest first, and reports whether it read one; files come newest first.
func (r *Reader) readNewer(ctx context.Context, files []rotatedFile, limit time.Time, progress *scan) (bool, error) {
	read := false

	for _, file := range slices.Backward(files) {
		got, err := r.readRotatedFile(ctx, file, nil, limit, progress)
		if err != nil {
			return read, err
		}

		read = read || got
	}

	return read, nil
}

// An error of a rotated file's content, which ends the read of that file only.
type contentError struct{ error }

func (e contentError) Unwrap() error { return e.error }

// A reader whose errors, but io.EOF, are contentErrors.
type contentReader struct{ io.Reader }

func (c contentReader) Read(buffer []byte) (int, error) {
	count, err := c.Reader.Read(buffer)
	if err != nil && !errors.Is(err, io.EOF) {
		err = contentError{err}
	}

	return count, err
}

// Reads the rotated file into progress: after state's line when state is not nil, and only if that line is there; else
// the whole file. It reports whether it read it. An error of the file's content ends its read, with a warning. The
// lines after a state of no line read count from 1.
func (r *Reader) readRotatedFile(ctx context.Context, rotated rotatedFile, state *kvstore.LogState, limit time.Time,
	progress *scan,
) (bool, error) {
	lines, zipped, err := r.rotatedText(rotated)
	if err != nil {
		r.notRead(rotated.name, err)

		return false, nil
	}

	var offset, lineNum int64

	if state != nil { // a file that fails before the line sought does not hold it: a whole read may take its lines
		if zipped {
			_, err = io.CopyN(io.Discard, lines, state.Offset)
		} else if _, err = rotated.file.Seek(state.Offset, io.SeekStart); err == nil {
			lines.Reset(contentReader{rotated.file})
		}

		if err != nil {
			return false, nil
		}

		logLine, size, more, err := next(lines, state.Offset)
		if err != nil || !more || logLine.sum != state.Sum {
			return false, nil
		}

		offset, lineNum = state.Offset+size, state.Line
	}

	return true, r.skipRotated(rotated.name, r.readLines(ctx, nil, rotated.name, lines, offset, lineNum, limit,
		progress))
}

// Returns err, or warns of it and returns nil when it is an error of the content of the rotated file name.
func (r *Reader) skipRotated(name string, err error) error {
	var content contentError
	if !errors.As(err, &content) {
		return err
	}

	r.log.Warn("a rotated file is unreadable from here on", "path", r.path, "file", name, "error", content.error)

	return nil
}

// Warns that the rotated file name is not read, and why.
func (r *Reader) notRead(name string, why error) {
	r.log.Warn("a rotated file is not read", "path", r.path, "file", name, "why", why)
}
