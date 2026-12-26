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
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/javierbeaumont/kirika/internal/logparse"
	"github.com/javierbeaumont/kirika/internal/uaclass"
	bolt "go.etcd.io/bbolt"
)

// The most bytes kept of a host or a dimension value from the log.
const maxValueLen = 1024

// Tags open every key in the agg bucket. A time series key is encKey(tag, host) + its date in the store's zone; a
// dimension key is encKey(tag, host, YYYYMM) + its value.
const (
	tagHour = "th" // YYYYMMDDHH
	tagDay  = "td" // YYYYMMDD
	tagURL  = "u"  // path
	tagStat = "s"  // HTTP status
	tagRef  = "r"  // referrer
	tagCli  = "c"  // client kind: desktop, mobile or unknown for a human, bot for a bot

	// Of these two, only Visits counts: the visits that began or ended on a page.
	tagEntry = "e" // path
	tagExit  = "x" // path
)

// DefaultVisitTimeout is the longest gap between two pages of one visit, unless told otherwise. It is AWStats'
// VISITTIMEOUT: https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L62-L63
const DefaultVisitTimeout = time.Hour

// Options are the counting rules of a batch.
type Options struct {
	IndexPages      []string      // file names of a directory's index page
	NotPages        []string      // extensions not counted as pages, besides the file types
	Pages           []string      // extensions counted as pages, even file types or NotPages
	QuerySeparators string        // characters besides "?" that start the query of a path or a referrer
	ValidCodes      []int         // the status codes of a correct request
	VisitTimeout    time.Duration // the longest gap between two pages of one visit
}

// DefaultOptions returns the counting rules kirika uses unless told otherwise.
func DefaultOptions() Options {
	return Options{
		IndexPages:   slices.Clone(defaultIndexPages),
		ValidCodes:   []int{http.StatusOK, http.StatusPartialContent, http.StatusNotModified},
		VisitTimeout: DefaultVisitTimeout,
	}
}

// Batch holds in memory what applied events add and the log states set on it, until DB.Flush writes them in one
// transaction.
type Batch struct {
	clientPages map[int]int // by year
	cut         string      // "#" and "?", which end a path (RFC 3986, section 3.3), and the query separators
	counted     map[string]tally
	ended       Changes     // the days of the latest pages of the visits the flush under way ends
	events      []sessEvent // in log order
	index       []string    // "/" and an index page name each
	newestPage  time.Time   // in the store's zone
	notPage     map[string]bool
	state       map[string]LogState // by log path
	timeout     time.Duration
	uniques     map[sketchID]map[string]bool // the clients of each sketch
	valid       map[int]bool
	zone        *time.Location
}

// Check returns why NewBatch refuses o, if it does: no valid code, which leaves the default view empty; a valid code
// outside 100-999, which no status code matches, while 0 makes a line with no status correct; a visit timeout under a
// second, which acts as 0, as a session keeps whole seconds; or one over abandonedAfter, which would let how the log is
// split into batches decide whether a visit ends.
func (o Options) Check() error {
	if len(o.ValidCodes) == 0 {
		return errors.New("kvstore: no valid status code")
	}

	for _, code := range o.ValidCodes {
		if code < 100 || code > 999 {
			return fmt.Errorf("kvstore: valid status code %d is outside 100-999", code)
		}
	}

	switch {
	case o.VisitTimeout < time.Second:
		return fmt.Errorf("kvstore: visit timeout %v is under a second", o.VisitTimeout)
	case o.VisitTimeout > abandonedAfter:
		return fmt.Errorf("kvstore: visit timeout %v is over %d days", o.VisitTimeout, abandonedAfter/(24*time.Hour))
	}

	return nil
}

// NewBatch returns an empty batch that counts by the rules of options, in the store's time zone. It panics if
// options.Check refuses them.
func (db *DB) NewBatch(options Options) *Batch {
	if err := options.Check(); err != nil {
		panic(err.Error())
	}

	batch := &Batch{
		clientPages: map[int]int{},
		cut:         "#?" + options.QuerySeparators,
		counted:     map[string]tally{},
		ended:       Changes{},
		notPage:     notPageSet(options.NotPages, options.Pages),
		state:       map[string]LogState{},
		timeout:     options.VisitTimeout,
		uniques:     map[sketchID]map[string]bool{},
		valid:       map[int]bool{},
		zone:        db.location,
	}

	for _, name := range options.IndexPages {
		batch.index = append(batch.index, canonicalURI("/"+name))
	}

	for _, code := range options.ValidCodes {
		batch.valid[code] = true
	}

	return batch
}

// Apply counts one event in its class: in its hour, its day and each dimension of hostKey(event.Host). It adds a hit, a
// page if the path is one, and its size as bandwidth. A 206 that does not start at byte 0 adds its size but no hit, and
// nothing when it has no body. A path and a referrer count without their fragment and query, in the spelling
// canonicalURI gives, and an index page under its directory. A page also adds clientKey(event.ClientIP) to its month's
// unique visitors, and a correct one to the client's visits. A missing status or referrer adds no value to its
// dimension, and a missing client no visitor or visit. The client kind is uaclass.Bot when the path asks for
// robots.txt, else Unknown when the log carries no User-Agent. It panics on a negative size or on a year outside 0-9999
// in the store's zone.
func (b *Batch) Apply(event logparse.Event) {
	localTime := event.Time.In(b.zone)

	switch year := localTime.Year(); {
	case event.Size < 0:
		panic(fmt.Sprintf("kvstore: event size %d is negative", event.Size))
	case year < 0 || year > 9999:
		panic(fmt.Sprintf("kvstore: event year %d is outside 0-9999", year))
	}

	host := hostKey(event.Host)
	path := canonicalURI(cutAt(event.Path, b.cut))

	clientKind := uaclass.Unknown
	if event.HasUserAgent {
		clientKind = uaclass.Classify(event.UserAgent)
	}

	if robotsTxt(path) {
		clientKind = uaclass.Bot
	}

	trafficClass := newClass(clientKind == uaclass.Bot, b.group(event.Status))

	counts := Counts{HitBandwidth: event.Size}
	if event.Status != http.StatusPartialContent || event.FirstPart {
		counts.Hits = 1
	}

	if counts == (Counts{}) {
		return
	}

	if isPage(path, b.notPage) {
		counts.Pages, counts.PageBandwidth = counts.Hits, event.Size
		path = fold(path, b.index)
	}

	b.add(timeKey(tagHour, host, localTime.Format("2006010215")), trafficClass, counts)
	b.add(timeKey(tagDay, host, localTime.Format("20060102")), trafficClass, counts)

	month := localTime.Format("200601")
	b.add(dimKey(tagURL, host, month, clip(path)), trafficClass, counts)
	b.add(dimKey(tagCli, host, month, clientKind), trafficClass, counts)

	if event.Status != 0 {
		b.add(dimKey(tagStat, host, month, strconv.Itoa(event.Status)), trafficClass, counts)
	}

	if referrer := canonicalURI(cutAt(event.Referer, b.cut)); referrer != "" {
		b.add(dimKey(tagRef, host, month, clip(referrer)), trafficClass, counts)
	}

	if counts.Pages != 1 {
		return
	}

	if localTime.After(b.newestPage) {
		b.newestPage = localTime
	}

	if event.ClientIP != "" {
		b.clientPages[localTime.Year()]++

		visitor := clientKey(event.ClientIP)
		b.addUnique(host, month, localTime.Year(), trafficClass, visitor)

		if trafficClass.group() == groupCorrect {
			b.events = append(b.events, sessEvent{
				at: localTime, class: trafficClass, client: visitor, host: host, path: clip(path),
			})
		}
	}
}

// Returns the status group of a status code.
func (b *Batch) group(status int) int {
	switch {
	case b.valid[status]:
		return groupCorrect
	case status >= 100 && status < 400:
		return groupOther
	default:
		return groupError
	}
}

func (b *Batch) add(key []byte, trafficClass class, counts Counts) {
	addTo(b.counted, key, trafficClass, counts)
}

// Adds c to the counters of class cl under key.
func addTo(d map[string]tally, key []byte, cl class, c Counts) {
	d[string(key)] = d[string(key)].add(cl, c)
}

// Reports whether a path asks for robots.txt, which crawlers do and browsers do not. The rule follows AWStats:
// https://github.com/eldy/AWStats/blob/AWSTATS_8_0/wwwroot/cgi-bin/awstats.pl#L18526
func robotsTxt(path string) bool {
	return strings.HasSuffix(strings.ToLower(path), "/robots.txt")
}

func timeKey(tag, host, date string) []byte {
	return append(encKey(tag, host), date...)
}

func dimKey(tag, host, ym, value string) []byte {
	return append(encKey(tag, host, ym), value...)
}

// Lowercase returns name with only A to Z lowercased. strings.ToLower would merge different names: it turns U+0130 into
// "i", and any byte that is not UTF-8 into U+FFFD.
func Lowercase(name string) string {
	lower := []byte(name)
	for place, letter := range lower {
		if 'A' <= letter && letter <= 'Z' {
			lower[place] = letter + 'a' - 'A'
		}
	}

	return string(lower)
}

// Returns a host as every key holds it: lowercase and clipped, or when empty "(none)", which no valid host can be.
func hostKey(host string) string {
	if host == "" {
		return "(none)"
	}

	return clip(Lowercase(host))
}

// Returns a client in one form: an IP in canonical text, a mapped IPv4 address as IPv4, and anything else in lowercase.
func clientKey(client string) string {
	if addr, err := netip.ParseAddr(client); err == nil {
		return addr.Unmap().String()
	}

	return Lowercase(client)
}

// Cuts s to at most maxValueLen bytes without splitting a character or an escape: a cut inside a character moves back
// to its start, at most utf8.UTFMax-1 bytes, and then one inside an escape to its "%". With no start there, s is not
// UTF-8 and only an escape moves the cut.
func clip(s string) string {
	if len(s) <= maxValueLen {
		return s
	}

	cut := maxValueLen

	for n := maxValueLen; n > maxValueLen-utf8.UTFMax; n-- {
		if utf8.RuneStart(s[n]) {
			cut = n

			break
		}
	}

	if percent := strings.LastIndexByte(s[cut-2:cut], '%'); percent >= 0 {
		cut -= 2 - percent
	}

	return s[:cut]
}

// Flush writes the batch in one transaction and empties it: its counters and sessions add to the stored ones, its
// clients to the stored sketches, and its log states replace theirs. Its newest page then closes the years before its
// own but, while it is of January, not the one just before. It returns how many of its pages with a client are of a
// year closed before the flush: they count in all but the unique visitors. It also returns the days it changed, nil
// when none: those of the lines it counts and, for each visit it ends, the day of the visit's latest page, whose month
// counts its exit. On error nothing is written and the batch is kept.
func (db *DB) Flush(batch *Batch) (closedYearPages int, changed Changes, err error) {
	if len(batch.counted) == 0 && len(batch.state) == 0 {
		return 0, nil, nil
	}

	err = db.file.Update(func(tx *bolt.Tx) error {
		clear(batch.ended) // what a failed flush ended

		// The visits go to a copy, so a failed flush leaves the batch as it was.
		tallies := make(map[string]tally, len(batch.counted))
		for key, counters := range batch.counted {
			tallies[key] = slices.Clone(counters)
		}

		if err := sessions(tx.Bucket(bktSess), db.salt, batch, tallies); err != nil {
			return err
		}

		if err := writeTallies(tx.Bucket(bktAgg), tallies); err != nil {
			return err
		}

		if err := writeState(tx.Bucket(bktState), batch.state); err != nil {
			return err
		}

		meta, keys := tx.Bucket(bktMeta), tx.Bucket(bktKeys)

		lastClosed, err := lastClosedYear(meta)
		if err != nil {
			return err
		}

		for year, pages := range batch.clientPages {
			if year <= lastClosed {
				closedYearPages += pages
			}
		}

		if err := writeUnique(tx.Bucket(bktUniq), keys, batch.uniques, lastClosed); err != nil {
			return err
		}

		return closeYears(meta, keys, batch.newestPage, lastClosed)
	})
	if err != nil {
		return 0, nil, err
	}

	changed, batch.ended = batch.ended, Changes{}
	changed.Add(days(batch.counted))

	if len(changed) == 0 {
		changed = nil
	}

	batch.counted = map[string]tally{}
	batch.uniques = map[sketchID]map[string]bool{}
	batch.events = nil
	batch.newestPage = time.Time{}
	batch.state = map[string]LogState{}
	batch.clientPages = map[int]int{}

	return closedYearPages, changed, nil
}

// Returns the days of tallies' day keys, by host.
func days(tallies map[string]tally) Changes {
	prefix := string(encKey(tagDay))
	changed := Changes{}

	for key := range tallies {
		if rest, ok := strings.CutPrefix(key, prefix); ok {
			if host, day, ok := splitDay([]byte(rest)); ok {
				changed.add(host, day)
			}
		}
	}

	return changed
}

// The gets and puts of a bucket, which a test can fake.
type bucketWriter interface {
	Get(key []byte) []byte
	Put(key, value []byte) error
}

// Adds each tally to the one stored under its key, in key order: in any other, each new key makes bbolt shift those the
// flush already put after it, a cost that grows with the square of the new keys.
func writeTallies(bucket bucketWriter, tallies map[string]tally) error {
	for _, key := range slices.Sorted(maps.Keys(tallies)) {
		sum := tallies[key]

		if value := bucket.Get([]byte(key)); value != nil {
			stored, err := decodeTally(value)
			if err != nil {
				return err
			}

			for _, entry := range sum {
				stored = stored.add(entry.class, entry.Counts)
			}

			sum = stored
		}

		if err := bucket.Put([]byte(key), encodeTally(sum)); err != nil {
			return err
		}
	}

	return nil
}
