// kirika: private analytics from HTTP access logs
//
// Copyright (C) 2026 Javier Beaumont <javierbeaumont@users.noreply.github.com>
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
	"bytes"
	"encoding/binary"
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

// Step is the span of each bucket of a time series.
type Step uint8

// Steps.
const (
	Days Step = iota + 1
	Hours
)

// Dimension is a monthly breakdown of counters per value.
type Dimension uint8

// Dimensions.
const (
	ClientKinds Dimension = iota + 1
	Entries
	Exits
	Referrers
	StatusCodes
	URLs
)

// The key tag of each step and dimension.
var (
	dimensionTags = map[Dimension]string{
		ClientKinds: tagCli,
		Entries:     tagEntry,
		Exits:       tagExit,
		Referrers:   tagRef,
		StatusCodes: tagStat,
		URLs:        tagURL,
	}
	stepTags = map[Step]string{Days: tagDay, Hours: tagHour}
)

var (
	errBadDimension = errors.New("kvstore: unknown dimension")
	errBadKey       = errors.New("kvstore: corrupt key")
	errBadPeriod    = errors.New("kvstore: invalid period, want YYYY, YYYY-MM or YYYY-MM-DD")
	errBadStep      = errors.New("kvstore: unknown series step")
	errDayBreakdown = errors.New("kvstore: a breakdown is monthly, want YYYY or YYYY-MM")
	errNoDimension  = errors.New("kvstore: a breakdown of no dimension")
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
	d           map[string]tally
	events      []sessEvent // in log order
	index       []string    // "/" and an index page name each
	loc         *time.Location
	newestPage  time.Time // in the store's zone
	notPage     map[string]bool
	state       map[string]LogState // by log path
	timeout     time.Duration
	uniques     map[sketchID]map[string]bool // the clients of each sketch
	valid       map[int]bool
}

// Host is a host with data and its first and last days, YYYY-MM-DD in the store's zone.
type Host struct {
	Name        string
	First, Last string
}

// TimePoint is one bucket of a time series.
type TimePoint struct {
	At string // date in the store's zone, YYYYMMDD or YYYYMMDDHH
	Counts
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

// NewBatch returns an empty batch that counts by the rules of o, in the store's time zone. It panics if o.Check refuses
// o.
func (db *DB) NewBatch(o Options) *Batch {
	if err := o.Check(); err != nil {
		panic(err.Error())
	}

	b := &Batch{
		clientPages: map[int]int{},
		cut:         "#?" + o.QuerySeparators,
		d:           map[string]tally{},
		loc:         db.location,
		notPage:     notPageSet(o.NotPages, o.Pages),
		state:       map[string]LogState{},
		timeout:     o.VisitTimeout,
		uniques:     map[sketchID]map[string]bool{},
		valid:       map[int]bool{},
	}

	for _, name := range o.IndexPages {
		b.index = append(b.index, canonicalURI("/"+name))
	}

	for _, code := range o.ValidCodes {
		b.valid[code] = true
	}

	return b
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
	localTime := event.Time.In(b.loc)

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

func (b *Batch) add(key []byte, cl class, c Counts) {
	addTo(b.d, key, cl, c)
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

// Returns a host as every key holds it: lowercase and clipped, or when empty "(none)", which no valid host can be.
func hostKey(host string) string {
	if host == "" {
		return "(none)"
	}

	return clip(strings.ToLower(host))
}

// Returns a client in one form: an IP in canonical text, a mapped IPv4 address as IPv4, and anything else in lowercase.
func clientKey(client string) string {
	if addr, err := netip.ParseAddr(client); err == nil {
		return addr.Unmap().String()
	}

	return strings.ToLower(client)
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
// year closed before the flush: they count in all but the unique visitors. On error nothing is written and the batch is
// kept.
func (db *DB) Flush(batch *Batch) (closedYearPages int, err error) {
	if len(batch.d) == 0 && len(batch.state) == 0 {
		return 0, nil
	}

	err = db.file.Update(func(tx *bolt.Tx) error {
		// The visits go to a copy, so a failed flush leaves the batch as it was.
		tallies := make(map[string]tally, len(batch.d))
		for key, counters := range batch.d {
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
		return 0, err
	}

	batch.d = map[string]tally{}
	batch.uniques = map[sketchID]map[string]bool{}
	batch.events = nil
	batch.newestPage = time.Time{}
	batch.state = map[string]LogState{}
	batch.clientPages = map[int]int{}

	return closedYearPages, nil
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

// Checks a period in YYYY, YYYY-MM or YYYY-MM-DD and returns it without dashes, as key dates start.
func compact(period string) (string, error) {
	for _, l := range [...]struct{ in, out string }{
		{"2006", "2006"}, {"2006-01", "200601"}, {"2006-01-02", "20060102"},
	} {
		if date, err := time.Parse(l.in, period); err == nil {
			return date.Format(l.out), nil
		}
	}

	return "", fmt.Errorf("%w: %q", errBadPeriod, period)
}

// Returns the YYYYMM months of a compact date: twelve for a year, else the date's own month.
func months(date string) []string {
	if len(date) > 4 {
		return []string{date[:6]}
	}

	out := make([]string, 0, 12)
	for m := 1; m <= 12; m++ {
		out = append(out, fmt.Sprintf("%s%02d", date, m))
	}

	return out
}

// Calls yield with the rest and the counters of each agg key that starts with prefix and counts something under filter.
// The rest is valid only inside yield.
func (s *Snapshot) scan(filter Filter, yield func(rest []byte, counts Counts), prefix []byte) error {
	cursor := s.bucket(bktAgg).Cursor()

	for key, value := cursor.Seek(prefix); bytes.HasPrefix(key, prefix); key, value = cursor.Next() {
		stored, err := decodeTally(value)
		if err != nil {
			return err
		}

		if counts := filter.sum(stored); counts != (Counts{}) {
			yield(key[len(prefix):], counts)
		}
	}

	return nil
}

// Totals returns a host's counters over a period.
func (s *Snapshot) Totals(host, period string, filter Filter) (Counts, error) {
	date, err := checked(period, filter)
	if err != nil {
		return Counts{}, err
	}

	var sum Counts

	err = s.scan(filter, func(_ []byte, counts Counts) { sum.Add(counts) }, timeKey(tagDay, hostKey(host), date))

	return sum, err
}

// Series returns a host's counters per step over a period, in date order. A bucket that counts nothing under filter is
// left out; an unknown step is an error.
func (s *Snapshot) Series(host string, step Step, period string, filter Filter) ([]TimePoint, error) {
	tag, ok := stepTags[step]
	if !ok {
		return nil, fmt.Errorf("%w: %d", errBadStep, step)
	}

	date, err := checked(period, filter)
	if err != nil {
		return nil, err
	}

	var points []TimePoint

	err = s.scan(filter, func(rest []byte, counts Counts) {
		points = append(points, TimePoint{At: date + string(rest), Counts: counts})
	}, timeKey(tag, hostKey(host), date))

	return points, err
}

// One month of a dimension in a breakdown: a cursor on its keys that count something under the filter, in value order.
type monthCursor struct {
	counts    Counts // of the key the cursor is on, under the filter
	cursor    *bolt.Cursor
	dimension int // its place among the dimensions asked
	prefix    []byte
	value     []byte // what follows the prefix in the key the cursor is on
}

// Moves to the first key with the prefix that counts something under filter, or with onward to the next one, and tells
// whether there is one. Passing the other keys here spares the merge their cost.
func (month *monthCursor) move(filter Filter, onward bool) (bool, error) {
	for {
		var key, counters []byte

		if onward {
			key, counters = month.cursor.Next()
		} else {
			key, counters = month.cursor.Seek(month.prefix)
		}

		if !bytes.HasPrefix(key, month.prefix) {
			return false, nil
		}

		stored, err := decodeTally(counters)
		if err != nil {
			return false, err
		}

		if month.counts = filter.sum(stored); month.counts != (Counts{}) {
			month.value = key[len(month.prefix):]

			return true, nil
		}

		onward = true
	}
}

// Sinks the month at place in a heap whose first month is on the least value.
func sink(heap []*monthCursor, place int) {
	for {
		least := place

		for child := 2*place + 1; child <= 2*place+2 && child < len(heap); child++ {
			if bytes.Compare(heap[child].value, heap[least].value) < 0 {
				least = child
			}
		}

		if least == place {
			return
		}

		heap[place], heap[least] = heap[least], heap[place]
		place = least
	}
}

// Breakdown calls yield with each value of a host's dimensions over a year or a month, in value order, and with its
// counters in each dimension, in the order asked. A value that counts nothing under filter in every dimension is left
// out; where it counts in only some, its counters in the rest are zero. The counters are valid only inside yield. A
// day, an unknown dimension or none is an error, and so is a stored value that cannot be read: yield may have been
// called by then, though not with every value before it.
//
// A year's months are merged as they are read, so a caller keeps only the values it needs.
func (s *Snapshot) Breakdown(
	host, period string, filter Filter, yield func(value string, counts []Counts), dimensions ...Dimension,
) error {
	if len(dimensions) == 0 {
		return errNoDimension
	}

	tags := make([]string, len(dimensions))

	for place, dimension := range dimensions {
		tag, ok := dimensionTags[dimension]
		if !ok {
			return fmt.Errorf("%w: %d", errBadDimension, dimension)
		}

		tags[place] = tag
	}

	date, err := checked(period, filter)
	if err != nil {
		return err
	}

	if len(date) == len("YYYYMMDD") {
		return fmt.Errorf("%w: %q", errDayBreakdown, period)
	}

	var heap []*monthCursor

	for place, tag := range tags {
		for _, yearMonth := range months(date) {
			month := &monthCursor{
				cursor: s.bucket(bktAgg).Cursor(), dimension: place, prefix: encKey(tag, hostKey(host), yearMonth),
			}

			found, err := month.move(filter, false)
			if err != nil {
				return err
			}

			if found {
				heap = append(heap, month)
			}
		}
	}

	for place := len(heap)/2 - 1; place >= 0; place-- {
		sink(heap, place)
	}

	counts := make([]Counts, len(dimensions))

	for len(heap) > 0 {
		value := heap[0].value

		clear(counts)

		for len(heap) > 0 && bytes.Equal(heap[0].value, value) {
			month := heap[0]
			counts[month.dimension].Add(month.counts)

			found, err := month.move(filter, true)
			if err != nil {
				return err
			}

			if !found {
				heap[0] = heap[len(heap)-1]
				heap = heap[:len(heap)-1]
			}

			sink(heap, 0)
		}

		yield(string(value), counts)
	}

	return nil
}

// Returns the compact date of a period once both the period and the filter are valid.
func checked(period string, f Filter) (string, error) {
	if err := f.check(); err != nil {
		return "", err
	}

	return compact(period)
}

// Hosts returns every host with data, in name order.
func (s *Snapshot) Hosts() ([]Host, error) {
	var hosts []Host

	prefix := encKey(tagDay)
	cursor := s.bucket(bktAgg).Cursor()

	// A host's day keys are adjacent and in date order.
	for first, _ := cursor.Seek(prefix); bytes.HasPrefix(first, prefix); {
		name, firstDay, ok := splitDay(first[len(prefix):])
		if !ok {
			return nil, fmt.Errorf("%w: %q", errBadKey, first)
		}

		// From the key after this host's, or from past the end, Prev lands on its last day key.
		next, _ := cursor.Seek(prefixEnd(first[:len(first)-len("YYYYMMDD")]))
		last, _ := cursor.Prev()

		_, lastDay, ok := splitDay(last[len(prefix):])
		if !ok {
			return nil, fmt.Errorf("%w: %q", errBadKey, last)
		}

		hosts = append(hosts, Host{Name: name, First: firstDay, Last: lastDay})
		first = next
	}

	slices.SortFunc(hosts, func(left, right Host) int { return strings.Compare(left.Name, right.Name) })

	return hosts, nil
}

// Returns the least key above every key that starts with prefix, which must hold a byte below 0xff.
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)

	i := len(end) - 1
	for end[i] == 0xff {
		i--
	}

	end[i]++

	return end[:i+1]
}

// Returns the host and the YYYY-MM-DD day of a day key from what follows its encKey(tagDay). ok is false for a key of
// another shape or a day that does not exist.
func splitDay(rest []byte) (host, day string, ok bool) {
	hostLen, width := binary.Uvarint(rest)
	if width <= 0 || len(rest) < width+8 || hostLen != uint64(len(rest)-width-8) {
		return "", "", false
	}

	date, err := time.Parse("20060102", string(rest[len(rest)-8:]))
	if err != nil {
		return "", "", false
	}

	return string(rest[width : len(rest)-8]), date.Format("2006-01-02"), true
}
