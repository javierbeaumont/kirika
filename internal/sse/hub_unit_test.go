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

package sse

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// A response writer that hands each flushed chunk to its channel and keeps its write deadline: now, at its last flush,
// and the one its last deadline replaced. Setting a deadline, writing, flushing or clearing the deadline fails once
// told to.
type stream struct {
	header        http.Header
	buf           bytes.Buffer
	chunks        chan string
	deadline      atomic.Int64 // in Unix nanoseconds, 0 when cleared
	flushDeadline atomic.Int64
	priorDeadline atomic.Int64
	failDeadline  atomic.Bool
	failWrite     atomic.Bool
	failFlush     atomic.Bool
	failClear     atomic.Bool
}

func newStream() *stream {
	return &stream{header: http.Header{}, chunks: make(chan string, 16)}
}

func (s *stream) Header() http.Header { return s.header }

func (s *stream) WriteHeader(int) {}

func (s *stream) SetWriteDeadline(deadline time.Time) error {
	switch {
	case deadline.IsZero() && s.failClear.Load():
		return errors.New("clear failed")
	case deadline.IsZero():
		s.deadline.Store(0)
	case s.failDeadline.Load():
		return errors.New("deadline failed")
	default:
		s.priorDeadline.Store(s.deadline.Swap(deadline.UnixNano()))
	}

	return nil
}

func (s *stream) Write(p []byte) (int, error) {
	if s.failWrite.Load() {
		return 0, errors.New("write failed")
	}

	return s.buf.Write(p)
}

func (s *stream) FlushError() error {
	if s.failFlush.Load() {
		return errors.New("flush failed")
	}

	s.flushDeadline.Store(s.deadline.Load())

	s.chunks <- s.buf.String()

	s.buf.Reset()

	return nil
}

// Returns the chunk that writer flushed once every goroutine of the synctest bubble waits, failing the test unless it
// flushed exactly one.
func next(t *testing.T, writer *stream) string {
	t.Helper()
	synctest.Wait()

	select {
	case chunk := <-writer.chunks:
		if len(writer.chunks) > 0 {
			t.Errorf("%d more chunks flushed after %q, want none", len(writer.chunks), chunk)
		}

		return chunk
	default:
		t.Fatal("no chunk flushed")
	}

	return ""
}

// Changes that touch the view of every day of every host.
var all = touched{View{}: true}

// Serves a stream of every day of every host from hub to writer in the background: done closes when it returns, end
// cancels the request, as the end of the test does.
func serve(t *testing.T, hub *Hub, writer http.ResponseWriter) (done chan struct{}, end func()) {
	return serveView(t, hub, writer, View{})
}

// Serves a stream of view from hub to writer as serve does.
func serveView(t *testing.T, hub *Hub, writer http.ResponseWriter, view View) (done chan struct{}, end func()) {
	ctx, cancel := context.WithCancel(t.Context())
	request := httptest.NewRequest(http.MethodGet, "/api/stream", nil).WithContext(ctx)
	done = make(chan struct{})

	go func() {
		hub.Serve(writer, request, view)
		close(done)
	}()

	return done, cancel
}

// Fails the test unless hub refuses a stream with a 503.
func refused(t *testing.T, hub *Hub, when string) {
	t.Helper()

	recorder := httptest.NewRecorder()
	hub.Serve(recorder, httptest.NewRequest(http.MethodGet, "/api/stream", nil), View{})

	if recorder.Code != http.StatusServiceUnavailable {
		t.Errorf("%s: status %d, want 503", when, recorder.Code)
	}
}

// Returns the number of open streams of hub.
func open(hub *Hub) int {
	hub.mu.Lock()
	defer hub.mu.Unlock()

	return len(hub.streams)
}

// Fails the test unless done is closed once every goroutine of the synctest bubble waits.
func wait(t *testing.T, done chan struct{}, what string) {
	t.Helper()
	synctest.Wait()

	select {
	case <-done:
	default:
		t.Fatalf("%s: the stream still runs", what)
	}
}

func TestDefaultOptions(t *testing.T) {
	if got, want := DefaultOptions(), (Options{Keepalive: 25 * time.Second, MaxStreams: 16}); got != want {
		t.Errorf("%+v, want %+v", got, want)
	}
}

// NewHub panics on a keepalive or a stream limit that is not positive.
func TestNewHubLimits(t *testing.T) {
	for _, o := range []Options{
		{Keepalive: 0, MaxStreams: 1},
		{Keepalive: -time.Second, MaxStreams: 1},
		{Keepalive: time.Second, MaxStreams: 0},
		{Keepalive: time.Second, MaxStreams: -1},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("NewHub with %+v did not panic", o)
				}
			}()

			NewHub(o)
		}()
	}
}

// A stream gets one signal for any broadcasts it has not taken yet.
func TestBroadcast(t *testing.T) {
	hub := NewHub(DefaultOptions())
	updates := hub.subscribe(View{})

	hub.Broadcast(all)
	hub.Broadcast(all)

	for _, want := range []bool{true, false} {
		select {
		case <-updates:
			if !want {
				t.Error("two broadcasts gave two signals")
			}
		default:
			if want {
				t.Error("no signal after two broadcasts")
			}
		}
	}
}

// A broadcast signals only the streams whose view its changes touch, in whatever order it meets them.
func TestBroadcastView(t *testing.T) {
	views := []View{{Host: "h", Period: "2000-01"}, {Host: "q", Period: "2000-01"}, {Period: "2000"}}

	for range 50 { // hubs, each meeting its streams in an order of its own
		hub := NewHub(DefaultOptions())

		signals := make([]chan struct{}, len(views))
		for i, view := range views {
			signals[i] = hub.subscribe(view)
		}

		hub.Broadcast(touched{views[0]: true, views[2]: true})

		for i, view := range views {
			select {
			case <-signals[i]:
				if i == 1 {
					t.Fatalf("a signal for view %+v, which the changes do not touch", view)
				}
			default:
				if i != 1 {
					t.Fatalf("no signal for view %+v, which the changes touch", view)
				}
			}
		}
	}
}

// A stream taken out of the broadcasts is no longer open.
func TestUnsubscribe(t *testing.T) {
	hub := NewHub(DefaultOptions())
	hub.unsubscribe(hub.subscribe(View{}))

	if count := open(hub); count != 0 {
		t.Errorf("%d streams open after the last was taken out", count)
	}
}

// A new hub's write timeout is 10 seconds.
func TestNewHubWriteTimeout(t *testing.T) {
	if got := NewHub(DefaultOptions()).writeTimeout; got != 10*time.Second {
		t.Errorf("write timeout of a new hub %v, want 10s", got)
	}
}

// A stream sends its headers and an update at once, and another after a broadcast, each under a write deadline that it
// clears once flushed. It ends when its client leaves, with a deadline for the server's last write. Each deadline is
// the hub's write timeout away.
func TestServe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub(DefaultOptions())
		hub.writeTimeout = time.Minute
		writer := newStream()
		done, end := serve(t, hub, writer)

		if got := next(t, writer); got != "data: update\n\n" {
			t.Errorf("first chunk %q, want an update", got)
		}

		if got, want := time.Unix(0, writer.flushDeadline.Load()), time.Now().Add(hub.writeTimeout); !got.Equal(want) {
			t.Errorf("write deadline of the first update %v, want %v", got, want)
		}

		for key, want := range map[string]string{
			"Cache-Control": "no-cache", "Content-Type": "text/event-stream", "X-Accel-Buffering": "no",
		} {
			if got := writer.header.Get(key); got != want {
				t.Errorf("%s: %q, want %q", key, got, want)
			}
		}

		time.Sleep(time.Second)
		hub.Broadcast(all)

		if got := next(t, writer); got != "data: update\n\n" {
			t.Errorf("chunk after a broadcast %q, want an update", got)
		}

		if prior := writer.priorDeadline.Load(); prior != 0 {
			t.Errorf("write deadline %v left set until the next send, want none", time.Unix(0, prior))
		}

		if got, want := time.Unix(0, writer.flushDeadline.Load()), time.Now().Add(hub.writeTimeout); !got.Equal(want) {
			t.Errorf("write deadline of the update after a broadcast %v, want %v", got, want)
		}

		time.Sleep(time.Second)
		end()
		wait(t, done, "after the client left")

		if count := open(hub); count != 0 {
			t.Errorf("%d streams open after the client left", count)
		}

		if prior := writer.priorDeadline.Load(); prior != 0 {
			t.Errorf("write deadline %v of the last send left set at the end, want none", time.Unix(0, prior))
		}

		if got, want := time.Unix(0, writer.deadline.Load()), time.Now().Add(hub.writeTimeout); !got.Equal(want) {
			t.Errorf("write deadline at the end %v, want %v", got, want)
		}
	})
}

// A stream of a view sends an update after a broadcast that touches the view, and nothing after one that does not.
func TestServeView(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub(DefaultOptions())
		view := View{Host: "h", Period: "2000-01"}
		writer := newStream()
		done, end := serveView(t, hub, writer, view)

		next(t, writer)
		hub.Broadcast(touched{{Host: "q", Period: "2000-01"}: true})
		synctest.Wait()

		if len(writer.chunks) != 0 {
			t.Errorf("a chunk after a broadcast that does not touch the view: %q", <-writer.chunks)
		}

		hub.Broadcast(touched{view: true})

		if got := next(t, writer); got != "data: update\n\n" {
			t.Errorf("chunk after a broadcast that touches the view %q, want an update", got)
		}

		end()
		wait(t, done, "after the client left")
	})
}

// A stream sends a comment every keepalive interval, and not before.
func TestServeKeepalive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub(DefaultOptions())
		writer := newStream()
		done, end := serve(t, hub, writer)

		next(t, writer)
		time.Sleep(hub.options.Keepalive - time.Nanosecond)
		synctest.Wait()

		if len(writer.chunks) != 0 {
			t.Errorf("a chunk before a keepalive interval: %q", <-writer.chunks)
		}

		time.Sleep(time.Nanosecond)

		if got := next(t, writer); got != ": keepalive\n\n" {
			t.Errorf("chunk after a keepalive interval %q, want the keepalive comment", got)
		}

		time.Sleep(hub.options.Keepalive)

		if got := next(t, writer); got != ": keepalive\n\n" {
			t.Errorf("chunk after a second keepalive interval %q, want the keepalive comment", got)
		}

		end()
		wait(t, done, "after the client left")
	})
}

// A stream ends when setting a deadline, writing, flushing or clearing the deadline fails, on its first update, a later
// one or a keepalive.
func TestServeFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, step := range []string{"deadline", "write", "flush", "clear"} {
			for _, when := range []string{"start", "update", "keepalive"} {
				hub := NewHub(DefaultOptions())

				writer := newStream()
				fail := map[string]*atomic.Bool{
					"deadline": &writer.failDeadline, "write": &writer.failWrite, "flush": &writer.failFlush,
					"clear": &writer.failClear,
				}[step]
				fail.Store(when == "start")

				done, end := serve(t, hub, writer)

				if when != "start" {
					next(t, writer)
					fail.Store(true)

					if when == "update" {
						hub.Broadcast(all)
					} else {
						time.Sleep(hub.options.Keepalive)
					}
				}

				wait(t, done, step+" failing on "+when)
				end()

				if count := open(hub); count != 0 {
					t.Errorf("%s failing on %s: %d streams open", step, when, count)
				}
			}
		}
	})
}

// Past Options.MaxStreams a stream is refused, until another ends.
func TestServeFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub(Options{Keepalive: time.Hour, MaxStreams: 2})
		take := func() (end func()) {
			writer := newStream()
			done, cancel := serve(t, hub, writer)
			next(t, writer)

			return func() {
				cancel()
				wait(t, done, "after the client left")
			}
		}

		first, second := take(), take()
		defer second()

		refused(t, hub, "with two streams open")
		first()
		take()()
	})
}

// Close ends the open streams and refuses the next ones. A broadcast or another Close after it does nothing.
func TestClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := NewHub(Options{Keepalive: time.Hour, MaxStreams: 2})
		writer := newStream()
		done, end := serve(t, hub, writer)

		defer end()

		next(t, writer)
		hub.Close()
		wait(t, done, "after Close")

		hub.Broadcast(all)
		hub.Close()
		refused(t, hub, "after Close")

		if count := open(hub); count != 0 {
			t.Errorf("%d streams open after Close", count)
		}
	})
}

// A method other than GET gets a 405 that allows GET, and takes no stream.
func TestServeMethod(t *testing.T) {
	hub := NewHub(Options{Keepalive: time.Hour, MaxStreams: 1})

	for _, method := range []string{http.MethodHead, http.MethodPost} {
		recorder := httptest.NewRecorder()
		hub.Serve(recorder, httptest.NewRequest(method, "/api/stream", nil), View{})

		if recorder.Code != http.StatusMethodNotAllowed || recorder.Header().Get("Allow") != http.MethodGet {
			t.Errorf("%s: status %d, Allow %q; want 405, GET", method, recorder.Code, recorder.Header().Get("Allow"))
		}

		if count := open(hub); count != 0 {
			t.Errorf("%s: %d streams open", method, count)
		}
	}
}
