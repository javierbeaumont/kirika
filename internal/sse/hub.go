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

// Package sse tells each open dashboard, through Server-Sent Events, that the data it shows changed.
package sse

import (
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// How long a write to a stream may take: one that takes longer means its client stopped reading.
const writeTimeout = 10 * time.Second

// Options are the limits of a hub's streams.
type Options struct {
	Keepalive  time.Duration // how often a stream sends a comment, which keeps a proxy from closing it
	MaxStreams int           // the most streams open at once, past which one is refused
}

// DefaultOptions returns the limits kirika uses when given none.
func DefaultOptions() Options {
	return Options{
		Keepalive:  25 * time.Second, // under the 60 seconds nginx waits on a quiet connection
		MaxStreams: 16,               // a few people with a few dashboards open each
	}
}

// View is what a stream's dashboard shows. Host is a host, or "" for every host; Period is YYYY, YYYY-MM or YYYY-MM-DD,
// or "" for every day.
type View struct {
	Host, Period string
}

// Changes tell whether they touch a day of a view's period on its host.
type Changes interface {
	Touch(host, period string) bool
}

// Hub sends an update to each open stream whose view a change touches.
type Hub struct {
	mu           sync.Mutex
	options      Options
	streams      map[chan struct{}]View // the view of each open stream, by its updates; nil once closed
	writeTimeout time.Duration          // writeTimeout outside a test
}

// NewHub returns a hub with the limits of options. It panics if one is not positive.
func NewHub(options Options) *Hub {
	switch {
	case options.Keepalive <= 0:
		panic(fmt.Sprintf("sse: keepalive %v is not positive", options.Keepalive))
	case options.MaxStreams <= 0:
		panic(fmt.Sprintf("sse: max streams %d is not positive", options.MaxStreams))
	}

	return &Hub{options: options, streams: map[chan struct{}]View{}, writeTimeout: writeTimeout}
}

// Broadcast tells each open stream whose view the changes touch that its data changed. It never blocks: a stream still
// waiting to send the last update sends one for both.
func (h *Hub) Broadcast(changed Changes) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for updates, view := range h.streams {
		if !changed.Touch(view.Host, view.Period) {
			continue
		}

		select {
		case updates <- struct{}{}:
		default:
		}
	}
}

// Close ends every open stream and refuses the next ones. Register it with http.Server.RegisterOnShutdown, or Shutdown
// waits for the streams until its context ends.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for updates := range h.streams {
		close(updates)
	}

	h.streams = nil
}

// Returns the channel of a new stream of view, or nil when the hub is closed or full.
func (h *Hub) subscribe(view View) chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.streams == nil || len(h.streams) >= h.options.MaxStreams {
		return nil
	}

	updates := make(chan struct{}, 1)
	h.streams[updates] = view

	return updates
}

// Takes the stream of updates out of the broadcasts.
func (h *Hub) unsubscribe(updates chan struct{}) {
	h.mu.Lock()
	delete(h.streams, updates)
	h.mu.Unlock()
}

// Serve streams the updates of view to w: one at once, which loads the view, and another after each Broadcast that
// touches view, with a comment every Options.Keepalive. It ends when the client leaves, a write fails or the hub
// closes. A closed or full hub answers 503, and a method other than GET 405. Each write sets a deadline, flushes and
// clears it through http.ResponseController, so a wrapper of the server's ResponseWriter needs an Unwrap method:
// without one, a stream ends at once.
func (h *Hub) Serve(w http.ResponseWriter, r *http.Request, view View) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)

		return
	}

	updates := h.subscribe(view)
	if updates == nil {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)

		return
	}
	defer h.unsubscribe(updates)

	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no") // else nginx holds the events in its buffer

	controller := http.NewResponseController(w)
	// The server's last write, which ends the response, has a deadline too.
	defer func() { _ = controller.SetWriteDeadline(time.Now().Add(h.writeTimeout)) }()

	send := func(message string) bool {
		if controller.SetWriteDeadline(time.Now().Add(h.writeTimeout)) != nil {
			return false
		}

		if _, err := io.WriteString(w, message); err != nil {
			return false
		}

		if controller.Flush() != nil {
			return false
		}

		// Go's HTTP/2 server resets a stream whose deadline passes, even while it is idle.
		return controller.SetWriteDeadline(time.Time{}) == nil
	}

	const update = "data: update\n\n"

	ticker := time.NewTicker(h.options.Keepalive)
	defer ticker.Stop()

	for alive := send(update); alive; {
		select {
		case <-r.Context().Done():
			return
		case _, open := <-updates:
			alive = open && send(update)
		case <-ticker.C:
			alive = send(": keepalive\n\n")
		}
	}
}
