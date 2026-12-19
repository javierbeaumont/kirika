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

// Package follow reads a log on an interval as it grows, so a live view can follow it.
package follow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/javierbeaumont/kirika/internal/ingest"
	"github.com/javierbeaumont/kirika/internal/kvstore"
)

// DefaultInterval is how often kirika reads a followed log unless told otherwise.
const DefaultInterval = 2 * time.Second

// Reader reads what a log gained since its last read, as an ingest.Reader does.
type Reader interface {
	Read(ctx context.Context) (result ingest.Result, changed kvstore.Changes, err error)
}

// Run reads reader with ctx now, then every interval until ctx ends. It calls onChange, unless nil, with the days of
// each read that changed one, failed or not: a failed read keeps what it flushed. It logs to log, unless nil: a failed
// read as an error, once until the error changes or a read succeeds again, which it tells too; the counts of a read
// with unreadable lines or pages with a client of a closed year as a warning; and, at debug level, those of any other
// read that took lines. A read that ctx stopped ends Run without a log or a call to onChange. It panics if interval is
// not positive.
func Run(ctx context.Context, reader Reader, interval time.Duration, log *slog.Logger, onChange func(kvstore.Changes)) {
	if interval <= 0 {
		panic(fmt.Sprintf("follow: interval %v is not positive", interval))
	}

	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	failed := "" // the error of the reads failing now

	for ctx.Err() == nil {
		result, changed, err := reader.Read(ctx)
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return
		}

		switch {
		case err != nil && err.Error() != failed:
			log.Error("read failed", "error", err)

			failed = err.Error()
		case err == nil && failed != "":
			log.Info("read again")

			failed = ""
		}

		report(log, result)

		if len(changed) > 0 && onChange != nil {
			onChange(changed)
		}

		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// Logs the counts of a read that took lines: as a warning when some were unreadable or pages with a client of a closed
// year, else at debug level.
func report(log *slog.Logger, res ingest.Result) {
	attrs := []any{
		"counted", res.Counted, "closed_year_pages", res.ClosedYearPages, "blank", res.Blank,
		"not_access", res.NotAccess, "dropped", res.Dropped, "malformed", res.Malformed, "binary", res.Binary,
		"too_long", res.TooLong, "bad_date", res.BadDate,
	}

	switch {
	case res.Unreadable() > 0:
		log.Warn("unreadable lines", attrs...)
	case res.ClosedYearPages > 0:
		log.Warn("pages of a closed year", attrs...)
	case res != (ingest.Result{}):
		log.Debug("lines read", attrs...)
	}
}
