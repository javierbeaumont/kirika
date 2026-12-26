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

package query

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
	"github.com/javierbeaumont/kirika/internal/logparse"
)

// A view of a store holds the host in lowercase, as the store keeps it, whatever the case of the log and the request.
func TestViewOfStore(t *testing.T) {
	db, err := kvstore.Open(filepath.Join(t.TempDir(), "kirika.db"), time.Second, "UTC")
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()

	batch := db.NewBatch(kvstore.DefaultOptions())
	batch.Apply(logparse.Event{Host: "EXAMPLE.com", Time: time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)})

	if _, _, err := db.Flush(batch); err != nil {
		t.Fatal(err)
	}

	err = db.View(func(snapshot *kvstore.Snapshot) error {
		view, err := HostView(snapshot, "Example.COM", Period{Year: 2000}, Filter{})
		if err == nil && view.Host != "example.com" {
			t.Errorf("the view holds %+v, want the host example.com", view)
		}

		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
