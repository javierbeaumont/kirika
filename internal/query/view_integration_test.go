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
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/javierbeaumont/kirika/internal/kvstore"
	"github.com/javierbeaumont/kirika/internal/logparse"
)

// A view of a store holds the host in lowercase, as the store keeps it, whatever the case of the log and the request,
// and counts a page in its totals.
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
	batch.Apply(logparse.Event{
		ClientIP: "192.0.2.1", Host: "EXAMPLE.com", Path: "/", Size: 3, Status: 200,
		Time: time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC),
	})

	if _, _, err := db.Flush(batch); err != nil {
		t.Fatal(err)
	}

	err = db.View(func(snapshot *kvstore.Snapshot) error {
		view, err := HostView(snapshot, "Example.COM", Period{Year: 2000}, Filter{})
		if err != nil {
			return err
		}

		if view.Host != "example.com" {
			t.Errorf("the view holds the host %s, want example.com", view.Host)
		}

		const want = `{"bandwidth":3,"hits":1,"pages":1,"visits":1,"unique_visitors":1}`

		if got, err := json.Marshal(view.Totals); err != nil || string(got) != want {
			t.Errorf("the totals of the view are %s, %v, want %s", got, err, want)
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
