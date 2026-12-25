package domain

import (
	"reflect"
	"testing"
	"time"
)

// TestManifestVersionValue pins the version new manifests get. It is written
// to db.yaml (version: 2) and WithDefaults branches on it, so a refactor that
// bumped it would write manifests that earlier releases read differently.
func TestManifestVersionValue(t *testing.T) {
	if got, want := ManifestVersion, 2; got != want {
		t.Fatalf("ManifestVersion = %d, want %d", got, want)
	}
}

// TestNewManifestDefaults pins the manifest of a new repository: version 2,
// the name exactly as given (not trimmed, not checked, empty allowed), the
// creation time converted to UTC (same instant), the sharded layout, the
// append history mode and no applied migrations. `ledgerdb init` writes this
// value to db.yaml, so a refactor that changed a default, kept the caller's
// time zone or cleaned the name would change the file of every new
// repository.
func TestNewManifestDefaults(t *testing.T) {
	saoPaulo := time.FixedZone("BRT", -3*60*60)
	createdAt := time.Date(2026, 12, 25, 4, 47, 0, 123456789, saoPaulo)

	got := NewManifest("ledger", createdAt)
	want := Manifest{
		Version:      2,
		Name:         "ledger",
		CreatedAt:    time.Date(2026, 12, 25, 7, 47, 0, 123456789, time.UTC),
		StreamLayout: "sharded",
		HistoryMode:  "append",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NewManifest = %+v, want %+v", got, want)
	}
	if got.CreatedAt.Location() != time.UTC {
		t.Errorf("CreatedAt location = %v, want UTC", got.CreatedAt.Location())
	}
	if !got.CreatedAt.Equal(createdAt) {
		t.Errorf("CreatedAt = %v, not the instant %v", got.CreatedAt, createdAt)
	}
	if got.AppliedMigrations != nil {
		t.Errorf("AppliedMigrations = %v, want nil", got.AppliedMigrations)
	}

	for _, name := range []string{"", "  spaced  ", "two\nlines", "caf\u00e9"} {
		if got := NewManifest(name, createdAt).Name; got != name {
			t.Errorf("NewManifest(%q).Name = %q, want the name unchanged", name, got)
		}
	}
	if got := NewManifest("ledger", time.Time{}).CreatedAt; !got.IsZero() {
		t.Errorf("NewManifest with the zero time: CreatedAt = %v, want the zero time", got)
	}
}

// TestManifestWithDefaults pins how a manifest read from disk is completed.
// Version 0 (no version key) is read as version 1. A missing layout is flat
// before version 2 and sharded from version 2 on, because version 1
// repositories were written before the sharded layout existed. A missing
// history mode is append. Values that are present are kept even when they are
// not valid, and a negative version is kept and treated as older than 2.
// A refactor that defaulted the layout to sharded for every version, or
// "repaired" invalid values here, would look for the documents of version 1
// repositories in directories that do not exist, or hide a damaged manifest
// from the code that reports it.
func TestManifestWithDefaults(t *testing.T) {
	tests := []struct {
		name string
		in   Manifest
		want Manifest
	}{
		{
			name: "version 0 becomes version 1, flat, append",
			in:   Manifest{},
			want: Manifest{Version: 1, StreamLayout: "flat", HistoryMode: "append"},
		},
		{
			name: "version 1 without layout is flat",
			in:   Manifest{Version: 1},
			want: Manifest{Version: 1, StreamLayout: "flat", HistoryMode: "append"},
		},
		{
			name: "version 2 without layout is sharded",
			in:   Manifest{Version: 2},
			want: Manifest{Version: 2, StreamLayout: "sharded", HistoryMode: "append"},
		},
		{
			name: "a later version without layout is sharded",
			in:   Manifest{Version: 3},
			want: Manifest{Version: 3, StreamLayout: "sharded", HistoryMode: "append"},
		},
		{
			name: "a negative version is kept and is flat",
			in:   Manifest{Version: -1},
			want: Manifest{Version: -1, StreamLayout: "flat", HistoryMode: "append"},
		},
		{
			name: "version 0 keeps a declared layout and mode",
			in:   Manifest{StreamLayout: "sharded", HistoryMode: "amend"},
			want: Manifest{Version: 1, StreamLayout: "sharded", HistoryMode: "amend"},
		},
		{
			name: "version 1 keeps a declared sharded layout",
			in:   Manifest{Version: 1, StreamLayout: "sharded"},
			want: Manifest{Version: 1, StreamLayout: "sharded", HistoryMode: "append"},
		},
		{
			name: "version 2 keeps a declared flat layout and amend",
			in:   Manifest{Version: 2, StreamLayout: "flat", HistoryMode: "amend"},
			want: Manifest{Version: 2, StreamLayout: "flat", HistoryMode: "amend"},
		},
		{
			name: "invalid values are kept",
			in:   Manifest{Version: 2, StreamLayout: "bogus", HistoryMode: "bogus"},
			want: Manifest{Version: 2, StreamLayout: "bogus", HistoryMode: "bogus"},
		},
		{
			name: "a layout with a space is kept, not trimmed",
			in:   Manifest{Version: 1, StreamLayout: " flat"},
			want: Manifest{Version: 1, StreamLayout: " flat", HistoryMode: "append"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.in
			got := tc.in.WithDefaults()
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("WithDefaults() = %+v, want %+v", got, tc.want)
			}
			if !reflect.DeepEqual(tc.in, in) {
				t.Errorf("WithDefaults changed its receiver: %+v, was %+v", tc.in, in)
			}
			if again := got.WithDefaults(); !reflect.DeepEqual(again, got) {
				t.Errorf("WithDefaults is not idempotent: %+v, then %+v", got, again)
			}
		})
	}
}

// TestManifestWithDefaultsKeepsIdentity pins that WithDefaults touches only
// the version, the layout and the history mode: the name, the creation time
// (its time zone included) and the applied migrations come back as they were.
// A refactor that rebuilt the manifest field by field and forgot one, or
// normalised the time, would make `repair manifest` and the migrations lose
// what the repository recorded.
func TestManifestWithDefaultsKeepsIdentity(t *testing.T) {
	createdAt := time.Date(2025, 1, 2, 3, 4, 5, 6, time.FixedZone("BRT", -3*60*60))
	in := Manifest{
		Name:              "ledger",
		CreatedAt:         createdAt,
		AppliedMigrations: []string{"001_init", "002_users"},
	}
	want := Manifest{
		Version:           1,
		Name:              "ledger",
		CreatedAt:         createdAt,
		StreamLayout:      "flat",
		HistoryMode:       "append",
		AppliedMigrations: []string{"001_init", "002_users"},
	}
	got := in.WithDefaults()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("WithDefaults() = %+v, want %+v", got, want)
	}
	if got.CreatedAt.Location() != createdAt.Location() {
		t.Errorf("CreatedAt location = %v, want %v", got.CreatedAt.Location(), createdAt.Location())
	}
}
