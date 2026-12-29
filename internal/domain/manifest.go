package domain

import "time"

// ManifestVersion is the version NewManifest gives a new repository.
// Repositories of version 1 predate the sharded layout, which is why
// Manifest.WithDefaults reads an absent layout by version.
const ManifestVersion = 2

// Manifest is the content of db.yaml, the file that names a repository and
// fixes how its documents are stored: the stream layout, the history mode
// and the migrations already applied.
//
// Invariants: a manifest read from disk holds only the fields the file has;
// WithDefaults completes it, and only then are its layout and history mode
// the ones the repository uses. The git adapter renders db.yaml field by
// field; no code encodes a Manifest as JSON, so the one json tag is
// historical.
// Concurrency: a plain value; copies share AppliedMigrations, which no
// reader modifies.
type Manifest struct {
	Version           int
	Name              string
	CreatedAt         time.Time
	StreamLayout      StreamLayout
	HistoryMode       HistoryMode
	AppliedMigrations []string `json:"applied_migrations,omitempty"`
}

// NewManifest returns the manifest `ledgerdb init` writes for a new
// repository: ManifestVersion, the default layout and history mode, no
// applied migration, the name exactly as given (not trimmed, not checked)
// and createdAt converted to UTC, the same instant.
//
// Concurrency: pure; safe from any goroutine.
func NewManifest(name string, createdAt time.Time) Manifest {
	return Manifest{
		Version:      ManifestVersion,
		Name:         name,
		CreatedAt:    createdAt.UTC(),
		StreamLayout: DefaultStreamLayout,
		HistoryMode:  DefaultHistoryMode,
	}
}

// WithDefaults returns m with what an older or partial db.yaml leaves out
// filled in: version 0 (no version key) means version 1; an absent layout is
// flat before version 2 and sharded from version 2 on; an absent history
// mode is append.
//
// Guarantees: every other field, and every value present, comes back as it
// was, even when invalid; a negative version is kept and counts as older
// than 2. m is a copy, so the caller's manifest is not modified, and a
// second application changes nothing.
// Concurrency: pure; safe from any goroutine.
// Why it does not repair invalid values: the code that reports a damaged
// manifest must still see them; a silent default here would hide them.
func (m Manifest) WithDefaults() Manifest {
	if m.Version == 0 {
		m.Version = 1
	}
	if m.StreamLayout == "" {
		if m.Version >= 2 {
			m.StreamLayout = DefaultStreamLayout
		} else {
			m.StreamLayout = StreamLayoutFlat
		}
	}
	if m.HistoryMode == "" {
		m.HistoryMode = DefaultHistoryMode
	}
	return m
}
