package ledgerdbsdk

import (
	"path/filepath"
	"strings"
	"time"
)

// StreamLayout is where a repository keeps the directories of each document
// under documents/ and state/: the stream_layout of db.yaml and the --layout
// of the CLI, spelled exactly (case sensitive, untrimmed).
type StreamLayout string

// The stream layouts.
const (
	// StreamLayoutFlat keeps a document's directories right inside its
	// collection: the layout of the first releases.
	StreamLayoutFlat StreamLayout = "flat"
	// StreamLayoutSharded keeps them two levels deeper, in directories named
	// after the first hex digits of the document hash, so that no git tree
	// of a large collection grows past about 256 entries. The default of a
	// new repository.
	StreamLayoutSharded StreamLayout = "sharded"
)

// HistoryMode is what a write does to the history of main: the history_mode
// of db.yaml and the --history-mode of the CLI, spelled exactly.
type HistoryMode string

// The history modes.
const (
	// HistoryModeAppend commits on top of main and adds a transaction to the
	// document's stream, so every revision stays readable. The default of a
	// new repository.
	HistoryModeAppend HistoryMode = "append"
	// HistoryModeAmend replaces the document's single transaction and makes
	// every commit a root without parent, so only the latest state of each
	// document stays reachable.
	HistoryModeAmend HistoryMode = "amend"
)

// IndexMode is where an index sync reads the changes it applies to the
// sidecar from: the --mode of `ledgerdb index sync`, spelled exactly.
type IndexMode string

// The index modes.
const (
	// IndexModeHistory replays the transactions of every commit since the
	// one the sidecar recorded, in order.
	IndexModeHistory IndexMode = "history"
	// IndexModeState applies the difference between the state tree the
	// sidecar recorded and that of main: it costs the documents that
	// changed, not the commits. The default.
	IndexModeState IndexMode = "state"
)

// Config is what a client of the SDK is opened with. New fills the settings
// left at zero as each field says; DefaultConfig returns other defaults,
// tuned for near real-time indexing.
type Config struct {
	// RepoPath is the path of the repository (its git directory); required.
	RepoPath string
	// AutoSync makes every write fetch origin first and sync after, as the
	// CLI's --sync does (see Client.Put). A repository without origin skips
	// both.
	AutoSync bool
	// AutoWatch makes Open start the index watch.
	AutoWatch bool
	// SignCommits signs the commit of every write with SignKey, or with the
	// key git is configured with when SignKey is empty.
	SignCommits bool
	SignKey     string
	// StreamLayout and HistoryMode are the format of the repository. Empty,
	// they take the repository's; set, they must equal it (else New fails
	// with ErrManifestMismatch), unless the repository has neither db.yaml
	// nor documents, whose format they then choose.
	StreamLayout StreamLayout
	HistoryMode  HistoryMode
	// Durability controls how writes reach stable storage. The SDK default
	// is DurabilityOrdered: the repository is never corrupted, but a sudden
	// power loss may lose the last acknowledged writes. DurabilityFull makes
	// every acknowledged write survive a power loss, at the cost of one
	// device flush per write (5-9 ms on Apple SSDs). DurabilityRelaxed only
	// keeps the ref update atomic (bulk imports, tests). The CLI and
	// `ledgerdb serve` default to full.
	Durability Durability
	// Index configures the sidecar and the index watch.
	Index IndexConfig
}

// Durability selects how writes reach stable storage. Case and surrounding
// spaces do not matter.
type Durability string

// DefaultDurability is the durability of a client whose Config leaves it
// empty.
const DefaultDurability = DurabilityOrdered

// sdkDurability applies the SDK default to an empty or blank setting; the
// git adapter would take full for it.
func sdkDurability(d Durability) Durability {
	if strings.TrimSpace(string(d)) == "" {
		return DefaultDurability
	}
	return d
}

// The durabilities.
const (
	// DurabilityFull orders a write's objects before its ref and flushes
	// the device once per write before acknowledging it.
	DurabilityFull Durability = "full"
	// DurabilityOrdered keeps the ordering of DurabilityFull without the
	// device flush: never corrupts, may lose the last writes on power loss.
	DurabilityOrdered Durability = "ordered"
	// DurabilityRelaxed keeps the ref update atomic without flushing objects.
	DurabilityRelaxed Durability = "relaxed"
)

// IndexConfig configures the SQLite sidecar and the index watch.
type IndexConfig struct {
	// DBPath is the file of the sidecar; New makes it index.db in the
	// repository when empty.
	DBPath string
	// Mode is the mode of every sync; New makes it IndexModeState when
	// empty. Another value fails each sync with "invalid index mode: <v>".
	Mode IndexMode
	// Interval is the wait of the watch between two syncs; New makes it 5 s
	// when zero, and the watch refuses a negative one. After failures the
	// wait doubles per failure, up to a minute or Interval when longer.
	Interval time.Duration
	// Jitter adds a random wait in [0, Jitter) to each one, so that clients
	// started together do not sync in step; the watch refuses a negative
	// one.
	Jitter time.Duration
	// BatchCommits is the number of commits a history sync applies per
	// SQLite transaction; New makes it 1 when it is not positive.
	BatchCommits int
	// Fast opens the sidecar with relaxed SQLite durability (synchronous
	// NORMAL): a power loss may lose the last syncs, never the database,
	// and the next sync redoes them.
	Fast bool
	// Fetch makes every sync fetch origin first.
	Fetch bool
	// OnlyChanges makes the watch report only the syncs that changed
	// something (WatchResults).
	OnlyChanges bool
	// EmitResults makes the watch report its syncs at all (WatchResults).
	EmitResults bool
}

// DefaultConfig returns the configuration of a client of the repository at
// repoPath for near real-time indexing: writes synced with origin, a watch
// that polls every second, fetches first and reports the syncs that changed
// something, 200 commits per SQLite transaction and a fast sidecar in
// index.db of the repository. It does not start the watch: set AutoWatch
// for Open to do it.
func DefaultConfig(repoPath string) Config {
	return Config{
		RepoPath:  repoPath,
		AutoSync:  true,
		AutoWatch: false,
		Index: IndexConfig{
			DBPath:       filepath.Join(repoPath, "index.db"),
			Mode:         IndexModeState,
			Interval:     1 * time.Second,
			BatchCommits: 200,
			Fast:         true,
			Fetch:        true,
			OnlyChanges:  true,
			EmitResults:  true,
		},
	}
}

// normalizeConfig returns cfg with the defaults New applies to the settings
// left at zero (see IndexConfig); the format and the durability stay as
// given, for New to check.
//
// Errors: ErrRepoPathRequired, itself, for a blank RepoPath.
// Concurrency: pure; safe from any goroutine.
func normalizeConfig(cfg Config) (Config, error) {
	if strings.TrimSpace(cfg.RepoPath) == "" {
		return cfg, ErrRepoPathRequired
	}
	if cfg.Index.DBPath == "" {
		cfg.Index.DBPath = filepath.Join(cfg.RepoPath, "index.db")
	}
	if cfg.Index.Mode == "" {
		cfg.Index.Mode = IndexModeState
	}
	if cfg.Index.Interval == 0 {
		cfg.Index.Interval = 5 * time.Second
	}
	if cfg.Index.BatchCommits <= 0 {
		cfg.Index.BatchCommits = 1
	}
	return cfg, nil
}
