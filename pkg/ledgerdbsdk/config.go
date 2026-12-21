package ledgerdbsdk

import (
	"path/filepath"
	"strings"
	"time"
)

type StreamLayout string

const (
	StreamLayoutFlat    StreamLayout = "flat"
	StreamLayoutSharded StreamLayout = "sharded"
)

type HistoryMode string

const (
	HistoryModeAppend HistoryMode = "append"
	HistoryModeAmend  HistoryMode = "amend"
)

type IndexMode string

const (
	IndexModeHistory IndexMode = "history"
	IndexModeState   IndexMode = "state"
)

// Config defines the SDK behavior for direct core access.
type Config struct {
	RepoPath     string
	AutoSync     bool
	AutoWatch    bool
	SignCommits  bool
	SignKey      string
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
	Index      IndexConfig
}

// Durability selects how writes reach stable storage.
type Durability string

// DefaultDurability is the durability of a client whose Config leaves it
// empty.
const DefaultDurability = DurabilityOrdered

// sdkDurability applies the SDK default to an empty setting.
func sdkDurability(d Durability) Durability {
	if strings.TrimSpace(string(d)) == "" {
		return DefaultDurability
	}
	return d
}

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

// IndexConfig configures the SQLite sidecar and watch behavior.
type IndexConfig struct {
	DBPath       string
	Mode         IndexMode
	Interval     time.Duration
	Jitter       time.Duration
	BatchCommits int
	Fast         bool
	Fetch        bool
	OnlyChanges  bool
	EmitResults  bool
}

// DefaultConfig returns opinionated defaults for near real-time indexing.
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
