package ledgerdbsdk

import (
	"context"
	"database/sql"
	"fmt"
	"sync"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// process is what every client of this process shares: the git runtime
// (repository handles, background compaction, fetch locks, git version) and
// the cache of compiled schemas. It is the only package-level state of the
// SDK, and it lives as long as the process, because New and Open have no
// place to receive it and callers that create a client per operation rely on
// the handles, with their decoded objects and open pack files, and on the
// compiled schemas surviving from one client to the next.
var process = struct {
	git     *gitrepo.Runtime
	schemas *schema.Cache
}{git: gitrepo.NewRuntime(), schemas: schema.NewCache()}

// Client provides direct access to LedgerDB core services.
type Client struct {
	cfg         Config
	manifest    domain.Manifest
	layout      domain.StreamLayout
	historyMode domain.HistoryMode
	store       *gitrepo.Store

	mu         sync.Mutex
	indexStore *sqliteindex.Store
	db         *sql.DB

	// watchMu guards watch, the running index watch (nil when stopped).
	watchMu sync.Mutex
	watch   *watchState
}

// New creates a client without opening the SQLite index or starting a watch.
func New(cfg Config) (*Client, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	// A client lives as long as its process: merge write packs in the
	// background instead of inside the write that triggers it.
	process.git.SetBackgroundCompaction(true)
	manifest, source, err := loadManifest(normalized.RepoPath)
	if err != nil {
		return nil, err
	}

	layout, historyMode, err := resolveManifestOverrides(normalized, manifest, source)
	if err != nil {
		return nil, err
	}
	normalized.StreamLayout = StreamLayout(layout)
	normalized.HistoryMode = HistoryMode(historyMode)

	durability, err := domain.ParseDurability(string(sdkDurability(normalized.Durability)))
	if err != nil {
		return nil, err
	}
	store := process.git.NewStore(gitrepo.StoreOptions{
		SignCommits: normalized.SignCommits,
		SignKey:     normalized.SignKey,
		HistoryMode: historyMode,
		Durability:  durability,
	})

	return &Client{
		cfg:         normalized,
		manifest:    manifest,
		layout:      layout,
		historyMode: historyMode,
		store:       store,
	}, nil
}

// Open creates a client, opens the SQLite index, and starts watch if enabled.
func Open(ctx context.Context, cfg Config) (*Client, error) {
	client, err := New(cfg)
	if err != nil {
		return nil, err
	}
	if err := client.OpenIndex(ctx); err != nil {
		return nil, err
	}
	if client.cfg.AutoWatch {
		if err := client.StartIndexWatch(ctx); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	return client, nil
}

// Close stops the index watch (if running), waits for background pack
// compaction and closes SQLite.
func (c *Client) Close() error {
	_ = c.StopIndexWatch()
	process.git.WaitBackgroundCompaction()

	c.mu.Lock()
	indexStore := c.indexStore
	c.indexStore = nil
	c.db = nil
	c.mu.Unlock()

	if indexStore != nil {
		return indexStore.Close()
	}
	return nil
}

// RepoPath returns the configured repository path.
func (c *Client) RepoPath() string {
	return c.cfg.RepoPath
}

func (c *Client) syncOptions() (indexapp.SyncOptions, error) {
	mode, err := toDomainIndexMode(c.cfg.Index.Mode)
	if err != nil {
		return indexapp.SyncOptions{}, err
	}
	return indexapp.SyncOptions{
		Fetch:        c.cfg.Index.Fetch,
		AllowReset:   c.historyMode == domain.HistoryModeAmend,
		BatchCommits: c.cfg.Index.BatchCommits,
		Mode:         mode,
	}, nil
}

func (c *Client) indexDB() (*sql.DB, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db == nil {
		return nil, ErrIndexNotOpen
	}
	return c.db, nil
}

func (c *Client) ensureIndexStore() (*sqliteindex.Store, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.indexStore == nil {
		return nil, ErrIndexNotOpen
	}
	return c.indexStore, nil
}

// ErrFormatAmbiguous is returned by New and Open when db.yaml is missing and
// the documents in the repository do not share one stream format, so opening
// it with either layout would hide documents. Write db.yaml with
// `ledgerdb repair manifest` (choosing the format) before opening it.
var ErrFormatAmbiguous = domain.ErrFormatAmbiguous

// loadManifest resolves the manifest exactly like the CLI: db.yaml when
// present; otherwise the format detected from the documents (db.yaml is not
// versioned, so clones lack it); defaults when there is nothing to detect.
func loadManifest(repoPath string) (domain.Manifest, gitrepo.ManifestSource, error) {
	return process.git.ResolveManifest(context.Background(), repoPath)
}

// resolveManifestOverrides applies Config.StreamLayout/HistoryMode. They must
// agree with what the repository already holds (its db.yaml or, without one,
// the detected format of its documents): a mismatch returns
// ErrManifestMismatch instead of writing documents where readers will not
// look. Only a repository with nothing to detect takes the configured format.
func resolveManifestOverrides(cfg Config, manifest domain.Manifest, source gitrepo.ManifestSource) (domain.StreamLayout, domain.HistoryMode, error) {
	layout := manifest.StreamLayout
	historyMode := manifest.HistoryMode
	binding := source != gitrepo.ManifestSourceDefault

	if cfg.StreamLayout != "" {
		parsed, err := toDomainStreamLayout(cfg.StreamLayout)
		if err != nil {
			return "", "", err
		}
		if binding && parsed != manifest.StreamLayout {
			return "", "", fmt.Errorf("%w: stream layout %s, but the repository uses %s (%s)", ErrManifestMismatch, parsed, manifest.StreamLayout, describeManifestSource(source))
		}
		layout = parsed
	}
	if cfg.HistoryMode != "" {
		parsed, err := toDomainHistoryMode(cfg.HistoryMode)
		if err != nil {
			return "", "", err
		}
		if binding && parsed != manifest.HistoryMode {
			return "", "", fmt.Errorf("%w: history mode %s, but the repository uses %s (%s)", ErrManifestMismatch, parsed, manifest.HistoryMode, describeManifestSource(source))
		}
		historyMode = parsed
	}

	layout = domain.NormalizeStreamLayout(layout)
	historyMode = domain.NormalizeHistoryMode(historyMode)
	return layout, historyMode, nil
}

func describeManifestSource(source gitrepo.ManifestSource) string {
	if source == gitrepo.ManifestSourceDetected {
		return "detected from its documents; db.yaml is missing"
	}
	return "per db.yaml"
}

func toDomainStreamLayout(layout StreamLayout) (domain.StreamLayout, error) {
	switch layout {
	case StreamLayoutFlat:
		return domain.StreamLayoutFlat, nil
	case StreamLayoutSharded:
		return domain.StreamLayoutSharded, nil
	default:
		return "", fmt.Errorf("invalid stream layout: %s", layout)
	}
}

func toDomainHistoryMode(mode HistoryMode) (domain.HistoryMode, error) {
	switch mode {
	case HistoryModeAppend:
		return domain.HistoryModeAppend, nil
	case HistoryModeAmend:
		return domain.HistoryModeAmend, nil
	default:
		return "", fmt.Errorf("invalid history mode: %s", mode)
	}
}

func toDomainIndexMode(mode IndexMode) (indexapp.Mode, error) {
	switch mode {
	case IndexModeHistory:
		return indexapp.ModeHistory, nil
	case IndexModeState:
		return indexapp.ModeState, nil
	default:
		return "", fmt.Errorf("invalid index mode: %s", mode)
	}
}
