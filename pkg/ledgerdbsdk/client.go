// Package ledgerdbsdk is the Go SDK of LedgerDB, for programs that embed it.
// A Client opens a repository and reads and writes its documents in process,
// through the use cases the ledgerdb CLI runs; it keeps the SQLite sidecar of
// the repository in sync, once or with a watch, and queries it; and it
// syncs, maintains and diagnoses the repository.
//
// The package is a composition root: it builds the use cases of its clients
// with the constructors it shares with the CLI (internal/wire/core), so a
// client writes exactly what the CLI writes, and names itself the two
// adapters it configures or reads directly, the git store and the SQLite
// sidecar; and it never imports the CLI or the CLI's composition root
// (internal/wire), so a program that embeds it links neither cobra nor
// Prometheus.
//
// Invariants: every client of a process works on the git runtime of the
// process (see process), so clients of one repository share its handle, its
// pack compaction and its fetch lock. New resolves the repository path once,
// and every store and use case of the client is bound to the absolute path
// it resolved, so two spellings of one path share one handle too. A client
// writes in the format of its repository, which New reads and which never
// changes afterwards.
// Errors: the Err* variables of errors.go are the sentinels a caller can
// match with errors.Is; any other error carries the text of the use case or
// adapter that failed, as the CLI prints it.
// Concurrency: a Client may be used from any number of goroutines. Its
// settings never change after New, its document calls build their use cases
// per call, and its sidecar and its watch are guarded by locks of their own.
// Concurrent writes are safe: the git adapter serializes the writers of a
// process, and the writers of different processes compare and swap main.
package ledgerdbsdk

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// process returns what every client of this process shares, built by the
// constructors the CLI uses too (internal/wire/core): the git runtime
// (repository handles, background compaction, fetch locks, the version of
// git) and the cache of compiled schemas.
//
// Invariants: the only package-level state of the SDK. The first call makes
// it, with background pack compaction on, and every call returns that one:
// it is never replaced and never closed, so it lives as long as the
// process, and Client.Close waits for the compaction of its own repository
// and leaves its handles open for the next client.
// Concurrency: safe from any number of goroutines: sync.OnceValue makes it
// once, and core.Process is safe for concurrent use.
// Why package-level: New and Open, the public API, have no place to receive
// it, and callers that create a client per operation rely on the handles,
// with their decoded objects and open pack files, and on the compiled
// schemas surviving from one client to the next.
// Why made on first use: a program that links the SDK and opens no client
// builds no runtime.
// Why compaction is switched on here and not by New: the switch belongs to
// the process, which has one owner; a client that failed to open has
// nothing to say about the writes of the others.
// Why background compaction at all: the process of a client outlives its
// writes, so no write needs to wait for the merge of packs it triggers.
var process = sync.OnceValue(func() *core.Process {
	p := core.NewProcess()
	p.Git.SetBackgroundCompaction(true)
	return p
})

// Client is an open repository: the configuration New normalized, the
// repository path New resolved, the format of the repository, the git store
// every use case of the client is built on, and, once opened, the SQLite
// sidecar and the index watch.
//
// Invariants: cfg, repoPath, layout, historyMode and repo are set by New and
// never change; cfg.StreamLayout and cfg.HistoryMode name layout and
// historyMode, and repo is bound to repoPath. indexStore and db are both nil
// (before OpenIndex, after Close) or db is the database handle of
// indexStore. watch is nil or the last watch started, and at most one loop
// runs: a watch leaves the client only once its loop has ended, so a watch
// that is being stopped stays where every stopper finds it and no start
// takes its place meanwhile.
// Concurrency: see the package comment. mu guards indexStore and db, watchMu
// guards watch; StartIndexWatch and Close take mu while they hold watchMu,
// and nothing takes the two in the other order. closing is held by Close
// from its first line to its last, before the two others, and by nothing
// else.
type Client struct {
	// cfg is the configuration as New normalized it: defaults applied, and
	// the format of the repository in StreamLayout and HistoryMode. Its
	// RepoPath stays as configured.
	cfg Config
	// repoPath is cfg.RepoPath trimmed and made absolute by New, once: the
	// repository every store and use case of the client works on.
	repoPath string
	// layout and historyMode are the format of the repository: its
	// manifest's, or the configured one when there is nothing to detect.
	layout      domain.StreamLayout
	historyMode domain.HistoryMode
	// repo is the git store of the client, bound to repoPath, with its
	// signing and durability, on the runtime of the process: every use case
	// of the client is built on it, with historyMode for the writes and the
	// syncs.
	repo core.Repo

	mu         sync.Mutex
	indexStore *sqliteindex.Store // the open sidecar
	db         *sql.DB            // the database handle of indexStore

	watchMu sync.Mutex
	watch   *watchState

	// closing puts the calls of Close in line: one that finds another at
	// work returns only once that one has closed the sidecar.
	closing sync.Mutex
}

// New returns a client of the repository at cfg.RepoPath, without opening
// the sidecar or starting a watch. It applies the defaults of the settings
// cfg leaves at zero (see Config), resolves the path once, trimmed and made
// absolute against the working directory (cleaned, nothing expanded, a
// symbolic link kept), reads the format of the repository (db.yaml; without
// it, the format of its documents; without documents, the defaults) and
// checks the configured format and durability. A path that is not a
// repository yet is accepted: every operation then fails with the error of
// its adapter.
//
// Guarantees: nothing is written, and no switch of the process is touched:
// the writes of every client merge their packs in the background from the
// moment the process is made (see process), whatever New returns. The
// client works on the resolved path for its whole life, whatever the
// working directory later is; RepoPath and the default sidecar path
// (Config.Index.DBPath) keep the path as configured.
// Errors, in this order: ErrRepoPathRequired for a blank path; "resolve repo
// path: <cause>" when a relative path meets a working directory that cannot
// be named; those of reading the manifest, among them an error wrapping
// ErrFormatAmbiguous when db.yaml is missing and the documents disagree;
// those of resolveManifestOverrides; an error that quotes the durability and
// lists the accepted ones when it is not full, ordered or relaxed (case and
// surrounding spaces do not matter).
// Concurrency: safe from any goroutine, as long as the process does not
// change its working directory meanwhile.
// Why the path is resolved here: the git adapter keys its handles and locks
// on the path it is given, and the use cases do no I/O of their own.
// Why no context: the signature is the public API; the format is detected
// under context.Background().
//
// Time: O(m) | Space: O(m) with db.yaml, where m is its size; without it,
// the cost of detecting the format (see gitrepo.Runtime.ResolveManifest).
func New(cfg Config) (*Client, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	repoPath, err := filepath.Abs(strings.TrimSpace(normalized.RepoPath))
	if err != nil {
		return nil, fmt.Errorf("resolve repo path: %w", err)
	}
	p := process()
	// The manifest as the CLI resolves it: db.yaml, which is not versioned,
	// so a clone lacks it; else the format detected from the documents;
	// else the defaults. db.yaml is read through the path as configured.
	manifest, source, err := p.Git.ResolveManifest(context.Background(), repoPath, normalized.RepoPath)
	if err != nil {
		return nil, err
	}
	layout, historyMode, err := resolveManifestOverrides(normalized, manifest, source)
	if err != nil {
		return nil, err
	}
	normalized.StreamLayout, normalized.HistoryMode = StreamLayout(layout), HistoryMode(historyMode)
	durability, err := domain.ParseDurability(string(sdkDurability(normalized.Durability)))
	if err != nil {
		return nil, err
	}
	return &Client{
		cfg:         normalized,
		repoPath:    repoPath,
		layout:      layout,
		historyMode: historyMode,
		repo: p.Repo(repoPath, gitrepo.StoreOptions{
			SignCommits: normalized.SignCommits,
			SignKey:     normalized.SignKey,
			Durability:  durability,
		}),
	}, nil
}

// Open returns a client as New does, with its sidecar open (OpenIndex) and,
// when cfg.AutoWatch is set, its index watch started (StartIndexWatch).
//
// Requires: with AutoWatch, ctx lives as long as the watch should: the
// watch ends when ctx does.
// Guarantees: on an error nothing of the client stays open.
// Errors: those of New, OpenIndex and StartIndexWatch, in this order.
// Concurrency: safe from any goroutine.
//
// Time: O(m) | Space: O(m), as New, where m is the size of db.yaml, plus
// opening the sidecar (see OpenIndex).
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

// Close stops the index watch and waits for its loop to end, waits for the
// background pack compaction of the repository of the client, and closes
// the sidecar. Only the sidecar and the watch close: the document calls of
// the client keep working, and OpenIndex opens the sidecar again.
//
// Guarantees: when it returns, no watch of the client syncs the sidecar it
// closed: the sidecar is closed only after the loop that used it has ended,
// and a StartIndexWatch that races it either started first, and is stopped
// here, or finds the sidecar gone and starts nothing. When it returns, the
// sidecar every earlier or concurrent Close took is closed too: the calls
// take turns, so none returns while another still holds the sidecar open.
// Errors: the sidecar's when closing it fails; nil when it was not open, a
// Close that found another one at work included.
// Concurrency: safe from any goroutine, any number of times, and while the
// other clients of the process write. It takes closing for the whole call,
// then watchMu, then mu, and holds neither of the last two while it waits.
// It waits for the compaction of its own repository only (the writes of
// the other clients keep scheduling theirs, and a client must not wait for
// them all); the repository handles stay open for the next client.
// Why both locks at once: StartIndexWatch reads the sidecar and registers
// its watch under watchMu, so taking the watch and the sidecar in one step
// leaves it no moment in which the watch is already stopped and the sidecar
// still there to start another on.
//
// Time: O(1) | Space: O(1), besides the waits for the sync the watch runs,
// for the compaction and for a Close in progress.
func (c *Client) Close() error {
	c.closing.Lock()
	defer c.closing.Unlock()

	c.watchMu.Lock()
	c.mu.Lock()
	w, store := c.watch, c.indexStore
	c.indexStore, c.db = nil, nil
	c.mu.Unlock()
	c.watchMu.Unlock()

	c.endWatch(w)
	c.repo.Store.WaitCompaction()
	if store != nil {
		return store.Close()
	}
	return nil
}

// RepoPath returns the repository path of the client, as configured, not as
// New resolved it.
func (c *Client) RepoPath() string {
	return c.cfg.RepoPath
}

// streamLayouts, historyModes and indexModes map the values a Config may
// give its format and its index mode to those of the use cases. A value
// missing from its table is invalid, and the lookup is exact: "Sharded" is
// not "sharded". Read-only.
var (
	streamLayouts = map[StreamLayout]domain.StreamLayout{
		StreamLayoutFlat:    domain.StreamLayoutFlat,
		StreamLayoutSharded: domain.StreamLayoutSharded,
	}
	historyModes = map[HistoryMode]domain.HistoryMode{
		HistoryModeAppend: domain.HistoryModeAppend,
		HistoryModeAmend:  domain.HistoryModeAmend,
	}
	indexModes = map[IndexMode]indexapp.Mode{
		IndexModeHistory: indexapp.ModeHistory,
		IndexModeState:   indexapp.ModeState,
	}
)

// manifestOrigins says where the format of a repository came from, in the
// words of a mismatch error, for the sources that bind the format of a
// client: db.yaml, and the format detected from the documents because
// db.yaml is missing. The defaults bind nothing and are absent. Read-only.
var manifestOrigins = map[gitrepo.ManifestSource]string{
	gitrepo.ManifestSourceFile:     "per db.yaml",
	gitrepo.ManifestSourceDetected: "detected from its documents; db.yaml is missing",
}

// setting returns the value table maps v to, v being the value of the
// setting called name.
//
// Errors: "invalid <name>: <v>" when table does not hold v; no sentinel
// matches it.
// Concurrency: reads a read-only table; safe from any goroutine.
func setting[K, V ~string](table map[K]V, name string, v K) (V, error) {
	parsed, ok := table[v]
	if !ok {
		return "", fmt.Errorf("invalid %s: %s", name, v)
	}
	return parsed, nil
}

// override returns one format setting of a client: the repository's value
// when configured is empty, else configured, which must be valid and, when
// origin names where the repository's format came from, equal to it.
//
// Errors: setting's; an error wrapping ErrManifestMismatch, "<name>
// <configured>, but the repository uses <repository's> (<origin>)", when the
// two differ.
// Concurrency: pure; safe from any goroutine.
func override[K, V ~string](table map[K]V, name string, configured K, repository V, origin string) (V, error) {
	if configured == "" {
		return repository, nil
	}
	v, err := setting(table, name, configured)
	if err != nil || origin == "" || v == repository {
		return v, err
	}
	return "", fmt.Errorf("%w: %s %s, but the repository uses %s (%s)", ErrManifestMismatch, name, v, repository, origin)
}

// resolveManifestOverrides returns the format of a client of cfg on a
// repository with manifest, which came from source: the stream layout and
// the history mode of the manifest, or those cfg sets, which must agree
// with the manifest unless it holds only the defaults (nothing to detect).
//
// Guarantees: both values are valid (domain.NormalizeStreamLayout and
// NormalizeHistoryMode).
// Errors, in this order: "invalid stream layout: <v>"; the mismatch of the
// layout; "invalid history mode: <v>"; the mismatch of the history mode
// (see override).
// Concurrency: pure; safe from any goroutine.
// Why a mismatch fails: a client that wrote in another format than the
// repository's would put documents where its readers do not look.
func resolveManifestOverrides(cfg Config, manifest domain.Manifest, source gitrepo.ManifestSource) (domain.StreamLayout, domain.HistoryMode, error) {
	origin := manifestOrigins[source]
	layout, err := override(streamLayouts, "stream layout", cfg.StreamLayout, manifest.StreamLayout, origin)
	if err != nil {
		return "", "", err
	}
	historyMode, err := override(historyModes, "history mode", cfg.HistoryMode, manifest.HistoryMode, origin)
	if err != nil {
		return "", "", err
	}
	return domain.NormalizeStreamLayout(layout), domain.NormalizeHistoryMode(historyMode), nil
}
