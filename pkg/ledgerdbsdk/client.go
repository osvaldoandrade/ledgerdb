package ledgerdbsdk

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// Client is an open repository: the configuration New normalized, the
// repository path New resolved, the format of the repository, the git store
// every use case of the client is built on, and, once opened, the SQLite
// sidecar and the index watch.
//
// Invariants: cfg, host, repoPath, layout, historyMode, late and store are
// set by New and never change; cfg.StreamLayout and cfg.HistoryMode name
// layout and historyMode, and store is bound to repoPath. layout and
// historyMode are the format of the repository, unless late is set: they
// are then what New assumed where no repository was, cfg keeps the format
// as configured, and bound holds the format of the repository once an
// operation read it; it is written once. Either way the operations read
// the format through format. indexStore and db are both nil
// (before OpenIndex, after Close) or db is the database handle of
// indexStore. watch is nil or the last watch started, and at most one loop
// runs: a watch leaves the client only once its loop has ended, so a watch
// that is being stopped stays where every stopper finds it and no start
// takes its place meanwhile. counted is set from New to the first Close:
// the client counts among the open ones of its host.
// Concurrency: see the package comment. mu guards indexStore and db, watchMu
// guards watch; StartIndexWatch and Close take mu while they hold watchMu,
// and nothing takes the two in the other order. closing is held by Close
// from its first line to its last, before the two others, and by nothing
// else; it guards counted.
type Client struct {
	// cfg is the configuration as New normalized it: defaults applied, and
	// the format of the repository in StreamLayout and HistoryMode (for a
	// late client, the format as configured). Its RepoPath stays as
	// configured.
	cfg Config
	// host is the process the client was made on: New's is the one of the
	// whole process (process), a test's its own.
	host *host
	// repoPath is cfg.RepoPath trimmed and made absolute by New, once: the
	// repository every store and use case of the client works on.
	repoPath string
	// repoFormat holds layout and historyMode, the format of the
	// repository: its manifest's, or the configured one when there is
	// nothing to detect. Embedded, so that the two read as fields of the
	// client and format returns them as one value.
	repoFormat
	// bound is the format of the repository of a late client, once an
	// operation read it (bind); nil before, and for every other client.
	bound atomic.Pointer[repoFormat]
	// store is the git store of the client, bound to repoPath, with its
	// signing and durability, on the runtime of the host: every use case
	// of the client is built on it (repo), with the history mode of the
	// repository for the writes and the syncs.
	store *gitrepo.Store

	mu         sync.Mutex
	indexStore *sqliteindex.Store // the open sidecar
	db         *sql.DB            // the database handle of indexStore

	watchMu sync.Mutex
	watch   *watchState

	// closing puts the calls of Close in line: one that finds another at
	// work returns only once that one has closed the sidecar.
	closing sync.Mutex
	counted bool
	// late reports a client New made where there was no repository: its
	// format is the one of the repository that is made there (bind). It
	// sits beside counted so that the client is no larger for it.
	late bool
}

// repoFormat is the format a client reads and writes its repository in.
type repoFormat struct {
	layout      domain.StreamLayout
	historyMode domain.HistoryMode
}

// New returns a client of the repository at cfg.RepoPath, without opening
// the sidecar or starting a watch. It applies the defaults of the settings
// cfg leaves at zero (see Config), resolves the path once, trimmed and made
// absolute against the working directory (cleaned, nothing expanded, a
// symbolic link kept), reads the format of the repository (db.yaml; without
// it, the format of its documents; without documents, the defaults) and
// checks the configured format and durability. A path that is not a
// repository yet is accepted: every operation then fails with the error of
// its adapter, until a repository is made there, whose format the client
// then reads (see Client.bind).
//
// Guarantees: nothing is written, and no switch of the process is touched:
// the writes of every client merge their packs in the background from the
// moment the process is made (see host), whatever New returns. The
// client works on the resolved path for its whole life, whatever the
// working directory later is; RepoPath and the default sidecar path
// (Config.Index.DBPath) keep the path as configured. The client counts
// among the open ones of the process until its first Close: while one is
// open, the pack files the process keeps open stay open.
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
// Why no context: the signature is the public API (see newClient for what
// bounds the read of the repository).
//
// Time: O(m) | Space: O(m) with db.yaml, where m is its size; without it,
// the cost of detecting the format (see gitrepo.Runtime.ResolveManifest).
func New(cfg Config) (*Client, error) {
	return newClient(process(), cfg)
}

// newClient is New on the host h: New gives it the host of the process, a
// test one of its own.
//
// Guarantees, errors and concurrency: those of New.
// Why context.Background(): New has no context to give, so nothing ends
// the read of the repository early. What bounds it: db.yaml is one small
// file; without it the format is sampled from one stream of each
// collection, O(c·w), after a wait for the operation of this process that
// holds the handle of the repository, which the adapter keeps short (a scan
// lets the others in between two streams, and git runs outside the handle,
// except on Windows).
// Why the trimmed path reads db.yaml: through the path as configured, a
// path with a blank around it named no file, and a repository without
// documents was opened with the defaults whatever its db.yaml said.
//
// Time: see New.
func newClient(h *host, cfg Config) (*Client, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	given := strings.TrimSpace(normalized.RepoPath)
	repoPath, err := filepath.Abs(given)
	if err != nil {
		return nil, fmt.Errorf("resolve repo path: %w", err)
	}
	f, _, found, err := h.readFormat(context.Background(), repoPath, given, normalized.StreamLayout, normalized.HistoryMode)
	if err != nil {
		return nil, err
	}
	durability, err := domain.ParseDurability(string(sdkDurability(normalized.Durability)))
	if err != nil {
		return nil, err
	}
	// Without a repository at the path, which the read of the format found
	// out, the client is late: it gets the format of the repository that is
	// made there (bind), and its cfg keeps the format as configured, for
	// bind to hold that repository to. A repository that says nothing yet
	// keeps the format New assumed for life, as it always did.
	c := &Client{cfg: normalized, host: h, repoPath: repoPath, repoFormat: f, counted: true, late: !found}
	if found {
		c.cfg.StreamLayout, c.cfg.HistoryMode = StreamLayout(f.layout), HistoryMode(f.historyMode)
	}
	c.store = h.Git.NewStore(repoPath, gitrepo.StoreOptions{SignCommits: normalized.SignCommits, SignKey: normalized.SignKey, Durability: durability})
	h.enter()
	return c, nil
}

// shared returns the host of c: the one New made it on, or the host of the
// process for a Client that New did not make. OpenIndex, Maintain and
// Doctor reach the process through it, as every call did while the host was
// a variable of the package: a zero Client then gets the errors those three
// always gave it (a sidecar path and a repository path that are required)
// instead of a host that is not there.
//
// Concurrency: safe from any goroutine; host never changes.
func (c *Client) shared() *host {
	if c.host != nil {
		return c.host
	}
	return process()
}

// repo returns what the use cases of c are built on: its store, with the
// path of its repository and the process of its host, as the constructors
// the CLI shares take them (core.Repo). A value of four words, made where a
// use case is built: the client holds each of the three once.
func (c *Client) repo() core.Repo {
	return c.host.RepoOf(c.store, c.repoPath)
}

// readFormat reads the format of the repository at repoPath for a client
// configured with layout and mode, and says where it came from, and whether
// anything was found at the path at all: the manifest as the CLI resolves
// it (db.yaml, read through given, which is not versioned, so a clone lacks
// it; else the format detected from the documents; else the defaults),
// with the configured format checked against it
// (resolveManifestOverrides). found is false only for a path that holds
// neither db.yaml nor a repository.
//
// Requires: given names the directory repoPath names, or is repoPath.
// Errors: those of gitrepo.Runtime.ResolveManifestFound, which quote given;
// those of resolveManifestOverrides.
// Concurrency: safe from any goroutine; the detection holds the handle of
// the repository.
//
// Time: see gitrepo.Runtime.ResolveManifest.
func (h *host) readFormat(ctx context.Context, repoPath, given string, layout StreamLayout, mode HistoryMode) (f repoFormat, source gitrepo.ManifestSource, found bool, err error) {
	manifest, source, found, err := h.Git.ResolveManifestFound(ctx, repoPath, given)
	if err != nil {
		return repoFormat{}, "", false, err
	}
	f, err = resolveManifestOverrides(layout, mode, manifest, source)
	return f, source, found, err
}

// format returns the format of the repository of c: the one New read, or,
// for a client New made where no repository was, the one bind reads.
//
// Errors: those of bind; none for a client New made on a repository.
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1) for every client but one whose format is not
// bound yet (see bind).
func (c *Client) format(ctx context.Context) (repoFormat, error) {
	if !c.late {
		return c.repoFormat, nil
	}
	return c.bind(ctx)
}

// bind returns the format of the repository of c, a client New made where
// no repository was: the bound one, or the one it reads now, which it binds
// when the repository says what its format is (db.yaml, or its documents).
//
// Guarantees: a format is bound once and never read again: from then on a
// call costs one load, no lock, no allocation and no I/O. Until then every
// call reads the repository as New did: a path that still holds no
// repository, or a repository that has neither db.yaml nor documents, gives
// the format New assumed, without an error, and the operation goes on as it
// always did.
// Errors: those of New for the format (see readFormat), which quote the
// resolved path: a db.yaml that does not read, documents that disagree
// (ErrFormatAmbiguous), a configured format the repository contradicts
// (ErrManifestMismatch). Nothing is bound then, and the operation that
// asked does not run.
// Concurrency: safe from any goroutine, without a lock: first operations
// that run at once each read the repository, and the first to end binds
// what all of them read.
// Why the resolved path reads db.yaml here: the working directory may have
// changed since New.
//
// Time: O(1) | Space: O(1) once bound; before, the cost of New's read.
func (c *Client) bind(ctx context.Context) (repoFormat, error) {
	if f := c.bound.Load(); f != nil {
		return *f, nil
	}
	f, source, _, err := c.host.readFormat(ctx, c.repoPath, c.repoPath, c.cfg.StreamLayout, c.cfg.HistoryMode)
	if err == nil && source != gitrepo.ManifestSourceDefault {
		read := f
		c.bound.CompareAndSwap(nil, &read)
	}
	return f, err
}

// Open returns a client as New does, with its sidecar open (OpenIndex) and,
// when cfg.AutoWatch is set, its index watch started (StartIndexWatch).
//
// Requires: with AutoWatch, ctx lives as long as the watch should: the
// watch ends when ctx does.
// Guarantees: on an error nothing of the client stays open, and it no
// longer counts among the open clients of the process.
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
	if err = client.OpenIndex(ctx); err == nil && client.cfg.AutoWatch {
		err = client.StartIndexWatch(ctx)
	}
	if err != nil {
		_ = client.Close()
		return nil, err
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
// The first Close of a client counts it out of the open clients of its
// process: once the last one is out, the pack files the process keeps open
// are closed a minute later, unless a client is made before (see
// host.leave); a client that is never closed keeps them open.
// Errors: the sidecar's when closing it fails; nil when it was not open, a
// Close that found another one at work included.
// Concurrency: safe from any goroutine, any number of times, and while the
// other clients of the process write. It takes closing for the whole call,
// then watchMu, then mu, and holds neither of the last two while it waits.
// It waits for the compaction of its own repository only (the writes of
// the other clients keep scheduling theirs, and a client must not wait for
// them all); the repository handles stay cached for the next client.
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
	c.store.WaitCompaction()
	if c.counted {
		c.counted = false
		c.host.leave()
	}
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

// resolveManifestOverrides returns the format of a client configured with
// layout and mode on a repository with manifest, which came from source:
// the stream layout and the history mode of the manifest, or the configured
// ones, which must agree with the manifest unless it holds only the
// defaults (nothing to detect).
//
// Guarantees: both values are valid (domain.NormalizeStreamLayout and
// NormalizeHistoryMode).
// Errors, in this order: "invalid stream layout: <v>"; the mismatch of the
// layout; "invalid history mode: <v>"; the mismatch of the history mode
// (see override).
// Concurrency: pure; safe from any goroutine.
// Why a mismatch fails: a client that wrote in another format than the
// repository's would put documents where its readers do not look.
func resolveManifestOverrides(layout StreamLayout, mode HistoryMode, manifest domain.Manifest, source gitrepo.ManifestSource) (repoFormat, error) {
	origin := manifestOrigins[source]
	l, err := override(streamLayouts, "stream layout", layout, manifest.StreamLayout, origin)
	if err != nil {
		return repoFormat{}, err
	}
	m, err := override(historyModes, "history mode", mode, manifest.HistoryMode, origin)
	if err != nil {
		return repoFormat{}, err
	}
	return repoFormat{domain.NormalizeStreamLayout(l), domain.NormalizeHistoryMode(m)}, nil
}
