package cli

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Config is what one invocation decided about the repository it works on,
// once its flags and the manifest are read: the repository itself, whether,
// and with which key, commits are signed, the stream layout and history mode
// of the repository, and the durability of writes. The use cases a command
// asks Deps for are bound to that repository and configured with the rest.
//
// Invariants: after the pre-run of a command that works on --repo (preRun or
// bind), RepoPath is --repo resolved once, absolute and clean, or the flag as
// given when it is blank (see resolveRepoPath); it stays "" for the commands
// that do not work on --repo (clone, restore, serve, backup verify, version).
// After the pre-run of the root command, StreamLayout and HistoryMode are the
// manifest's (the defaults for the commands that run without it), and
// SignCommits is on whenever SignKey is set. Durability is the --durability
// value as given (LEDGERDB_DURABILITY, else "full"): "full" flushes the
// device before a write is acknowledged, "ordered" never corrupts but a power
// loss may lose the last writes, "relaxed" only makes the ref update atomic
// (bulk imports, tests).
// Why a blank RepoPath is kept: the use case bound to it reports
// domain.ErrRepoPathRequired at the point where it checks its arguments, so
// a blank --repo fails there, with that sentinel.
// Why Durability is not validated here: the store validates it when a
// command writes, so an invalid value fails that command with
// domain.ErrInvalidDurability before the repository is touched, and a
// command that only reads never fails because of it.
type Config struct {
	RepoPath     string              // --repo, resolved once by the pre-run
	SignCommits  bool                // --sign, or on because SignKey is set
	SignKey      string              // --sign-key: the key commits are signed with
	StreamLayout domain.StreamLayout // flat or sharded, from the manifest
	HistoryMode  domain.HistoryMode  // append or amend, from the manifest
	Durability   domain.Durability   // --durability, as given
}

// Deps is everything the commands need from outside the CLI, one member per
// command family: the use cases of internal/app, configured for an
// invocation, and the adapters the CLI calls without a use case. The
// composition root (internal/wire) fills it from one value per process, and
// pkg/ledgerdb hands it to Execute.
//
// Invariants: a Deps travels explicitly, by value: Execute, the invocation,
// the root command (RootOptions.deps), every command, the trees the REPL
// builds for its lines and the requests serve runs in-process, which
// therefore share the process the composition root made. Building a command
// tree calls no member, so the CLI reference is rendered from a tree built
// on the zero Deps. A method that takes a Config works on the repository at
// cfg.RepoPath, as it is: one that returns a use case returns it bound to
// that repository and configured with the rest of cfg, built without I/O,
// so a command asks for one each time it runs.
// Concurrency: a member, and the use case it returns, is called from the
// goroutine of the command that runs or, behind a spinner, from the
// goroutine of its step, which the command awaits (withSpinner): one
// goroutine at a time (the members of Index that take a callback call it
// from goroutines of their own), and serve runs one request at a time; an
// implementation shares its state (the git runtime, the schema cache)
// between the invocations of its process.
// Why one interface per family: each is the port of the commands that use
// it, small and named by the consumer, and a test fakes only the family it
// needs.
// Why some methods return a use case and others an interface: a command
// calls the use case of internal/app itself, whose package it imports for
// its options and results anyway. A method returns an interface the command
// declares next to itself (DocPutter in cmd_doc.go, IndexSyncer in
// cmd_index.go) where a test hands the command a fake use case, and where
// there is no use case to return: the command then calls the adapter, which
// the composition root hands over as that interface (StatusReader,
// GarbageCollector, QueryExplainer, Compactor, LogSink).
type Deps struct {
	Repo        Repository  // the root command and init, clone, status, repair
	Docs        Documents   // doc put, get, patch, delete, revert, log
	Collections Collections // collection apply, migrate
	Index       Index       // index sync, index watch, query explain
	Maintenance Maintenance // maintenance gc, snapshot, run; doctor
	Remote      Remote      // sync, push, and the automatic sync of writes
	Recovery    Recovery    // backup, backup verify, restore, truncate
	Inspect     Inspection  // inspect blob, integrity verify, stats, diff
	Resident    Resident    // serve: what it reads and decides between requests
	Compaction  Compactor   // serve: the pack compaction of its process
	Log         LogSink     // the invocation of the process: where its logger goes
}

// LogSink is what the invocation a process was started for hands its logger
// to (RootOptions.logging): the process, which logs through it what no
// command reports, such as a merge of packs that failed after a write was
// acknowledged.
type LogSink interface {
	// SetLogger makes logger the logger of the process. The invocation
	// calls it once, in its pre-run, before its command runs.
	SetLogger(logger *slog.Logger)
}

// Repository is what the root command and the repository commands (init,
// clone, status, repair manifest) need.
type Repository interface {
	// LoadManifest returns the manifest of the repository of cfg: db.yaml
	// when it exists, else the format detected from the documents, else
	// the defaults. given is --repo as the user wrote it: db.yaml is read
	// through it, and the advice that ends the error of a damaged one
	// quotes it. Errors: the problems of a damaged db.yaml; an error
	// wrapping domain.ErrFormatAmbiguous when db.yaml is missing and the
	// documents disagree.
	LoadManifest(ctx context.Context, cfg Config, given string) (domain.Manifest, error)
	// InitService returns `ledgerdb init` of the repository of cfg.
	InitService(cfg Config) *repoapp.InitService
	// CloneService returns `ledgerdb clone`, which creates a repository at
	// the path it is given, not at cfg.RepoPath, with the settings of cfg.
	CloneService(cfg Config) *repoapp.CloneService
	// StatusReader returns what `ledgerdb status` reads the repository of
	// cfg through: its store.
	StatusReader(cfg Config) StatusReader
	// RepairManifestService returns `ledgerdb repair manifest` of the
	// repository of cfg. It reads the documents through the git runtime of
	// the process and writes db.yaml, never a commit, so only the
	// repository of cfg matters.
	RepairManifestService(cfg Config) *repoapp.RepairManifestService
}

// Documents is what the doc commands need: each method returns the use case
// of one, on the repository of cfg, with its stream layout and, for the
// writes, its history mode.
type Documents interface {
	// PutService returns `doc put`.
	PutService(cfg Config) DocPutter
	// GetService returns `doc get`.
	GetService(cfg Config) DocGetter
	// PatchService returns `doc patch`.
	PatchService(cfg Config) *docapp.PatchService
	// DeleteService returns `doc delete`.
	DeleteService(cfg Config) *docapp.DeleteService
	// RevertService returns `doc revert`.
	RevertService(cfg Config) *docapp.RevertService
	// LogService returns `doc log`.
	LogService(cfg Config) *docapp.LogService
}

// Collections is what collection apply and the migrate commands need.
type Collections interface {
	// CollectionService returns `collection apply` of the repository of
	// cfg, on its store.
	CollectionService(cfg Config) CollectionApplier
	// PolicyService returns the schema enforcement switch of `collection
	// apply --enforce-schema` of the repository of cfg, on its store.
	PolicyService(cfg Config) *collectionapp.PolicyService
	// MigrateService returns the migrations of the repository of cfg, which
	// apply collections on its store and record the applied ones in
	// db.yaml.
	MigrateService(cfg Config) Migrator
	// OverwriteFile replaces the content of the file at path with data, as
	// os.WriteFile(path, data, 0644) does (a file that exists keeps its
	// mode, a symbolic link at path stays and the file it names is
	// written), but as a whole: a reader, and whoever looks after a crash,
	// finds the old file or the new one, never a cut one. `schema scaffold
	// --force` replaces its file through it; it works on no repository, and
	// does not consult ctx, which the file system calls do not take.
	OverwriteFile(ctx context.Context, path string, data []byte) error
}

// Index is what the commands of the SQLite sidecar need: index sync and
// index watch, with the telemetry of the watch, and query explain.
type Index interface {
	// IndexSync opens the sidecar at db, creating it, with relaxed SQLite
	// durability when fast, for syncs from the repository of cfg. The
	// opening checks, and when needed migrates, the schema of the sidecar
	// under ctx: when ctx ends first, the error wraps ctx's and nothing
	// stays open.
	IndexSync(ctx context.Context, cfg Config, db string, fast bool) (Sidecar, error)
	// ServeMetrics registers the index metrics and serves them on /metrics
	// at addr ("auto" is 127.0.0.1:9090; a host other than a loopback one
	// only with allowPublic) until the server is stopped or ctx ends.
	// onError gets the error the server fails with later, if any, from the
	// goroutine of the server.
	ServeMetrics(ctx context.Context, addr string, allowPublic bool, onError func(error)) (MetricsServer, error)
	// OpenAuditLog opens the JSON Lines audit log opts describes and
	// flushes it every opts.Flush until ctx ends.
	OpenAuditLog(ctx context.Context, opts AuditLogOptions) (AuditLog, error)
	// QueryExplainer returns what `query explain` reads the plan of a query
	// through: the sidecar adapter, which opens the sidecar the command
	// names on a query-only connection. It takes no Config: it works on no
	// repository.
	QueryExplainer() QueryExplainer
	// Sleeper returns what `index watch` waits through between two syncs,
	// and draws the jitter of its waits from: the timer of the process.
	Sleeper() chain.Sleeper
}

// Sidecar is a sidecar an index command opened (Index.IndexSync): the
// constructor of its syncs and the sidecar itself, to close once the syncs
// are done.
//
// Why a constructor and not the sync: index watch makes its observers only
// once the sidecar opened, so that a failure to open it comes first, and a
// sync is complete once built.
type Sidecar struct {
	// New returns the sync use case that fills the sidecar from the
	// repository it was opened for and reports to observer (nil: nothing).
	New func(observer indexapp.Observer) IndexSyncer
	// Closer closes the sidecar.
	io.Closer
}

// MetricsServer is the metrics endpoint of an index watch, serving
// (Index.ServeMetrics).
type MetricsServer struct {
	Observer indexapp.Observer // feeds the metrics with every sync
	Addr     string            // the address the server bound
	Stop     func() error      // ends the server and waits for it
}

// AuditLogOptions say where the audit log of an index watch goes and how it
// is flushed (Index.OpenAuditLog).
type AuditLogOptions struct {
	// Path is the file the records are appended to; "-" writes them to
	// Stdout, from the goroutine of the flusher, so Stdout must take writes
	// from several goroutines.
	Path   string
	Stdout io.Writer
	// Flush is the interval between two flushes of the buffered records.
	Flush time.Duration
	// OnError gets the error of every flush that fails but the last one,
	// which closing the log returns: a tick of the flusher, or a full
	// buffer written out during a sync, from the goroutine that flushed,
	// which may be two at once. The records that flush held are lost, and
	// nobody else is told.
	OnError func(error)
}

// AuditLog is an open audit log of an index watch (Index.OpenAuditLog): the
// observer that writes a record of every sync, and the log, to close once
// the watch is done; the error of closing it is the one of its last flush.
type AuditLog struct {
	Observer indexapp.Observer
	io.Closer
}

// Maintenance is what the maintenance commands and doctor need.
type Maintenance interface {
	// GarbageCollector returns what `maintenance gc` runs git gc on the
	// repository of cfg through: its store.
	GarbageCollector(cfg Config) GarbageCollector
	// SnapshotService returns `maintenance snapshot` on the store of cfg,
	// whose snapshots follow its history mode.
	SnapshotService(cfg Config) Snapshotter
	// RunService returns `maintenance run` of the repository of cfg. Like
	// DoctorService, it works through the git runtime of the process, and
	// only the repository of cfg matters: neither writes a commit.
	RunService(cfg Config) MaintenanceRunner
	// DoctorService returns the health report of `ledgerdb doctor` of the
	// repository of cfg.
	DoctorService(cfg Config) Diagnoser
}

// Remote is what sync, push and the automatic sync around every write need
// from origin.
type Remote interface {
	// RemoteService returns the exchanges of the repository of cfg with its
	// origin, through a store with the settings of cfg, so replayed commits
	// are signed and flushed like the writes of the invocation, and in its
	// history mode.
	RemoteService(cfg Config) *remoteapp.Service
}

// Recovery is what backup, backup verify, restore and truncate need.
type Recovery interface {
	// BackupService returns `ledgerdb backup` of the repository of cfg.
	BackupService(cfg Config) *drapp.BackupService
	// RestoreService returns `ledgerdb restore` and `backup verify`, which
	// create a repository at a target of their own, not at cfg.RepoPath,
	// and verify it through a store with the settings of cfg.
	RestoreService(cfg Config) *drapp.RestoreService
	// TruncateService returns `ledgerdb truncate` on the store of cfg.
	TruncateService(cfg Config) Truncater
}

// Inspection is what inspect blob, integrity verify, stats and diff need.
type Inspection interface {
	// InspectService returns `inspect blob` on the store of cfg.
	InspectService(cfg Config) *inspectapp.Service
	// VerifyService returns `integrity verify` on the store of cfg.
	VerifyService(cfg Config) *integrityapp.VerifyService
	// StatsService returns `ledgerdb stats` on the store of cfg.
	StatsService(cfg Config) *statsapp.Service
	// DiffService returns `ledgerdb diff` on the store of cfg.
	DiffService(cfg Config) *statsapp.DiffService
}

// Resident is what serve, the resident process, reads and decides between
// the requests it runs.
type Resident interface {
	// MainHead returns the commit refs/heads/main of the repository of cfg
	// points to, "" before the first commit. It reads the ref file
	// directly, cheap enough to call around every request, and does not
	// consult ctx.
	MainHead(ctx context.Context, cfg Config) (string, error)
	// ObjectStats counts the objects of the repository of cfg that
	// maintenance would consolidate. It only reads and takes no lock, so
	// serve calls it between requests while other processes write: the
	// counts are then approximate, which the due policy they feed allows
	// for (a threshold, not an equality).
	ObjectStats(ctx context.Context, cfg Config) (domain.ObjectStats, error)
	// DuePolicy returns the policy that decides when the idle maintenance
	// of a resident process runs: enabled or not, due once threshold
	// objects were written since the last run, and timing the wait after a
	// failed run with the clock of the process.
	DuePolicy(enabled bool, threshold int64) maintenanceapp.DuePolicy
}

// Compactor switches the pack compaction of the process serve runs in. The
// git runtime of the process implements it: the composition root hands it
// over as it is.
type Compactor interface {
	// SetBackgroundCompaction makes every write of the process merge its
	// packs on a goroutine of the runtime (on) or inside the write (off).
	SetBackgroundCompaction(on bool)
	// WaitBackgroundCompaction returns once the background compactions of
	// the process have finished.
	WaitBackgroundCompaction()
}
