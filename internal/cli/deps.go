package cli

import (
	"context"
	"io"
	"time"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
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
// a blank --repo fails as it always has.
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

// Deps is everything the commands need from outside the CLI, one interface
// per command family: the use cases of internal/app, configured for an
// invocation, and the adapters the CLI calls without a use case. The
// composition root (internal/wire) implements every family on one value per
// process, and pkg/ledgerdb hands it to Execute.
//
// Invariants: a Deps travels explicitly, by value: Execute, the invocation,
// the root command (RootOptions.deps), every command, the trees the REPL
// builds for its lines and the requests serve runs in-process, which
// therefore share the process the composition root made. Building a command
// tree calls no member, so CommandTree builds one with the zero Deps. A
// method that takes a Config works on the repository at cfg.RepoPath, as it
// is: one that returns a use case returns it bound to that repository and
// configured with the rest of cfg, built without I/O, so a command asks for
// one each time it runs.
// Concurrency: a member is called from the goroutine of the command that
// runs, and serve runs one request at a time; an implementation shares its
// state (the git runtime, the schema cache) between the invocations of its
// process.
// Why one interface per family: each is the port of the commands that use
// it, small and named by the consumer, and a test fakes only the family it
// needs.
type Deps struct {
	Repo        Repository  // the root command and init, clone, status, repair
	Docs        Documents   // doc put, get, patch, delete, revert, log
	Collections Collections // collection apply, migrate
	Index       Index       // index sync, index watch, query explain
	Maintenance Maintenance // maintenance gc, snapshot, run; doctor
	Remote      Remote      // sync, push, and the automatic sync of writes
	Recovery    Recovery    // backup, backup verify, restore, truncate
	Inspect     Inspection  // inspect blob, integrity verify, stats, diff
	Resident    Resident    // serve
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
	// StatusService returns `ledgerdb status` of the repository of cfg.
	StatusService(cfg Config) *repoapp.StatusService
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
	PutService(cfg Config) *docapp.PutService
	// GetService returns `doc get`.
	GetService(cfg Config) *docapp.GetService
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
	CollectionService(cfg Config) *collectionapp.Service
	// PolicyService returns the schema enforcement switch of `collection
	// apply --enforce-schema` of the repository of cfg, on its store.
	PolicyService(cfg Config) *collectionapp.PolicyService
	// MigrateService returns the migrations of the repository of cfg, which
	// apply collections on its store and record the applied ones in
	// db.yaml.
	MigrateService(cfg Config) *migrateapp.Service
}

// Index is what the commands of the SQLite sidecar need: index sync and
// index watch, with the telemetry of the watch, and query explain.
type Index interface {
	// IndexSync opens the sidecar at db, creating it, with relaxed SQLite
	// durability when fast, and returns a constructor of the sync use case
	// that fills it from the repository of cfg and reports to the observer
	// it is given (nil: nothing), and the sidecar, to close once the syncs
	// are done. A command calls the constructor once its observers exist,
	// after the sidecar opened. Opening the sidecar does not consult ctx:
	// SQLite's busy timeout bounds its wait.
	IndexSync(ctx context.Context, cfg Config, db string, fast bool) (func(indexapp.Observer) *indexapp.SyncService, io.Closer, error)
	// ServeMetrics registers the index metrics and serves them on /metrics
	// at addr ("auto" is 127.0.0.1:9090; a host other than a loopback one
	// only with allowPublic) until stop is called or ctx ends. It returns
	// the observer that feeds the metrics, the address it bound and stop;
	// onError gets the error the server fails with later, if any.
	ServeMetrics(ctx context.Context, addr string, allowPublic bool, onError func(error)) (indexapp.Observer, string, func() error, error)
	// OpenAuditLog opens the JSON Lines audit log at path ("-" writes to
	// stdout) and flushes it every flush until ctx ends. It returns the
	// observer that writes the records, and the log, to close once the
	// watch is done.
	OpenAuditLog(ctx context.Context, path string, stdout io.Writer, flush time.Duration) (indexapp.Observer, io.Closer, error)
	// ExplainQueryPlan runs query under EXPLAIN QUERY PLAN on a read-only
	// connection to the sidecar at db. Errors: domain.ErrInvalidSQL,
	// wrapped, when SQLite rejects the query or it holds more than one
	// statement; any other error when the sidecar cannot be read.
	ExplainQueryPlan(ctx context.Context, db, query string) ([]PlanRow, error)
}

// Maintenance is what the maintenance commands and doctor need.
type Maintenance interface {
	// GCService returns `maintenance gc` on the store of cfg.
	GCService(cfg Config) *maintenanceapp.GCService
	// SnapshotService returns `maintenance snapshot` on the store of cfg,
	// whose snapshots follow its history mode.
	SnapshotService(cfg Config) *maintenanceapp.SnapshotService
	// RunService returns `maintenance run` of the repository of cfg. Like
	// DoctorService, it works through the git runtime of the process, and
	// only the repository of cfg matters: neither writes a commit.
	RunService(cfg Config) *maintenanceapp.RunService
	// DoctorService returns the health report of `ledgerdb doctor` of the
	// repository of cfg.
	DoctorService(cfg Config) *doctorapp.Service
}

// Remote is what sync, push and the automatic sync around every write need
// from origin: they have no use case. Each method works on the repository
// of cfg through a store with the settings of cfg, so replayed commits are
// signed and flushed like the writes of the invocation.
type Remote interface {
	// Fetch fetches origin's main and fast-forwards local main to it when
	// that discards nothing.
	Fetch(ctx context.Context, cfg Config) error
	// Sync integrates origin's main and pushes local commits without
	// discarding any (see `ledgerdb sync --help`).
	Sync(ctx context.Context, cfg Config, opts domain.SyncOptions) (domain.SyncResult, error)
	// Push pushes local main to origin as a fast-forward; a rejected push
	// returns domain.ErrSyncConflict.
	Push(ctx context.Context, cfg Config) error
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
	TruncateService(cfg Config) *truncateapp.Service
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

// Resident is what serve, the resident process, needs beyond the commands
// it runs.
type Resident interface {
	// MainHead returns the commit refs/heads/main of the repository of cfg
	// points to, "" before the first commit. It reads the ref file
	// directly, cheap enough to call around every request, and does not
	// consult ctx.
	MainHead(ctx context.Context, cfg Config) (string, error)
	// ObjectStats counts the objects of the repository of cfg that
	// maintenance would consolidate.
	ObjectStats(ctx context.Context, cfg Config) (domain.ObjectStats, error)
	// CompactInBackground makes every write of the process merge its packs
	// on a goroutine of its own instead of inside the write.
	CompactInBackground()
	// WaitCompaction returns once the background compactions of the
	// process have finished.
	WaitCompaction()
}

// PlanRow is one step of a query plan as `query explain --json` prints it:
// its id, the id of the step it belongs to (0 at the top level) and what it
// does.
type PlanRow struct {
	ID     int    `json:"id"`
	Parent int    `json:"parent"`
	Detail string `json:"detail"`
}
