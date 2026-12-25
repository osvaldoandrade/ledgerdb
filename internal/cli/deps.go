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
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Config is what one invocation decided about the repository it works on,
// once its flags and the manifest are read: whether, and with which key,
// commits are signed, the stream layout and history mode of the repository,
// and the durability of writes. The use cases a command asks Deps for are
// configured with it.
//
// Invariants: after the pre-run of the root command, StreamLayout and
// HistoryMode are the manifest's (the defaults for the commands that run
// without it), and SignCommits is on whenever SignKey is set. Durability is
// the --durability value as given (LEDGERDB_DURABILITY, else "full"): "full"
// flushes the device before a write is acknowledged, "ordered" never
// corrupts but a power loss may lose the last writes, "relaxed" only makes
// the ref update atomic (bulk imports, tests).
// Why Durability is not validated here: the store validates it when a
// command writes, so an invalid value fails that command with
// domain.ErrInvalidDurability before the repository is touched, and a
// command that only reads never fails because of it.
type Config struct {
	SignCommits  bool
	SignKey      string
	StreamLayout domain.StreamLayout
	HistoryMode  domain.HistoryMode
	Durability   domain.Durability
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
// tree calls no member, so CommandTree builds one with the zero Deps.
// Concurrency: a member is called from the goroutine of the command that
// runs, and serve runs one request at a time; an implementation shares its
// state (the git runtime, the schema cache) between the invocations of its
// process.
type Deps struct {
	Repo        Repository
	Docs        Documents
	Collections Collections
	Index       Index
	Maintenance Maintenance
	Remote      Remote
	Recovery    Recovery
	Inspect     Inspection
	Resident    Resident
}

// Repository is what the root command and the repository commands (init,
// clone, status, repair manifest) need.
type Repository interface {
	// LoadManifest returns the manifest of the repository at repoPath:
	// db.yaml when it exists, else the format detected from the documents,
	// else the defaults. Errors: the problems of a damaged db.yaml; an
	// error wrapping domain.ErrFormatAmbiguous when db.yaml is missing and
	// the documents disagree.
	LoadManifest(ctx context.Context, repoPath string) (domain.Manifest, error)
	InitService(cfg Config) *repoapp.InitService
	CloneService(cfg Config) *repoapp.CloneService
	StatusService(cfg Config) *repoapp.StatusService
	// RepairManifestService works through the git runtime of the process
	// and needs no Config: it reads the documents and writes db.yaml, never
	// a commit.
	RepairManifestService() *repoapp.RepairManifestService
}

// Documents is what the doc commands need.
type Documents interface {
	PutService(cfg Config) *docapp.PutService
	GetService(cfg Config) *docapp.GetService
	PatchService(cfg Config) *docapp.PatchService
	DeleteService(cfg Config) *docapp.DeleteService
	RevertService(cfg Config) *docapp.RevertService
	LogService(cfg Config) *docapp.LogService
}

// Collections is what collection apply and the migrate commands need.
type Collections interface {
	// CollectionService returns the collection use case and the policy
	// store that its schema enforcement switch writes to, both on the
	// store of cfg.
	CollectionService(cfg Config) (*collectionapp.Service, collectionapp.PolicyStore)
	MigrateService(cfg Config) *migrateapp.Service
}

// Index is what the commands of the SQLite sidecar need: index sync and
// index watch, with the telemetry of the watch, and query explain.
type Index interface {
	// IndexSync opens the sidecar at db, creating it, with relaxed SQLite
	// durability when fast, and returns the sync use case that fills it
	// from the repository of cfg, and the sidecar, to close once the sync
	// is done. Opening the sidecar does not consult ctx: SQLite's busy
	// timeout bounds its wait.
	IndexSync(ctx context.Context, cfg Config, db string, fast bool) (*indexapp.SyncService, io.Closer, error)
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
	GCService(cfg Config) *maintenanceapp.GCService
	SnapshotService(cfg Config) *maintenanceapp.SnapshotService
	// RunService and DoctorService work through the git runtime of the
	// process and need no Config: neither writes a commit.
	RunService() *maintenanceapp.RunService
	DoctorService() *doctorapp.Service
}

// Remote is what sync, push and the automatic sync around every write need
// from origin: they have no use case.
type Remote interface {
	// Fetch fetches origin's main and fast-forwards local main to it when
	// that discards nothing.
	Fetch(ctx context.Context, cfg Config, repoPath string) error
	// Sync integrates origin's main and pushes local commits without
	// discarding any (see `ledgerdb sync --help`).
	Sync(ctx context.Context, cfg Config, repoPath string, opts domain.SyncOptions) (domain.SyncResult, error)
	// Push pushes local main to origin as a fast-forward.
	Push(ctx context.Context, cfg Config, repoPath string) error
}

// Recovery is what backup, backup verify, restore and truncate need.
type Recovery interface {
	BackupService(cfg Config) *drapp.BackupService
	RestoreService(cfg Config) *drapp.RestoreService
	TruncateService(cfg Config) *drapp.TruncateService
}

// Inspection is what inspect blob, integrity verify, stats and diff need.
type Inspection interface {
	InspectService(cfg Config) *inspectapp.Service
	VerifyService(cfg Config) *integrityapp.VerifyService
	StatsService(cfg Config) *statsapp.Service
	DiffService(cfg Config) *statsapp.DiffService
}

// Resident is what serve, the resident process, needs beyond the commands
// it runs.
type Resident interface {
	// MainHead returns the commit refs/heads/main of the repository at
	// repoPath points to, "" before the first commit. It reads the ref file
	// directly, cheap enough to call around every request, and does not
	// consult ctx.
	MainHead(ctx context.Context, repoPath string) (string, error)
	// ObjectStats counts the objects of the repository at repoPath that
	// maintenance would consolidate.
	ObjectStats(ctx context.Context, repoPath string) (maintenanceapp.ObjectStats, error)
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
