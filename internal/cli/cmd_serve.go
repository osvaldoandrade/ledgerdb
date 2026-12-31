package cli

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/spf13/cobra"
)

// The defaults and limits of serve.
const (
	// defaultMaintenanceLooseThreshold and defaultMaintenanceIdle are the
	// defaults of --maintenance-loose-threshold and --maintenance-idle.
	defaultMaintenanceLooseThreshold = 5000
	defaultMaintenanceIdle           = 30 * time.Second
	// autoMaintenanceLockTimeout keeps idle maintenance from stalling the
	// request loop while another process writes: it gives up on the
	// repository lock after this long and retries at the next idle period.
	autoMaintenanceLockTimeout = 2 * time.Second
	// serveMaxLine is the longest request line serve reads, newline
	// included: 2 GiB less one byte. A request carries a document inside its
	// line, and no document is larger: a transaction holds it in one
	// protobuf field, which that size bounds. A longer line is read to its
	// end, dropped, and answered with a validation error, so input without a
	// newline cannot grow the process until it is killed.
	serveMaxLine = math.MaxInt32
	// writeThroughBatch is the number of commits per SQLite transaction of
	// the write-through, when it replays history.
	writeThroughBatch = 200
	// serveStreamBase64 is the stdout_encoding or stderr_encoding of a
	// stream that is not valid UTF-8, and travels base64-encoded.
	serveStreamBase64 = "base64"
	// readsProtocol and writesProtocol end the validation error of a request
	// that names a standard stream of the process (protocolStreams), after
	// "invalid request: <name> would ".
	readsProtocol  = `read the serve protocol stream; send the content in "stdin" or a file`
	writesProtocol = "write to the serve protocol stream; name a file"
)

// serveRole is how serve treats a command.
type serveRole uint8

// The roles of a command inside serve (serveRoles).
const (
	// roleNone is the role of every command serveRoles does not list: it
	// runs inside serve like any other and leaves the sidecar alone.
	roleNone serveRole = iota
	// roleMutating is the role of a command that changes refs/heads/main or
	// the index specs of its repository (the document writes, maintenance
	// snapshot, sync, collection apply, migrate apply), and of restore,
	// which the help of serve lists with them: after one of them succeeds
	// against the serve repository, --index-db is refreshed. Any request
	// that moves main (also from another process) triggers that too.
	roleMutating
	// roleUnsupported is the role of a command that cannot run inside the
	// resident process: it never returns, blocking every later request
	// (serve, index watch), or reads the process stdin, which carries the
	// requests (repl).
	roleUnsupported
)

// The tables of serve. Each is never written and holds constants only, so
// the linker lays it out and nothing runs for it at start-up, in serve or in
// any other command; a map would be built by an init function on every run.
var (
	// serveRoles lists the commands serve treats apart, each by its path
	// below the root ("doc put") and with its role, sorted by path. A test
	// checks that every path names a command of the tree and that the paths
	// are in order: a command that is renamed, or added with a role, is
	// changed here.
	serveRoles = [...]struct {
		path string
		role serveRole
	}{
		{"collection apply", roleMutating},
		{"doc delete", roleMutating},
		{"doc patch", roleMutating},
		{"doc put", roleMutating},
		{"doc revert", roleMutating},
		{"index watch", roleUnsupported},
		{"maintenance snapshot", roleMutating},
		{"migrate apply", roleMutating},
		{"repl", roleUnsupported},
		{"restore", roleMutating},
		{"serve", roleUnsupported},
		{"sync", roleMutating},
	}
	// protocolStreams lists the names of the two standard streams of the
	// process that carry the protocol, as an argument of a request can
	// spell them, each with what a command that was given it would do to the
	// protocol: read requests from its input, or write between the
	// responses on its output. The text ends the validation error of the
	// request (streamOfProtocol).
	protocolStreams = [...]struct{ path, harm string }{
		{"/dev/stdin", readsProtocol},
		{"/dev/fd/0", readsProtocol},
		{"/proc/self/fd/0", readsProtocol},
		{"CONIN$", readsProtocol},
		{"/dev/stdout", writesProtocol},
		{"/dev/fd/1", writesProtocol},
		{"/proc/self/fd/1", writesProtocol},
		{"CONOUT$", writesProtocol},
	}
)

// serveRoleOf returns how serve treats cmd, by its path below the root of
// its tree ("doc put"): its role in serveRoles, roleNone for a command the
// table does not list, the root itself among them.
//
// Requires: cmd is a command of a tree of CommandTree, whose commands are at
// most one group below the root.
// Concurrency: reads cmd; safe on the goroutine of its tree.
// Why the path is put together here, from the two names, and not asked of
// cobra: a path that nothing keeps costs no allocation, and serve asks for
// the role of every request.
//
// Time: O(r) | Space: O(1), where r is the number of rows of the table; a
// row whose path has another length costs one comparison.
func serveRoleOf(cmd *cobra.Command) serveRole {
	path := cmd.Name()
	if group := cmd.Parent(); group != nil && group.HasParent() {
		path = group.Name() + " " + path
	}
	for _, row := range serveRoles {
		if row.path == path {
			return row.role
		}
	}
	return roleNone
}

// refuseUnsupported makes the command args resolve to in root fail with a
// validation error ("<command> is not supported inside serve") instead of
// running, when its role is roleUnsupported (serveRoleOf).
//
// Requires: root is a tree of CommandTree.
// Guarantees: only the command cobra will run for args is looked at, found
// as cobra finds it; the tree is otherwise left as it was built, and the
// children of no command are listed, which would sort them (see
// addCommands).
// Why the pre-run too: the rejection must come before the root's pre-run,
// which would resolve --repo and load its manifest first.
//
// Time: O(d·(a + n)) | Space: O(d·(a + n)), where a is len(args), d the
// depth of the command and n the largest number of subcommands and of flags
// of a command on the way to it: at each level cobra merges the inherited
// flags, strips the flags from the arguments and scans the subcommands.
func refuseUnsupported(root *cobra.Command, args []string) {
	cmd, _, err := root.Find(args)
	if err != nil || serveRoleOf(cmd) != roleUnsupported {
		return
	}
	name := strings.TrimPrefix(cmd.CommandPath(), root.Name()+" ")
	reject := func(*cobra.Command, []string) error {
		return validationError(fmt.Errorf("%q is not supported inside serve", name))
	}
	cmd.PersistentPreRunE, cmd.RunE, cmd.Run = reject, reject, nil
}

// serveOptions are the flags of serve, and what its invocation hands to
// every request.
type serveOptions struct {
	stdio           bool          // --stdio, the only transport, required
	indexDB         string        // --index-db: the sidecar kept at main, "" for none
	autoMaintenance bool          // --auto-maintenance
	looseThreshold  int           // --maintenance-loose-threshold
	idle            time.Duration // --maintenance-idle
	// passOn are the global flags serve itself was given (passedOn): every
	// request starts with them, so that --sync=false, --sign-key or
	// --durability given to serve hold for the requests that do not set
	// their own.
	passOn []string
}

// newServeCmd builds `ledgerdb serve`, the resident process: it runs CLI
// requests sent as JSON Lines on stdin, in-process, on the dependencies of
// its invocation, which every request shares (see its help).
//
// Errors: a validation error for flags serveOptions.validate rejects; those
// of newServer and of server.serveStdio.
// Concurrency: serve owns the process while it runs: its logger, which the
// pre-run of its invocation handed over, its signals and its background
// compaction.
//
// Time: O(1) | Space: O(1) to build; see server.run to run.
func newServeCmd(opts *RootOptions) *cobra.Command {
	so := serveOptions{
		autoMaintenance: true,
		looseThreshold:  defaultMaintenanceLooseThreshold,
		idle:            defaultMaintenanceIdle,
	}
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run a resident process that executes CLI requests sent as JSON Lines over stdio",
		Long: `Reads one JSON request per line from stdin and writes one JSON response per
line to stdout. Requests run sequentially, in-process, each on a fresh
command tree, so repository handles and pack indexes are loaded once:

  request:  {"id": <any JSON>, "args": ["--json", "doc", "get", "c", "id"], "stdin": "<optional>"}
  response: {"id": <same id>, "exit_code": 0, "stdout": "...", "stderr": "..."}

A response carries exactly what a CLI process run with the same arguments
would print and its exit code (errors as JSON on stderr with --json). Output
that is not valid UTF-8 is base64-encoded and flagged with
"stdout_encoding"/"stderr_encoding": "base64". Requests without --repo use
the serve --repo. Malformed requests get exit_code 2 and a validation error.
"serve", "repl" and "index watch" are rejected.

--index-db: after any request that moves refs/heads/main of the serve
repository, or after a successful doc put/patch/delete/revert, maintenance
snapshot, sync, collection apply, migrate apply or restore, serve runs
"index sync --mode state --fetch=false --fast" in-process and reports it in
"index_sync": {"ok": true, "last_commit": "..."} so the sidecar is always at
main (write-through).

--auto-maintenance: when no request arrived for --maintenance-idle and at
least --maintenance-loose-threshold objects were written since the last
maintenance (objects outside the largest pack, loose ones included),
"maintenance run" (incremental) executes between requests.

EOF on stdin ends the process with exit code 0; SIGINT/SIGTERM end it after
the in-flight request. stdout carries protocol lines only; logs go to stderr.`,
		Args:              noArgs,
		PersistentPreRunE: opts.configure,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := so.validate(); err != nil {
				return validationError(err)
			}
			so.passOn = passedOn(cmd)
			// The logger is the one the pre-run configured from the flags
			// of serve; a request never replaces it.
			srv, err := newServer(opts, so)
			if err != nil {
				return err
			}
			// Resident process: merge write packs in the background, and
			// finish any merge before exiting.
			opts.deps.Compaction.SetBackgroundCompaction(true)
			defer opts.deps.Compaction.WaitBackgroundCompaction()
			return srv.serveStdio(cmd)
		},
	}
	cmd.Flags().BoolVar(&so.stdio, "stdio", false, "Speak JSON Lines over stdin/stdout (required)")
	cmd.Flags().StringVar(&so.indexDB, "index-db", "", "SQLite sidecar to keep at main after every write (write-through)")
	cmd.Flags().BoolVar(&so.autoMaintenance, "auto-maintenance", so.autoMaintenance, "Run maintenance when idle and written objects pile up")
	cmd.Flags().IntVar(&so.looseThreshold, "maintenance-loose-threshold", so.looseThreshold, "Objects written since the last maintenance (loose or outside the largest pack) that make idle maintenance due")
	cmd.Flags().DurationVar(&so.idle, "maintenance-idle", so.idle, "Idle time before maintenance may run")
	return cmd
}

// validate checks the flags of serve and returns the first rule they break,
// in this order: serve speaks only stdio, and maintenance needs a threshold
// and an idle time above zero.
//
// Errors: the text of the broken rule, as its own error; the caller makes it
// a validation error.
//
// Time: O(r) | Space: O(1), where r is the number of rules, three.
func (so serveOptions) validate() error {
	for _, rule := range [...]struct {
		broken bool
		text   string
	}{
		{!so.stdio, "serve requires --stdio (the only supported transport)"},
		{so.looseThreshold <= 0, "--maintenance-loose-threshold must be greater than zero"},
		{so.idle <= 0, "--maintenance-idle must be greater than zero"},
	} {
		if rule.broken {
			return errors.New(rule.text)
		}
	}
	return nil
}

// server is the state of one serve process.
//
// Invariants: cfg.RepoPath and indexDB are absolute (indexDB "" for no
// sidecar); cfg, args, deps, env and prepare are set once. syncer is nil
// exactly while serve holds no open sidecar, and sidecar and sidecarFile
// are then their zero values.
// Concurrency: only the goroutine of the request loop (run) touches it.
type server struct {
	// cfg is the Config of the serve invocation bound to the serve
	// repository: cfg.RepoPath is the serve --repo, made absolute once, which
	// every request without a --repo of its own gets, and on which serve
	// reads main, keeps the sidecar and runs maintenance itself.
	cfg Config
	// args start the arguments of every request: --repo with the serve
	// repository, then the global flags serve itself was given, so that the
	// request's own, which follow, win (the last occurrence of a flag
	// counts).
	args    []string
	indexDB string        // --index-db
	idle    time.Duration // --maintenance-idle
	maxLine int           // the longest request line read: serveMaxLine; tests lower it
	log     *slog.Logger  // serve's logger, which is also the logger of its process
	// deps are the dependencies of the process serve runs in: every request
	// runs on them, so the requests share its repository handles,
	// compaction and schema cache.
	deps Deps
	// env is the environment of the invocation of serve: every request
	// reads its own through it.
	env func(string) string
	// prepare adjusts the command tree of every request before it runs:
	// refuseUnsupported, to which tests add commands of their own.
	prepare func(root *cobra.Command, args []string)

	// through decides when --index-db is brought to main (see writeThrough):
	// the policy of the index use case, on the clock of the due policy,
	// which the composition root gave it.
	through indexapp.WriteThroughPolicy
	// sidecar is --index-db while serve holds it open, syncer its sync and
	// sidecarFile the file it was opened at: opened by the first
	// write-through, closed and forgotten when a sync fails or the file is
	// no longer the one at its path, closed when the loop ends (see
	// runIndexSync, closeSidecar).
	sidecar     Sidecar
	syncer      IndexSyncer
	sidecarFile os.FileInfo

	// due decides when idle maintenance runs (see maybeMaintain): the
	// policy the composition root built, on the clock of the process.
	due maintenanceapp.DuePolicy
}

// newServer returns the state of a serve process for the invocation of
// opts: on the repository of its --repo as given, with the settings of its
// Config, which logs to its logger and runs every request on its
// dependencies and in its environment.
//
// Guarantees: of the dependencies only Resident.DuePolicy is called here,
// which builds a value; the counts and runs of maintenance reach them only
// when idle maintenance is due. Every request gets the serve repository and
// so.passOn, but for its --repo, which the absolute path replaces.
// Errors: the cause, wrapped, when a path cannot be made absolute; the
// error names the failed step.
// Why serve resolves its --repo itself, and even a blank one (the working
// directory): its pre-run is configure, not bind, and the absolute path is
// what it passes to every request and compares with theirs.
//
// Time: O(n) | Space: O(n), where n is the length of the two paths and of
// so.passOn, plus that of the working directory for a relative path.
func newServer(opts *RootOptions, so serveOptions) (*server, error) {
	repoPath, err := filepath.Abs(strings.TrimSpace(opts.RepoFlag))
	if err != nil {
		return nil, fmt.Errorf("resolve repository path: %w", err)
	}
	cfg := opts.Config
	cfg.RepoPath = repoPath
	indexDB := strings.TrimSpace(so.indexDB)
	if indexDB != "" {
		if indexDB, err = filepath.Abs(indexDB); err != nil {
			return nil, fmt.Errorf("resolve index path: %w", err)
		}
	}
	args := make([]string, 0, 2+len(so.passOn))
	args = append(args, "--repo", repoPath)
	for _, flag := range so.passOn {
		if !strings.HasPrefix(flag, "--repo=") {
			args = append(args, flag)
		}
	}
	due := opts.deps.Resident.DuePolicy(so.autoMaintenance, int64(so.looseThreshold))
	return &server{
		cfg:     cfg,
		args:    args,
		indexDB: indexDB,
		idle:    so.idle,
		maxLine: serveMaxLine,
		log:     opts.log,
		deps:    opts.deps,
		env:     opts.env,
		prepare: refuseUnsupported,
		through: indexapp.WriteThroughPolicy{Clock: due.Clock},
		due:     due,
	}, nil
}
