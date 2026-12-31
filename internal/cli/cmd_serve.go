package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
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
	// writeThroughBackoff is the wait after a failed write-through before a
	// request that changed nothing tries it again; it doubles with every
	// failure in a row, up to the cap of index watch
	// (indexapp.DefaultWatchMaxBackoff).
	writeThroughBackoff = time.Second
	// serveStreamBase64 is the stdout_encoding or stderr_encoding of a
	// stream that is not valid UTF-8, and travels base64-encoded.
	serveStreamBase64 = "base64"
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
	// processStdinPaths name the process stdin; a command that read one
	// inside serve would consume the protocol stream.
	processStdinPaths = []string{"/dev/stdin", "/dev/fd/0", "/proc/self/fd/0", "CONIN$"}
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

// serveRequest is one request line of the protocol.
//
// Invariants: the name of the type is part of the protocol: encoding/json
// quotes it in the error of a request whose fields have the wrong type
// ("Go struct field serveRequest.args"), which a characterization test pins.
type serveRequest struct {
	ID   json.RawMessage `json:"id"`   // echoed as it is; null when missing
	Args []string        `json:"args"` // the arguments, without "ledgerdb"
	// Stdin is the standard input of the command, empty when nil: what
	// `doc put --file -` and `doc patch --file -` read.
	Stdin *string `json:"stdin,omitempty"`
}

// serveIndexSync is the "index_sync" of a response: whether the
// write-through brought the sidecar to main, the commit it reached, or the
// message of its error.
type serveIndexSync struct {
	OK         bool   `json:"ok"`
	LastCommit string `json:"last_commit,omitempty"`
	Error      string `json:"error,omitempty"`
}

// serveResponse is one response line of the protocol. The order of its
// fields is the order of the keys on the wire.
type serveResponse struct {
	ID             json.RawMessage `json:"id"`
	ExitCode       int             `json:"exit_code"`
	Stdout         string          `json:"stdout"`
	Stderr         string          `json:"stderr"`
	StdoutEncoding string          `json:"stdout_encoding,omitempty"` // serveStreamBase64, or "" for UTF-8
	StderrEncoding string          `json:"stderr_encoding,omitempty"` // serveStreamBase64, or "" for UTF-8
	IndexSync      *serveIndexSync `json:"index_sync,omitempty"`      // nil when the sidecar was not refreshed
}

// requestLine is one line of the input of serve, as the goroutine that
// reads it hands it to the request loop: its bytes with the newline, or
// oversized for a line longer than the limit, whose bytes were dropped.
type requestLine struct {
	data      []byte
	oversized bool
}

// server is the state of one serve process.
//
// Invariants: cfg.RepoPath and indexDB are absolute (indexDB "" for no
// sidecar); cfg, args, deps, env and prepare are set once. behind.failures
// is zero exactly while the last write-through succeeded, or none ran; the
// rest of behind means something only while it is not.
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
	// clock is the clock of the backoff of the write-through: the one of
	// the due policy, which the composition root gave it.
	clock chain.Clock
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

	// indexedHead is the main commit the last successful write-through
	// reached. Any other head (written by a request or another process) makes
	// the next response refresh the sidecar.
	indexedHead string
	// behind is the write-through that last failed: the failures in a row,
	// the head of main it was tried for, its message, and the time before
	// which a request that changed nothing reports that message again
	// instead of running the same sync (see writeThrough).
	behind struct {
		failures int
		head     string
		message  string
		retryAt  time.Time
	}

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
		clock:   due.Clock,
		deps:    opts.deps,
		env:     opts.env,
		prepare: refuseUnsupported,
		due:     due,
	}, nil
}

// serveStdio runs the protocol on the streams of cmd. When its input is the
// standard input of the process, SIGINT and SIGTERM end the loop after the
// request in flight.
//
// Guarantees: nothing but protocol lines is written to the stdout of cmd:
// every request runs on streams of its own, and no command writes to the
// standard output of the process behind them
// (TestServeCommandsWriteOnlyToTheirStreams); the signal handling is
// restored when it returns.
// Errors: those of run.
// Concurrency: see newServeCmd.
// Why the process streams are left alone: every invocation carries its
// streams, so a request cannot reach the protocol stream, and swapping
// os.Stdout and os.Stdin for the time of the loop would change them for the
// whole process, whatever else runs in it.
//
// Time: see run.
func (s *server) serveStdio(cmd *cobra.Command) error {
	in := cmd.InOrStdin()
	var stop <-chan os.Signal
	if in == io.Reader(os.Stdin) {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(signals)
		stop = signals
	}
	return s.run(cmd.Context(), in, cmd.OutOrStdout(), stop)
}

// run answers the requests of in on out, one response line per request, in
// order, and runs idle maintenance whenever no request arrived for s.idle,
// until the end of in (nil), a stop signal or a cancelled ctx (nil), or an
// error.
//
// Errors: the failure of in or of out, wrapped; the error names the failed
// step.
// Concurrency: run owns the goroutine that reads in (readRequestLines). At
// the end of in it awaits its end; when it returns for another reason it
// ends it first where the read can be interrupted (stopReader).
//
// Time: O(r + i) | Space: O(l), plus the requests and the idle maintenance
// (maybeMaintain), where r is the number of requests, i the number of idle
// periods and l the size of the longest line.
func (s *server) run(ctx context.Context, in io.Reader, out io.Writer, stop <-chan os.Signal) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	lines := make(chan requestLine)
	readErr := make(chan error, 1)
	go readRequestLines(ctx, in, s.maxLine, lines, readErr)

	encoder := json.NewEncoder(out)
	encoder.SetEscapeHTML(false)
	idle := time.NewTimer(s.idle)
	defer idle.Stop()

	for {
		select {
		case line, ok := <-lines:
			if !ok {
				return <-readErr
			}
			if err := encoder.Encode(s.handleLine(ctx, line)); err != nil {
				stopReader(cancel, in, lines)
				return fmt.Errorf("write response: %w", err)
			}
			idle.Reset(s.idle)
		case <-idle.C:
			s.maybeMaintain(ctx)
			idle.Reset(s.idle)
		case <-stop:
			stopReader(cancel, in, lines)
			return nil
		case <-ctx.Done():
			stopReader(cancel, in, lines)
			return nil
		}
	}
}

// stopReader ends the goroutine that reads in for run (readRequestLines)
// and waits for it, when its read can be interrupted: cancel tells it to
// stop, and a read deadline in the past wakes the read it may be blocked in.
// The deadline is lifted again once the goroutine has ended.
//
// Requires: lines is the channel readRequestLines sends on, which it closes
// when it ends, and cancel ends the context it watches.
// Guarantees: when it returns after an interruption, nothing reads in any
// more, and what in still holds is unread.
// Why it does not always wait: only a stream the runtime polls takes a
// deadline (a pipe or socket opened by this process, never an inherited
// blocking descriptor, which the standard input of a process usually is). A
// blocking read cannot be interrupted, and serve must not wait for input to
// exit: the goroutine then ends at its next line, at the end of in, or with
// the process.
//
// Time: O(1) | Space: O(1), plus the wait for the goroutine to end.
func stopReader(cancel context.CancelFunc, in io.Reader, lines <-chan requestLine) {
	cancel()
	stream, ok := in.(interface{ SetReadDeadline(time.Time) error })
	if !ok || stream.SetReadDeadline(time.Now()) != nil {
		return
	}
	for range lines {
		// A line read before the deadline; the loop that would answer it
		// has stopped.
	}
	_ = stream.SetReadDeadline(time.Time{})
}

// readRequestLines sends every line of in that is not blank on lines, with
// its newline, and a line longer than limit as oversized, without its
// bytes; then it sends on done how the input ended: nil at its end or when
// ctx was cancelled, else the read error. It closes lines when it returns.
//
// Requires: done has room for one value, so the final send never blocks.
// Concurrency: the goroutine of run; it ends at the end of in, at a read
// error (the deadline of stopReader among them), or at the first line after
// ctx was cancelled.
//
// Time: O(n) | Space: O(l), where n is the size of in and l that of its
// longest line, at most limit.
func readRequestLines(ctx context.Context, in io.Reader, limit int, lines chan<- requestLine, done chan<- error) {
	defer close(lines)
	reader := bufio.NewReaderSize(in, 64<<10)
	for {
		line, err := readRequestLine(reader, limit)
		if line.oversized || len(bytes.TrimSpace(line.data)) > 0 {
			select {
			case lines <- line:
			case <-ctx.Done():
				done <- nil
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				err = nil
			} else {
				err = fmt.Errorf("read request: %w", err)
			}
			done <- err
			return
		}
	}
}

// readRequestLine reads the next line of r, up to and with its newline. A
// line longer than limit bytes is read to its end and dropped: it comes
// back as oversized, without data.
//
// Guarantees: a line that fits the buffer of r costs one allocation of its
// size, as bufio.Reader.ReadBytes does, and a longer one those of append as
// it grows; the bytes are the caller's.
// Errors: those of r, with what was read before them: io.EOF with the last
// line when it has no newline.
//
// Time: O(l) | Space: O(min(l, limit)), where l is the length of the line.
func readRequestLine(r *bufio.Reader, limit int) (requestLine, error) {
	var line requestLine
	for {
		chunk, err := r.ReadSlice('\n')
		switch {
		case line.oversized:
		case len(chunk) > limit-len(line.data):
			line = requestLine{oversized: true}
		default:
			line.data = append(line.data, chunk...)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

// handleLine answers one request line: it parses and checks the request,
// then runs it (execute).
//
// Guarantees: a line longer than the limit, a line that is not a request, a
// request without "args", and a request that would read the process stdin
// get a validation error (exit 2) with the id the line carried, if any
// (null for a line that was dropped or does not parse), and run nothing.
//
// Time: O(l) | Space: O(l), plus the request, where l is the size of line.
func (s *server) handleLine(ctx context.Context, line requestLine) serveResponse {
	if line.oversized {
		return rejectRequest(nil, fmt.Errorf("invalid request: line longer than %d bytes", s.maxLine))
	}
	var req serveRequest
	if err := json.Unmarshal(line.data, &req); err != nil {
		return rejectRequest(req.ID, fmt.Errorf("invalid request: %w", err))
	}
	if req.Args == nil {
		return rejectRequest(req.ID, errors.New(`invalid request: "args" must be an array of strings`))
	}
	if arg, ok := readsProcessStdin(req.Args); ok {
		return rejectRequest(req.ID, fmt.Errorf("invalid request: %s would read the serve protocol stream; send the content in \"stdin\" or a file", arg))
	}
	return s.execute(ctx, req)
}

// rejectRequest returns the response to a request that cannot run: exit 2
// and err on stderr as a JSON validation error, whatever the request asked.
//
// Time: O(m) | Space: O(m), where m is the length of err's text.
func rejectRequest(id json.RawMessage, err error) serveResponse {
	var stderr bytes.Buffer
	_ = writeCLIError(&stderr, validationError(err), true, nil)
	return serveResponse{ID: id, ExitCode: ExitInvalid, Stderr: stderr.String()}
}

// readsProcessStdin returns the first argument of args that names the
// process stdin (processStdinPaths), as it is or as the value of a flag
// ("--file=/dev/stdin"), and whether there is one.
//
// Time: O(n) | Space: O(1), where n is the total length of args.
func readsProcessStdin(args []string) (string, bool) {
	for _, arg := range args {
		value := arg
		if strings.HasPrefix(arg, "-") {
			if _, after, ok := strings.Cut(arg, "="); ok {
				value = after
			}
		}
		if slices.Contains(processStdinPaths, value) {
			return value, true
		}
	}
	return "", false
}

// execute runs req as a CLI invocation in-process and returns its response:
// the exit code and the two streams of the command, and, when serve keeps a
// sidecar and it may be behind main, the outcome of the write-through.
//
// Guarantees: the arguments of serve (server.args) go before those of the
// request, so a flag the request sets wins (the last occurrence of a flag
// counts); the "stdin" of the request is the standard input of its command,
// and a request without one reads an empty input.
//
// Time: O(a + o) | Space: O(a + o), plus the command and the write-through
// (writeThrough), where a is the size of the arguments and o that of the
// output.
func (s *server) execute(ctx context.Context, req serveRequest) serveResponse {
	stdin := ""
	if req.Stdin != nil {
		stdin = *req.Stdin
	}
	var stdout, stderr bytes.Buffer
	result := s.invoke(ctx, slices.Concat(s.args, req.Args), strings.NewReader(stdin), &stdout, &stderr)

	response := serveResponse{ID: req.ID, ExitCode: result.Code}
	response.Stdout, response.StdoutEncoding = encodeStream(stdout.Bytes())
	response.Stderr, response.StderrEncoding = encodeStream(stderr.Bytes())
	if s.indexDB != "" {
		response.IndexSync = s.writeThrough(ctx, result)
	}
	return response
}

// invoke runs one CLI invocation with args on the streams given, on the
// dependencies of serve, and survives a panic: one bad request must not take
// down the process every later request depends on.
//
// Guarantees: a panic is logged with its stack and answered as an internal
// error (exit 1) on stderr, as JSON when args ask for it (argsRequestJSON).
// The logger of the process stays serve's: the tree of a request builds a
// logger of its own and hands it to nobody (RootOptions.logging). The
// request reads the environment serve was started in.
//
// Time: see runInvocation.
func (s *server) invoke(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (result invocationResult) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.log.Error("serve: request panicked", "panic", recovered, "stack", string(debug.Stack()))
			exitErr := ExitError{Code: ExitInternal, Kind: KindInternal, Err: fmt.Errorf("internal error: %v", recovered)}
			_ = writeCLIError(stderr, exitErr, argsRequestJSON(args), s.env)
			result = invocationResult{Code: ExitInternal}
		}
	}()
	return runInvocation(ctx, invocation{
		Args:    args,
		Stdin:   stdin,
		Stdout:  stdout,
		Stderr:  stderr,
		Env:     s.env,
		Prepare: s.prepare,
		Deps:    s.deps,
	})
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

// encodeStream returns data, the output of a command on one stream, as the
// string of a response and its encoding: as it is with no encoding when it
// is valid UTF-8, else base64 with serveStreamBase64, so that the bytes
// reach the client unchanged (encoding/json would replace invalid UTF-8 with
// U+FFFD).
//
// Time: O(n) | Space: O(n), where n is len(data).
func encodeStream(data []byte) (string, string) {
	if utf8.Valid(data) {
		return string(data), ""
	}
	return base64.StdEncoding.EncodeToString(data), serveStreamBase64
}

// writeThrough brings --index-db to main when the request that ended with
// result may have left it behind, and returns the outcome for the response:
// nil when there was nothing to do. The sidecar may be behind when main is
// not the commit last indexed (moved by this request, missed by an earlier
// failed sync, or moved by another process), or when a command that changes
// what the index reads succeeded on the serve repository (wrote).
//
// Guarantees: a failure never fails the request: it is reported in the
// response. After one, a request that changed nothing (it did not write,
// and main is where the failed sync found it) does not run the same sync
// again before the backoff is over: its response repeats the failure. The
// backoff starts at writeThroughBackoff, doubles with every failure in a
// row and is capped at indexapp.DefaultWatchMaxBackoff; a write, a main
// that moved, or a success ends it.
// Why a backoff: a sidecar that cannot be opened would otherwise cost every
// request, reads included, a sync that fails the same way.
//
// Time: O(p) | Space: O(p), plus a read of the main ref and the sync, where
// p is the length of the repository paths.
func (s *server) writeThrough(ctx context.Context, result invocationResult) *serveIndexSync {
	// An unreadable main counts as no commit: nothing to bring the sidecar to.
	head, err := s.deps.Resident.MainHead(ctx, s.cfg)
	moved := err == nil && head != "" && head != s.indexedHead
	if !moved && !s.wrote(result) {
		return nil
	}
	if s.behind.failures > 0 && head == s.behind.head && s.clock.Now().Before(s.behind.retryAt) && !s.wrote(result) {
		return &serveIndexSync{Error: s.behind.message}
	}
	out := s.syncIndex(ctx)
	if out.OK {
		s.indexedHead = out.LastCommit
		s.behind.failures, s.behind.retryAt = 0, time.Time{}
		return out
	}
	s.behind.failures++
	s.behind.head, s.behind.message = head, out.Error
	// Six doublings pass the cap, so no number of failures overflows the wait.
	wait := min(writeThroughBackoff<<min(s.behind.failures-1, 6), indexapp.DefaultWatchMaxBackoff)
	s.behind.retryAt = s.clock.Now().Add(wait)
	return out
}

// wrote reports whether the request that ended with result ran, with
// success and on the serve repository, a command that changes what the
// index reads (roleMutating).
//
// Requires: a result with the exit code 0 names its command (runInvocation
// always does; the result of a request that panicked has neither).
//
// Time: O(p) | Space: O(p), where p is the length of the repository paths.
func (s *server) wrote(result invocationResult) bool {
	return result.Code == 0 && serveRoleOf(result.Cmd) == roleMutating && sameDir(result.RepoFlag, s.cfg.RepoPath)
}

// sameDir reports whether the paths a and b, trimmed and made absolute, name
// the same directory; a path that cannot be made absolute names none.
//
// Time: O(p) | Space: O(p), where p is the length of the paths.
func sameDir(a, b string) bool {
	absA, errA := filepath.Abs(strings.TrimSpace(a))
	absB, errB := filepath.Abs(strings.TrimSpace(b))
	return errA == nil && errB == nil && absA == absB
}

// syncIndex brings --index-db to main with the index sync use case, as
// `index sync --mode state --fetch=false --fast --batch-commits 200` runs
// it, and returns the outcome for the response.
//
// Guarantees: a failure is logged as a warning and reported with the text
// of its error; a panic of the sync is logged with its stack, under a
// message of its own ("serve: index write-through panicked": the request
// it follows did not panic, and may have succeeded), and reported as
// "internal error: <value>", like the panic of a request.
//
// Time: O(1) | Space: O(1), plus the index sync.
func (s *server) syncIndex(ctx context.Context) (out *serveIndexSync) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.log.Error("serve: index write-through panicked", "panic", recovered, "stack", string(debug.Stack()))
			out = &serveIndexSync{Error: fmt.Sprintf("internal error: %v", recovered)}
		}
		if !out.OK {
			s.log.Warn("serve: index write-through failed", "db", s.indexDB, "error", out.Error)
		}
	}()
	result, err := s.runIndexSync(ctx)
	if err != nil {
		return &serveIndexSync{Error: err.Error()}
	}
	return &serveIndexSync{OK: true, LastCommit: result.LastCommit}
}

// runIndexSync is one state sync of --index-db from the serve repository,
// without a fetch and with relaxed SQLite durability: it loads the manifest
// of the repository, whose history mode says whether a sidecar whose commit
// vanished is rebuilt, opens the sidecar, syncs it and closes it.
//
// Errors: those of loading the manifest, of opening the sidecar and of the
// sync, as they are.
// Why the manifest is loaded for every sync: a request may have written it
// (init, repair manifest) since the last one.
//
// Time: O(1) | Space: O(1), plus the load of the manifest
// (Repository.LoadManifest), the opening of the sidecar and the sync.
func (s *server) runIndexSync(ctx context.Context) (indexapp.SyncResult, error) {
	cfg := s.cfg
	manifest, err := s.deps.Repo.LoadManifest(ctx, cfg, cfg.RepoPath)
	if err != nil {
		return indexapp.SyncResult{}, err
	}
	cfg.StreamLayout, cfg.HistoryMode = manifest.StreamLayout, manifest.HistoryMode
	sidecar, err := s.deps.Index.IndexSync(ctx, cfg, s.indexDB, true)
	if err != nil {
		return indexapp.SyncResult{}, err
	}
	defer func() {
		_ = sidecar.Close()
	}()
	return sidecar.New(nil).Sync(ctx, indexapp.SyncOptions{
		Mode:           indexapp.ModeState,
		AllowReset:     indexapp.ResetAllowed(cfg.HistoryMode),
		BatchCommits:   writeThroughBatch,
		StateBatchSize: indexapp.DefaultStateBatchSize,
	})
}

// maybeMaintain runs maintenance between requests when the due policy of the
// maintenance use case says so (maintenanceapp.DuePolicy): enabled, outside
// the backoff of earlier failures, and with enough objects written since the
// last run. It counts the objects of the serve repository through
// Resident.ObjectStats and runs `maintenance run` on it, with the sidecar of
// --index-db, through the use case of Maintenance.RunService, which gives
// up on the repository lock after autoMaintenanceLockTimeout.
//
// Guarantees: a count that cannot be read skips the period, without telling
// the policy. A skipped check is logged at debug level, a failure as a
// warning with the wait before the next attempt, a success as info.
//
// Time: O(1) | Space: O(1), plus the count and the maintenance run.
func (s *server) maybeMaintain(ctx context.Context) {
	if !s.due.Ready() {
		return
	}
	stats, err := s.deps.Resident.ObjectStats(ctx, s.cfg)
	if err != nil {
		s.log.Debug("serve: auto-maintenance check skipped", "repo", s.cfg.RepoPath, "error", err)
		return
	}
	if !s.due.Due(stats) {
		return
	}
	result, err := s.deps.Maintenance.RunService(s.cfg).Run(ctx, maintenanceapp.RunOptions{
		DBPath:      s.indexDB,
		LockTimeout: autoMaintenanceLockTimeout,
	})
	if wait := s.due.Ran(result, err); err != nil {
		s.log.Warn("serve: auto-maintenance failed", "repo", s.cfg.RepoPath, "error", err, "retry_in", wait)
		return
	}
	s.log.Info("serve: auto-maintenance complete", "repo", s.cfg.RepoPath, "strategy", result.Strategy,
		"pending_before", result.Before.PendingObjects, "pending_after", result.After.PendingObjects,
		"duration", result.Duration())
}
