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
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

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
	// autoMaintenanceMinBackoff and autoMaintenanceMaxBackoff bound the wait
	// after a failed maintenance, which doubles with every failure in a row.
	autoMaintenanceMinBackoff = time.Minute
	autoMaintenanceMaxBackoff = time.Hour
	// serveStreamBase64 is the stdout_encoding or stderr_encoding of a
	// stream that is not valid UTF-8, and travels base64-encoded.
	serveStreamBase64 = "base64"
)

// The tables of serve. Each is never written and holds constants only, so
// the linker lays it out and nothing runs for it at start-up, in serve or in
// any other command; a map would be built by an init function on every run.
var (
	// serveMutatingCommands change refs/heads/main or the index specs. After
	// one of them succeeds against the serve repository, --index-db is
	// refreshed; any request that moves main (also from another process)
	// triggers it too.
	serveMutatingCommands = []string{
		"doc put", "doc patch", "doc delete", "doc revert", "maintenance snapshot",
		"sync", "collection apply", "migrate apply", "restore",
	}
	// serveUnsupportedCommands cannot run inside the resident process: they
	// never return, blocking every later request, or read the process stdin,
	// which carries the requests.
	serveUnsupportedCommands = [][]string{{"serve"}, {"repl"}, {"index", "watch"}}
	// processStdinPaths name the process stdin; a command that read one
	// inside serve would consume the protocol stream.
	processStdinPaths = []string{"/dev/stdin", "/dev/fd/0", "/proc/self/fd/0", "CONIN$"}
)

// serveOptions are the flags of serve.
type serveOptions struct {
	stdio           bool          // --stdio, the only transport, required
	indexDB         string        // --index-db: the sidecar kept at main, "" for none
	autoMaintenance bool          // --auto-maintenance
	looseThreshold  int           // --maintenance-loose-threshold
	idle            time.Duration // --maintenance-idle
}

// newServeCmd builds `ledgerdb serve`, the resident process: it runs CLI
// requests sent as JSON Lines on stdin, in-process, on the dependencies of
// its invocation, which every request shares (see its help).
//
// Errors: a validation error for flags serveOptions.validate rejects; those
// of newServer and of server.serveStdio.
// Concurrency: serve owns the process while it runs: its standard streams,
// its default logger and its background compaction.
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
			// The logger is the one the pre-run configured from the flags
			// of serve; every request reconfigures its own.
			srv, err := newServer(opts.RepoFlag, opts.Config, so, opts.log, opts.deps)
			if err != nil {
				return err
			}
			// Resident process: merge write packs in the background, and
			// finish any merge before exiting.
			opts.deps.Resident.CompactInBackground()
			defer opts.deps.Resident.WaitCompaction()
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
	ID    json.RawMessage `json:"id"`              // echoed as it is; null when missing
	Args  []string        `json:"args"`            // the arguments, without "ledgerdb"
	Stdin *string         `json:"stdin,omitempty"` // the input of the command, empty when nil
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

// server is the state of one serve process.
//
// Invariants: cfg.RepoPath and indexDB are absolute (indexDB "" for no
// sidecar); cfg, deps and prepare are set once.
// Concurrency: only the goroutine of the request loop (run) touches it.
type server struct {
	// cfg is the Config of the serve invocation bound to the serve
	// repository: cfg.RepoPath is the serve --repo, made absolute once, which
	// every request without a --repo of its own gets, and on which serve
	// reads main and runs maintenance itself.
	cfg            Config
	indexDB        string           // --index-db
	autoMaintain   bool             // --auto-maintenance
	looseThreshold int64            // --maintenance-loose-threshold
	idle           time.Duration    // --maintenance-idle
	log            *slog.Logger     // serve's logger, the default again after every request
	now            func() time.Time // the clock of the backoff; tests replace it
	// deps are the dependencies of the process serve runs in: every request
	// runs on them, so the requests share its repository handles,
	// compaction and schema cache.
	deps Deps
	// prepare adjusts the command tree of every request before it runs:
	// disableUnsupportedCommands, to which tests add commands of their own.
	prepare func(root *cobra.Command)

	// indexedHead is the main commit the last successful write-through
	// reached. Any other head (written by a request or another process) makes
	// the next response refresh the sidecar.
	indexedHead string

	// Auto-maintenance state (see maybeMaintain): pendingAfterLastRun is the
	// pending count (loose objects and objects outside the largest pack) the
	// last run left, which the next one waits to see grow by looseThreshold;
	// failures counts the failed runs in a row, and nextAttempt is the time
	// before which none is tried, zero for none.
	pendingAfterLastRun int64
	failures            int
	nextAttempt         time.Time

	// pendingObjects and maintain count the pending objects and run
	// maintenance on the serve repository; tests replace them.
	pendingObjects func(ctx context.Context) (int64, error)
	maintain       func(ctx context.Context) (maintenanceapp.RunResult, error)
}

// newServer returns the state of a serve process on the repository at
// repoFlag, the serve --repo as given, with the settings of cfg, which logs
// to logger and runs every request on deps.
//
// Guarantees: deps is not called here; the counts and runs of maintenance
// reach it only when idle maintenance is due.
// Errors: "resolve repository path: " and "resolve index path: " with the
// cause, when a path cannot be made absolute.
// Why serve resolves its --repo itself, and even a blank one (the working
// directory): its pre-run is configure, not bind, and the absolute path is
// what it passes to every request and compares with theirs.
//
// Time: O(n) | Space: O(n), where n is the length of the two paths, plus
// that of the working directory for a relative one.
func newServer(repoFlag string, cfg Config, so serveOptions, logger *slog.Logger, deps Deps) (*server, error) {
	repoPath, err := filepath.Abs(strings.TrimSpace(repoFlag))
	if err != nil {
		return nil, fmt.Errorf("resolve repository path: %w", err)
	}
	cfg.RepoPath = repoPath
	indexDB := strings.TrimSpace(so.indexDB)
	if indexDB != "" {
		if indexDB, err = filepath.Abs(indexDB); err != nil {
			return nil, fmt.Errorf("resolve index path: %w", err)
		}
	}
	s := &server{
		cfg:            cfg,
		indexDB:        indexDB,
		autoMaintain:   so.autoMaintenance,
		looseThreshold: int64(so.looseThreshold),
		idle:           so.idle,
		log:            logger,
		now:            time.Now,
		deps:           deps,
		prepare:        disableUnsupportedCommands,
	}
	s.pendingObjects = func(ctx context.Context) (int64, error) {
		stats, err := s.deps.Resident.ObjectStats(ctx, s.cfg)
		return stats.PendingObjects, err
	}
	s.maintain = func(ctx context.Context) (maintenanceapp.RunResult, error) {
		return s.deps.Maintenance.RunService(s.cfg).Run(ctx, maintenanceapp.RunOptions{
			DBPath:      s.indexDB,
			LockTimeout: autoMaintenanceLockTimeout,
		})
	}
	return s, nil
}

// serveStdio runs the protocol on the streams of cmd. When those are the
// process streams, it takes them over until it returns: stray writes to
// os.Stdout (a library, a child process that inherits it) go to stderr,
// os.Stdin becomes an empty reader, and SIGINT and SIGTERM end the loop
// after the request in flight.
//
// Guarantees: nothing but protocol lines reaches the process stdout, and
// nothing but the server reads the requests; the process streams and the
// signal handling are restored when it returns.
// Errors: those of run.
// Concurrency: see newServeCmd.
// Why it swaps the process streams: the commands run in-process, and
// whatever they or their libraries write to os.Stdout would otherwise land
// between two response lines.
func (s *server) serveStdio(cmd *cobra.Command) error {
	in, out := cmd.InOrStdin(), cmd.OutOrStdout()
	var stop <-chan os.Signal
	if out == io.Writer(os.Stdout) {
		saved := os.Stdout
		os.Stdout = os.Stderr
		defer func() { os.Stdout = saved }()
	}
	if in == io.Reader(os.Stdin) {
		saved := os.Stdin
		if devNull, err := os.Open(os.DevNull); err == nil {
			os.Stdin = devNull
			defer func() {
				os.Stdin = saved
				_ = devNull.Close()
			}()
		}
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(signals)
		stop = signals
	}
	return s.run(cmd.Context(), in, out, stop)
}

// run answers the requests of in on out, one response line per request, in
// order, and runs idle maintenance whenever no request arrived for s.idle,
// until the end of in (nil), a stop signal or a cancelled ctx (nil), or an
// error.
//
// Errors: "read request: " with the cause when in fails; "write response: "
// with the cause when out does.
// Concurrency: run owns the goroutine that reads in (readRequestLines) and
// awaits its end at the end of in. On a stop signal or a cancelled ctx it
// returns without waiting: a blocking read of stdin cannot be interrupted,
// and serve must not wait for input to exit; the reader then ends at its
// next line or at the end of in.
//
// Time: O(r) | Space: O(l), plus the requests, where r is the number of
// requests and l the size of the longest line.
func (s *server) run(ctx context.Context, in io.Reader, out io.Writer, stop <-chan os.Signal) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	lines := make(chan []byte)
	readErr := make(chan error, 1)
	go readRequestLines(ctx, in, lines, readErr)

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
				return fmt.Errorf("write response: %w", err)
			}
			idle.Reset(s.idle)
		case <-idle.C:
			s.maybeMaintain(ctx)
			idle.Reset(s.idle)
		case <-stop:
			return nil
		case <-ctx.Done():
			return nil
		}
	}
}

// readRequestLines sends every line of in that is not blank on lines, with
// its newline, and then sends on done how the input ended: nil at its end or
// when ctx was cancelled, else the read error. It closes lines when it
// returns.
//
// Requires: done has room for one value, so the final send never blocks.
// Concurrency: the goroutine of run; it ends at the end of in, at a read
// error, or at the first line after ctx was cancelled.
// Why no size limit: documents of several MiB arrive as one line.
//
// Time: O(n) | Space: O(l), where n is the size of in and l that of its
// longest line.
func readRequestLines(ctx context.Context, in io.Reader, lines chan<- []byte, done chan<- error) {
	defer close(lines)
	reader := bufio.NewReaderSize(in, 64<<10)
	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			select {
			case lines <- line:
			case <-ctx.Done():
				done <- nil
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			} else {
				err = fmt.Errorf("read request: %w", err)
			}
			done <- err
			return
		}
	}
}

// handleLine answers one request line: it parses and checks the request,
// then runs it (execute).
//
// Guarantees: a line that is not a request, a request without "args", and a
// request that would read the process stdin get a validation error (exit 2)
// with the id the line carried, if any, and run nothing.
//
// Time: O(l) | Space: O(l), plus the request, where l is the size of line.
func (s *server) handleLine(ctx context.Context, line []byte) serveResponse {
	var req serveRequest
	if err := json.Unmarshal(line, &req); err != nil {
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
	_ = writeCLIError(&stderr, validationError(err), true)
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
// Guarantees: the serve --repo goes before the arguments of the request, so
// an explicit --repo in the request wins (the last occurrence of a flag
// counts); a request without "stdin" reads an empty input.
//
// Time: O(a + o) | Space: O(a + o), plus the command, where a is the size of
// the arguments and o that of the output.
func (s *server) execute(ctx context.Context, req serveRequest) serveResponse {
	stdin := ""
	if req.Stdin != nil {
		stdin = *req.Stdin
	}
	args := append([]string{"--repo", s.cfg.RepoPath}, req.Args...)
	var stdout, stderr bytes.Buffer
	result := s.invoke(ctx, args, strings.NewReader(stdin), &stdout, &stderr)

	response := serveResponse{ID: req.ID, ExitCode: result.Code}
	response.Stdout, response.StdoutEncoding = encodeStream(stdout.Bytes())
	response.Stderr, response.StderrEncoding = encodeStream(stderr.Bytes())
	if s.indexDB != "" && s.needsIndexSync(ctx, result) {
		response.IndexSync = s.syncIndex(ctx)
		if response.IndexSync.OK {
			s.indexedHead = response.IndexSync.LastCommit
		}
	}
	return response
}

// invoke runs one CLI invocation with args on the streams given, on the
// dependencies of serve, and survives a panic: one bad request must not take
// down the process every later request depends on.
//
// Guarantees: a panic is logged with its stack and answered as an internal
// error (exit 1) on stderr; the default logger of the process is serve's
// again when it returns.
// Why the logger is put back: the pre-run of every request installs a logger
// on the stderr buffer of that request as the default logger of the process;
// the default is still read (see platform.ConfigureLogger), and that buffer
// is gone once the request is answered.
//
// Time: see runInvocation.
func (s *server) invoke(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (result invocationResult) {
	defer func() {
		slog.SetDefault(s.log)
		if recovered := recover(); recovered != nil {
			s.log.Error("serve: request panicked", "panic", recovered, "stack", string(debug.Stack()))
			exitErr := ExitError{Code: ExitInternal, Kind: KindInternal, Err: fmt.Errorf("internal error: %v", recovered)}
			_ = writeCLIError(stderr, exitErr, argsWantJSON(args))
			result = invocationResult{Code: ExitInternal}
		}
	}()
	return runInvocation(ctx, invocation{
		Args:    args,
		Stdin:   stdin,
		Stdout:  stdout,
		Stderr:  stderr,
		Prepare: s.prepare,
		Deps:    s.deps,
	})
}

// disableUnsupportedCommands makes every command of serveUnsupportedCommands
// in root fail with a validation error ("<command> is not supported inside
// serve") instead of running; a path root lacks is skipped.
//
// Why the pre-run too: the rejection must come before the root's pre-run,
// which would resolve --repo and load its manifest first.
//
// Time: O(u·d) | Space: O(u), where u is the number of unsupported commands
// and d the depth of their paths.
func disableUnsupportedCommands(root *cobra.Command) {
	for _, path := range serveUnsupportedCommands {
		cmd, _, err := root.Find(path)
		if err != nil || cmd == root {
			continue
		}
		name := strings.Join(path, " ")
		reject := func(*cobra.Command, []string) error {
			return validationError(fmt.Errorf("%q is not supported inside serve", name))
		}
		cmd.PersistentPreRunE = reject
		cmd.RunE = reject
		cmd.Run = nil
	}
}

// argsWantJSON reports whether args ask for JSON, for the error of a request
// that panicked: "--json" or "--json=true" turn it on, "--json=false" off,
// the last one winning.
//
// Why not argsRequestJSON: that one reads the flag as cobra does (it stops at
// "--" and takes any value strconv.ParseBool knows); this one is older and
// answers panics the way serve always has, which only differs for those
// spellings.
//
// Time: O(n) | Space: O(1), where n is len(args).
func argsWantJSON(args []string) bool {
	want := false
	for _, arg := range args {
		switch arg {
		case "--json", "--json=true":
			want = true
		case "--json=false":
			want = false
		}
	}
	return want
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

// needsIndexSync reports whether the sidecar may be behind main after the
// request that ended with result: main is not the commit last indexed
// (moved by this request, missed by an earlier failed sync, or moved by
// another process), or a command that changes what the index reads
// succeeded on the serve repository.
//
// Time: O(p) | Space: O(p), plus a read of the main ref, where p is the
// length of the repository paths.
func (s *server) needsIndexSync(ctx context.Context, result invocationResult) bool {
	// An unreadable main counts as no commit: nothing to bring the sidecar to.
	if head, err := s.deps.Resident.MainHead(ctx, s.cfg); err == nil && head != "" && head != s.indexedHead {
		return true
	}
	return result.Code == 0 && slices.Contains(serveMutatingCommands, result.Command) && sameDir(result.RepoFlag, s.cfg.RepoPath)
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

// syncIndex brings --index-db to main through the regular `index sync`
// command, run in-process, so the sidecar is updated exactly like an
// explicit `index sync`, and returns the outcome for the response.
//
// Guarantees: a failure is logged as a warning and reported with the
// message of the error; it never fails the request.
//
// Time: O(o) | Space: O(o), plus the index sync, where o is the size of its
// output.
func (s *server) syncIndex(ctx context.Context) *serveIndexSync {
	args := []string{
		"--repo", s.cfg.RepoPath, "--json",
		"index", "sync", "--db", s.indexDB, "--mode", "state", "--fetch=false", "--fast", "--batch-commits", "200",
	}
	var stdout, stderr bytes.Buffer
	result := s.invoke(ctx, args, strings.NewReader(""), &stdout, &stderr)
	if result.Code != 0 {
		message := strings.TrimSpace(stderr.String())
		var cliErr struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(stderr.Bytes(), &cliErr) == nil && cliErr.Message != "" {
			message = cliErr.Message
		}
		s.log.Warn("serve: index write-through failed", "db", s.indexDB, "error", message)
		return &serveIndexSync{OK: false, Error: message}
	}
	var synced struct {
		LastCommit string `json:"last_commit"`
	}
	_ = json.Unmarshal(stdout.Bytes(), &synced)
	return &serveIndexSync{OK: true, LastCommit: synced.LastCommit}
}

// maybeMaintain runs maintenance between requests when it is due: enabled,
// outside the backoff of earlier failures, and with at least looseThreshold
// pending objects (loose, or outside the largest pack), grown by at least as
// many since the last run.
//
// Guarantees: a failure doubles the wait before the next attempt, from
// autoMaintenanceMinBackoff up to autoMaintenanceMaxBackoff, so a missing git
// binary or a busy repository does not cost every idle period; a success
// clears the backoff and records the pending count it left. A pending count
// below the recorded one, after another process packed the repository,
// lowers the record. A count that cannot be read skips the period. A skipped
// check is logged at debug level, a failure as a warning, a success as info.
// Why a growth threshold: a geometric repack legitimately keeps small packs,
// and unreachable objects younger than the prune grace period stay loose,
// so the count after a run is rarely zero.
//
// Time: O(1) | Space: O(1), plus the count and the maintenance run.
func (s *server) maybeMaintain(ctx context.Context) {
	if !s.autoMaintain || s.now().Before(s.nextAttempt) {
		return
	}
	pending, err := s.pendingObjects(ctx)
	if err != nil {
		s.log.Debug("serve: auto-maintenance check skipped", "repo", s.cfg.RepoPath, "error", err)
		return
	}
	s.pendingAfterLastRun = min(s.pendingAfterLastRun, pending) // lower once another process packed
	if pending < s.looseThreshold || pending-s.pendingAfterLastRun < s.looseThreshold {
		return
	}
	result, err := s.maintain(ctx)
	if err != nil {
		s.failures++
		backoff := min(autoMaintenanceMinBackoff<<min(s.failures-1, 6), autoMaintenanceMaxBackoff)
		s.nextAttempt = s.now().Add(backoff)
		s.log.Warn("serve: auto-maintenance failed", "repo", s.cfg.RepoPath, "error", err, "retry_in", backoff)
		return
	}
	s.failures = 0
	s.nextAttempt = time.Time{}
	s.pendingAfterLastRun = result.After.PendingObjects
	s.log.Info("serve: auto-maintenance complete", "repo", s.cfg.RepoPath, "strategy", result.Strategy,
		"pending_before", result.Before.PendingObjects, "pending_after", result.After.PendingObjects,
		"duration", result.Duration())
}
