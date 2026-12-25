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
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/spf13/cobra"
)

const (
	defaultMaintenanceLooseThreshold = 5000
	defaultMaintenanceIdle           = 30 * time.Second
	// autoMaintenanceLockTimeout keeps idle maintenance from stalling the
	// request loop while another process writes: it retries next idle period.
	autoMaintenanceLockTimeout = 2 * time.Second
	autoMaintenanceMinBackoff  = time.Minute
	autoMaintenanceMaxBackoff  = time.Hour
	serveStreamBase64          = "base64"
)

// serveMutatingCommands change refs/heads/main or the index specs. After one
// of them succeeds against the serve repository, --index-db is refreshed.
// Any request that moves main (also from another process) triggers it too.
// It is never written.
var serveMutatingCommands = map[string]bool{
	"doc put":              true,
	"doc patch":            true,
	"doc delete":           true,
	"doc revert":           true,
	"maintenance snapshot": true,
	"sync":                 true,
	"collection apply":     true,
	"migrate apply":        true,
	"restore":              true,
}

// serveUnsupportedCommands cannot run inside the resident process: they
// never return (blocking every later request) or read the process stdin,
// which carries the requests. It is never written.
var serveUnsupportedCommands = [][]string{{"serve"}, {"repl"}, {"index", "watch"}}

// processStdinPaths name the process stdin; reading them inside serve would
// consume the protocol stream. It is never written.
var processStdinPaths = map[string]bool{
	"/dev/stdin": true, "/dev/fd/0": true, "/proc/self/fd/0": true, "CONIN$": true,
}

type serveOptions struct {
	stdio           bool
	indexDB         string
	autoMaintenance bool
	looseThreshold  int
	idle            time.Duration
}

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
				return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
			}
			// The logger is the one the pre-run configured from the flags
			// of serve; every request reconfigures its own.
			srv, err := newServer(opts.RepoPath, so, opts.log, opts.deps)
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

func (so serveOptions) validate() error {
	if !so.stdio {
		return errors.New("serve requires --stdio (the only supported transport)")
	}
	if so.looseThreshold <= 0 {
		return errors.New("--maintenance-loose-threshold must be greater than zero")
	}
	if so.idle <= 0 {
		return errors.New("--maintenance-idle must be greater than zero")
	}
	return nil
}

type serveRequest struct {
	ID    json.RawMessage `json:"id"`
	Args  []string        `json:"args"`
	Stdin *string         `json:"stdin,omitempty"`
}

type serveIndexSync struct {
	OK         bool   `json:"ok"`
	LastCommit string `json:"last_commit,omitempty"`
	Error      string `json:"error,omitempty"`
}

type serveResponse struct {
	ID             json.RawMessage `json:"id"`
	ExitCode       int             `json:"exit_code"`
	Stdout         string          `json:"stdout"`
	Stderr         string          `json:"stderr"`
	StdoutEncoding string          `json:"stdout_encoding,omitempty"`
	StderrEncoding string          `json:"stderr_encoding,omitempty"`
	IndexSync      *serveIndexSync `json:"index_sync,omitempty"`
}

// server is the state of one serve process. It is only touched by the
// request loop goroutine.
type server struct {
	repoPath       string
	indexDB        string
	autoMaintain   bool
	looseThreshold int64
	idle           time.Duration
	log            *slog.Logger
	now            func() time.Time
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

	// Auto-maintenance state: maintenance runs again only after the pending
	// count (loose objects and objects outside the largest pack) grew by a
	// threshold since the last run (a geometric repack legitimately keeps
	// small packs, and unreachable objects younger than the prune grace
	// period stay loose).
	pendingAfterLastRun int64
	failures            int
	nextAttempt         time.Time

	pendingObjects func(ctx context.Context) (int64, error)
	maintain       func(ctx context.Context) (maintenanceapp.RunResult, error)
	onMaintenance  func(maintenanceapp.RunResult, error)
}

// newServer returns the state of a serve process on the repository at
// repoPath, which logs to logger and runs every request on deps.
//
// Errors: "resolve repository path: " and "resolve index path: " with the
// cause, when a path cannot be made absolute.
func newServer(repoPath string, so serveOptions, logger *slog.Logger, deps Deps) (*server, error) {
	absRepo, err := filepath.Abs(strings.TrimSpace(repoPath))
	if err != nil {
		return nil, fmt.Errorf("resolve repository path: %w", err)
	}
	indexDB := strings.TrimSpace(so.indexDB)
	if indexDB != "" {
		if indexDB, err = filepath.Abs(indexDB); err != nil {
			return nil, fmt.Errorf("resolve index path: %w", err)
		}
	}
	s := &server{
		repoPath:       absRepo,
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
		stats, err := s.deps.Resident.ObjectStats(ctx, s.repoPath)
		return stats.PendingObjects, err
	}
	s.maintain = func(ctx context.Context) (maintenanceapp.RunResult, error) {
		return s.deps.Maintenance.RunService().Run(ctx, s.repoPath, maintenanceapp.RunOptions{
			DBPath:      s.indexDB,
			LockTimeout: autoMaintenanceLockTimeout,
		})
	}
	return s, nil
}

// serveStdio runs the protocol on the command streams. When those are the
// process streams, stray writes to os.Stdout (a library, a child process that
// inherits it) are redirected to stderr and os.Stdin is replaced by an empty
// reader, so nothing but protocol lines reaches stdout and nothing but the
// server reads requests.
func (s *server) serveStdio(cmd *cobra.Command) error {
	in := cmd.InOrStdin()
	out := cmd.OutOrStdout()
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

// run reads requests until EOF (exit 0), a stop signal or a write failure.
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
			response := s.handleLine(ctx, line)
			if err := encoder.Encode(response); err != nil {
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

// readRequestLines splits the input on '\n' without a size limit (documents
// of several MiB arrive as one line). Blank lines are ignored.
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

func rejectRequest(id json.RawMessage, err error) serveResponse {
	var stderr bytes.Buffer
	_ = writeCLIError(&stderr, ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}, true)
	return serveResponse{ID: id, ExitCode: ExitInvalid, Stderr: stderr.String()}
}

func readsProcessStdin(args []string) (string, bool) {
	for _, arg := range args {
		value := arg
		if strings.HasPrefix(arg, "-") {
			if _, after, ok := strings.Cut(arg, "="); ok {
				value = after
			}
		}
		if processStdinPaths[value] {
			return value, true
		}
	}
	return "", false
}

func (s *server) execute(ctx context.Context, req serveRequest) serveResponse {
	stdin := ""
	if req.Stdin != nil {
		stdin = *req.Stdin
	}
	// The serve --repo goes first so an explicit --repo in the request wins
	// (the last occurrence of a flag is the one that counts).
	args := append([]string{"--repo", s.repoPath}, req.Args...)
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

// invoke runs one CLI invocation and survives panics: one bad request must
// not take down the process every later request depends on.
func (s *server) invoke(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (result invocationResult) {
	defer func() {
		// The pre-run of every request installs a logger on its own stderr
		// buffer as the default logger of the process; serve puts its own
		// back, because the default is still read (see
		// platform.ConfigureLogger) and that buffer is gone.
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

func disableUnsupportedCommands(root *cobra.Command) {
	for _, path := range serveUnsupportedCommands {
		cmd, _, err := root.Find(path)
		if err != nil || cmd == nil || cmd == root {
			continue
		}
		name := strings.Join(path, " ")
		reject := func(*cobra.Command, []string) error {
			return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: fmt.Errorf("%q is not supported inside serve", name)}
		}
		// Reject before the root pre-run, which would load the manifest.
		cmd.PersistentPreRunE = reject
		cmd.RunE = reject
		cmd.Run = nil
	}
}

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

func encodeStream(data []byte) (string, string) {
	if utf8.Valid(data) {
		return string(data), ""
	}
	return base64.StdEncoding.EncodeToString(data), serveStreamBase64
}

// defaultHead returns the commit main of the serve repository points to, ""
// before the first commit or when the ref cannot be read.
func (s *server) defaultHead(ctx context.Context) string {
	head, err := s.deps.Resident.MainHead(ctx, s.repoPath)
	if err != nil {
		return ""
	}
	return head
}

// needsIndexSync reports whether the sidecar may be behind main: main is not
// the commit last indexed (moved by this request, an earlier failed sync or
// another process), or a command that changes index inputs succeeded.
func (s *server) needsIndexSync(ctx context.Context, result invocationResult) bool {
	if head := s.defaultHead(ctx); head != "" && head != s.indexedHead {
		return true
	}
	return result.Code == 0 && serveMutatingCommands[result.Command] && sameDir(result.RepoPath, s.repoPath)
}

func sameDir(a, b string) bool {
	absA, errA := filepath.Abs(strings.TrimSpace(a))
	absB, errB := filepath.Abs(strings.TrimSpace(b))
	return errA == nil && errB == nil && filepath.Clean(absA) == filepath.Clean(absB)
}

// syncIndex brings --index-db to main through the regular `index sync`
// command, so the sidecar is updated exactly like an explicit `index sync`.
func (s *server) syncIndex(ctx context.Context) *serveIndexSync {
	args := []string{
		"--repo", s.repoPath, "--json",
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

// maybeMaintain runs maintenance between requests when the repository has
// accumulated written objects (loose or in small packs). Failures back off exponentially so a missing
// git binary or a busy repository does not cost every idle period.
func (s *server) maybeMaintain(ctx context.Context) {
	if !s.autoMaintain || s.now().Before(s.nextAttempt) {
		return
	}
	pending, err := s.pendingObjects(ctx)
	if err != nil {
		s.log.Debug("serve: auto-maintenance check skipped", "repo", s.repoPath, "error", err)
		return
	}
	if pending < s.pendingAfterLastRun {
		// Someone else packed the repository.
		s.pendingAfterLastRun = pending
	}
	if pending < s.looseThreshold || pending-s.pendingAfterLastRun < s.looseThreshold {
		return
	}
	result, err := s.maintain(ctx)
	if s.onMaintenance != nil {
		s.onMaintenance(result, err)
	}
	if err != nil {
		s.failures++
		backoff := autoMaintenanceMinBackoff << min(s.failures-1, 6)
		if backoff > autoMaintenanceMaxBackoff {
			backoff = autoMaintenanceMaxBackoff
		}
		s.nextAttempt = s.now().Add(backoff)
		s.log.Warn("serve: auto-maintenance failed", "repo", s.repoPath, "error", err, "retry_in", backoff)
		return
	}
	s.failures = 0
	s.nextAttempt = time.Time{}
	s.pendingAfterLastRun = result.After.PendingObjects
	s.log.Info("serve: auto-maintenance complete", "repo", s.repoPath, "strategy", result.Strategy,
		"pending_before", result.Before.PendingObjects, "pending_after", result.After.PendingObjects,
		"duration", result.Duration())
}
