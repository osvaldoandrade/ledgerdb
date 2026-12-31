package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/spf13/cobra"
)

// serveLogBuffer is a goroutine-safe buffer for the serve stderr (logs): the
// command writes to it from its goroutine while the test reads it from its
// own. The spinner and index watch tests use it for the same reason.
//
// Concurrency: mu guards buf; every method may be called from any goroutine.
type serveLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p under the lock.
//
// Time: O(n) | Space: O(n), where n is len(p).
func (b *serveLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns a copy of what was written so far, under the lock.
//
// Time: O(n) | Space: O(n), where n is the size of the buffer.
func (b *serveLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// serveHarness drives `ledgerdb serve --stdio` in-process over pipes: the
// test writes request lines to in and reads response lines from lines,
// while serve runs on a goroutine of the harness (start), which close
// awaits.
//
// Concurrency: send, read, readLine, call and close belong to the goroutine
// of the test; stderr may be read from any goroutine. The harness owns two
// goroutines besides serve's: the one that reads the stdout of serve into
// lines, which ends when serve closed its stdout and which close awaits,
// and the one of each send, which ends when serve took the line or its
// stdin was closed.
type serveHarness struct {
	t      *testing.T
	in     *io.PipeWriter
	lines  chan []byte // the response lines of serve, each with its newline; closed at the end of its stdout
	stderr *serveLogBuffer
	done   chan int
	closed bool
}

// serveAnswerLimit bounds the wait for serve to take a request and to
// answer it: far more than the slowest request of a test needs on a busy
// machine (a maintenance run, a document of 4 MiB), so that a server that
// hangs fails its test instead of the whole test binary.
const serveAnswerLimit = 2 * time.Minute

// startServe starts `ledgerdb serve --stdio` with args, on a process of its
// own, and returns its harness (see startServeOn).
//
// Time: O(1) | Space: O(1) to start; serve runs until its stdin is closed.
func startServe(t *testing.T, args ...string) *serveHarness {
	t.Helper()
	return startServeOn(t, func(deps Deps) Deps { return deps }, args...)
}

// startServeOn starts `ledgerdb serve --stdio` with args through invoke, as
// the one invocation of a process of its own (as Execute runs it, in the
// environment of the test process) that is closed when serve ends, on the
// Deps adjust makes of those of that process: a test wraps a family there
// to watch what serve asks of it. The server ends when the test closes the
// harness, or when the test ends.
//
// Time: O(1) | Space: O(1) to start; serve runs until its stdin is closed.
func startServeOn(t *testing.T, adjust func(Deps) Deps, args ...string) *serveHarness {
	t.Helper()
	h := newServeHarness(t)
	h.start(func(in io.Reader, out io.Writer) int {
		deps, closeProcess := newTestDeps(false)
		defer closeProcess()
		return invoke(context.Background(), invocation{
			Args: append([]string{"serve", "--stdio"}, args...), Stdin: in, Stdout: out, Stderr: h.stderr, Env: os.Getenv, Deps: adjust(deps), Process: true,
		}).Code
	})
	return h
}

// serveIdleChecks is the Resident of a process that also tells a test of
// every count of the objects serve asks it for. serve counts them once per
// idle period in which maintenance may run (server.maybeMaintain), and
// decides from the count whether to run it, so each value on checked is an
// idle period that came to its decision: the hook a test waits on instead
// of sleeping through idle periods.
//
// Concurrency: ObjectStats is called from the goroutine of serve; the send
// never blocks it (a value is dropped when checked is full).
type serveIdleChecks struct {
	Resident
	checked chan struct{}
}

// ObjectStats is the count of the process, reported to the test.
func (r serveIdleChecks) ObjectStats(ctx context.Context, cfg Config) (domain.ObjectStats, error) {
	stats, err := r.Resident.ObjectStats(ctx, cfg)
	select {
	case r.checked <- struct{}{}:
	default:
	}
	return stats, err
}

// newServeHarness returns a harness whose server is not running yet: start
// runs it.
func newServeHarness(t *testing.T) *serveHarness {
	return &serveHarness{t: t, stderr: &serveLogBuffer{}, done: make(chan int, 1), lines: make(chan []byte)}
}

// start runs serve, which reads requests from in and answers on out until in
// ends, and returns its exit code, on a goroutine that close awaits; the
// test's cleanup closes the harness if the test did not.
//
// Time: O(1) | Space: O(1) to start: two pipes and the two goroutines.
func (h *serveHarness) start(serve func(in io.Reader, out io.Writer) int) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	h.in = inW
	go func() {
		code := serve(inR, outW)
		_ = outW.Close()
		h.done <- code
	}()
	go func() {
		defer close(h.lines)
		for out := bufio.NewReader(outR); ; {
			line, err := out.ReadBytes('\n')
			if err != nil {
				return // the end of serve's stdout; it writes whole lines
			}
			h.lines <- line
		}
	}()
	h.t.Cleanup(func() {
		if !h.closed {
			_ = h.close()
		}
	})
}

// send writes line and a newline to the stdin of serve, and fails the test
// when the pipe is closed or serve has not taken the line within
// serveAnswerLimit. It returns once serve has read the line.
//
// Time: O(n) | Space: O(n), where n is len(line).
func (h *serveHarness) send(line []byte) {
	h.t.Helper()
	sent := make(chan error, 1)
	go func() {
		_, err := h.in.Write(append(line, '\n'))
		sent <- err
	}()
	select {
	case err := <-sent:
		if err != nil {
			h.t.Fatalf("write request: %v", err)
		}
	case <-time.After(serveAnswerLimit):
		h.t.Fatalf("serve did not read the request %s (stderr: %s)", line, h.stderr.String())
	}
}

// readLine returns the next response line of serve, with its newline, and
// fails the test (with what serve logged) when its stdout ended or no line
// came within serveAnswerLimit.
//
// Time: O(n) | Space: O(n), where n is the length of the line.
func (h *serveHarness) readLine() []byte {
	h.t.Helper()
	select {
	case line, ok := <-h.lines:
		if !ok {
			h.t.Fatalf("read response: %v (stderr: %s)", io.EOF, h.stderr.String())
		}
		return line
	case <-time.After(serveAnswerLimit):
		h.t.Fatalf("serve did not answer (stderr: %s)", h.stderr.String())
		return nil
	}
}

// read returns the next response line of serve, decoded, and fails the test
// when there is none (readLine) or the line is not one JSON response.
//
// Time: O(n) | Space: O(n), where n is the length of the line.
func (h *serveHarness) read() serveResponse {
	h.t.Helper()
	line := h.readLine()
	var response serveResponse
	if err := json.Unmarshal(line, &response); err != nil {
		h.t.Fatalf("response is not one JSON line: %v: %q", err, line)
	}
	return response
}

// call sends a request with id and args and returns its response.
//
// Time: O(c + n) | Space: O(n), where c is the cost of the command and n the
// length of the two lines.
func (h *serveHarness) call(id any, args ...string) serveResponse {
	h.t.Helper()
	request, err := json.Marshal(map[string]any{"id": id, "args": args})
	if err != nil {
		h.t.Fatal(err)
	}
	h.send(request)
	return h.read()
}

// close ends stdin and returns the serve exit code, once the reader of its
// stdout has ended too. It fails the test when serve has not exited 30
// seconds later.
//
// Time: O(1) | Space: O(1), plus the wait for serve to end.
func (h *serveHarness) close() int {
	h.closed = true
	_ = h.in.Close()
	select {
	case code := <-h.done:
		for range h.lines {
			// A response no test read; serve closed its stdout, so the
			// reader ends.
		}
		return code
	case <-time.After(30 * time.Second):
		h.t.Fatal("serve did not exit after EOF")
		return -1
	}
}

// sidecarHeadForTest returns the last commit the sidecar at dbPath indexed,
// read through the probe of the sidecar adapter (sqliteindex.Sidecar), and
// fails the test when it cannot be read.
//
// Time: O(1) | Space: O(1): one query of SQLite.
func sidecarHeadForTest(t *testing.T, dbPath string) string {
	t.Helper()
	head, err := sqliteindex.Sidecar{}.IndexHead(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("read sidecar head: %v", err)
	}
	return head.LastCommit
}

// mainRefForTest returns the commit refs/heads/main of repo points to, ""
// before the first commit, read from the ref file as serve reads it
// (gitrepo.ReadMainHead), and fails the test when it cannot be read.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
func mainRefForTest(t *testing.T, repo string) string {
	t.Helper()
	head, err := gitrepo.ReadMainHead(repo)
	if err != nil {
		t.Fatalf("read main: %v", err)
	}
	return head
}

// cliDecodeErrorForTest returns the kind and the message of the JSON error
// on stderr, and fails the test when stderr is not one.
//
// Time: O(n) | Space: O(n), where n is the length of stderr.
func cliDecodeErrorForTest(t *testing.T, stderr string) (string, string) {
	t.Helper()
	var payload struct {
		Kind    string `json:"kind"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal([]byte(stderr), &payload); err != nil {
		t.Fatalf("stderr is not a JSON error: %q", stderr)
	}
	return payload.Kind, payload.Message
}

// TestServeRoundTripsWithWriteThroughIndex checks serve with --index-db:
// every write is followed by an index sync that brings the sidecar to main
// and is reported in index_sync; a read answers exactly what the CLI prints
// and echoes its id whatever its JSON type; an error carries the exit code
// and the JSON error of the CLI; and a document of several MiB travels in
// one line each way. The SDKs rely on each of these.
func TestServeRoundTripsWithWriteThroughIndex(t *testing.T) {
	repo := cliInitRepoForTest(t)
	db := filepath.Join(t.TempDir(), "index.db")
	h := startServe(t, "--repo", repo, "--index-db", db, "--auto-maintenance=false")

	// put -> write-through keeps the sidecar at main.
	put := h.call(1, "--json", "--sync=false", "--durability", "relaxed", "doc", "put", "users", "u1", "--payload", `{"name":"ada"}`)
	if put.ExitCode != 0 || string(put.ID) != "1" {
		t.Fatalf("put failed: %+v", put)
	}
	var putOut struct {
		Commit string `json:"commit"`
	}
	if err := json.Unmarshal([]byte(put.Stdout), &putOut); err != nil || putOut.Commit == "" {
		t.Fatalf("unexpected put stdout %q", put.Stdout)
	}
	if put.IndexSync == nil || !put.IndexSync.OK || put.IndexSync.LastCommit != putOut.Commit {
		t.Fatalf("expected a write-through index sync at %s, got %+v", putOut.Commit, put.IndexSync)
	}
	if main := mainRefForTest(t, repo); main != putOut.Commit || sidecarHeadForTest(t, db) != main {
		t.Fatalf("sidecar must be at main %s, got %s", main, sidecarHeadForTest(t, db))
	}

	// get -> same JSON as the CLI, id echoed verbatim, no index sync.
	get := h.call("two", "--json", "doc", "get", "users", "u1")
	if get.ExitCode != 0 || string(get.ID) != `"two"` || get.IndexSync != nil {
		t.Fatalf("get failed: %+v", get)
	}
	var getOut struct {
		Doc    map[string]string `json:"doc"`
		TxHash string            `json:"tx_hash"`
		Op     string            `json:"op"`
	}
	if err := json.Unmarshal([]byte(get.Stdout), &getOut); err != nil || getOut.Doc["name"] != "ada" || getOut.Op != "put" || getOut.TxHash == "" {
		t.Fatalf("unexpected get stdout %q", get.Stdout)
	}
	_, cliStdout, _ := cliInvokeForTest(t, "--repo", repo, "--json", "doc", "get", "users", "u1")
	if cliStdout != get.Stdout {
		t.Fatalf("serve output must match the CLI:\nserve %q\ncli   %q", get.Stdout, cliStdout)
	}

	// error -> exit code and JSON error exactly like the CLI.
	missing := h.call(map[string]any{"k": []int{1}}, "--json", "doc", "get", "users", "nope")
	if missing.ExitCode != ExitNotFound || missing.Stdout != "" || string(missing.ID) != `{"k":[1]}` {
		t.Fatalf("unexpected not-found response %+v", missing)
	}
	if kind, _ := cliDecodeErrorForTest(t, missing.Stderr); kind != string(KindNotFound) {
		t.Fatalf("unexpected error kind %q", kind)
	}

	// large payload (several MiB in one line, both directions).
	big := `{"blob":"` + strings.Repeat("x", 4<<20) + `"}`
	bigPut := h.call(4, "--json", "--sync=false", "--durability", "relaxed", "doc", "put", "users", "big", "--payload", big)
	if bigPut.ExitCode != 0 || bigPut.IndexSync == nil || !bigPut.IndexSync.OK {
		t.Fatalf("large put failed: exit %d stderr %q index %+v", bigPut.ExitCode, bigPut.Stderr, bigPut.IndexSync)
	}
	bigGet := h.call(5, "--json", "doc", "get", "users", "big")
	var bigOut struct {
		Doc struct {
			Blob string `json:"blob"`
		} `json:"doc"`
	}
	if bigGet.ExitCode != 0 || json.Unmarshal([]byte(bigGet.Stdout), &bigOut) != nil || len(bigOut.Doc.Blob) != 4<<20 {
		t.Fatalf("large get failed: exit %d, %d bytes", bigGet.ExitCode, len(bigGet.Stdout))
	}

	// delete is a write too.
	del := h.call(6, "--json", "--sync=false", "--durability", "relaxed", "doc", "delete", "users", "u1")
	if del.ExitCode != 0 || del.IndexSync == nil || !del.IndexSync.OK {
		t.Fatalf("delete failed: %+v", del)
	}
	if main := mainRefForTest(t, repo); sidecarHeadForTest(t, db) != main || del.IndexSync.LastCommit != main {
		t.Fatalf("sidecar must follow main after delete")
	}

	if code := h.close(); code != 0 {
		t.Fatalf("serve must exit 0 on EOF, got %d (stderr %s)", code, h.stderr.String())
	}
}

// TestServeRejectsBadRequestsAndKeepsServing checks that a line that is not
// JSON, a request without args, a command serve cannot run in-process
// (repl, index watch, serve) and a request that would read the protocol
// stream as its input are each answered with a validation error (exit 2)
// and the id of the request (null for the line that does not parse), while
// blank lines are skipped and serve goes on answering.
func TestServeRejectsBadRequestsAndKeepsServing(t *testing.T) {
	repo := cliInitRepoForTest(t)
	h := startServe(t, "--repo", repo, "--auto-maintenance=false")

	h.send([]byte(`{"id": 1, "args": [`))
	malformed := h.read()
	if malformed.ExitCode != ExitInvalid || string(malformed.ID) != "null" {
		t.Fatalf("malformed JSON must be rejected with a null id, got %+v", malformed)
	}
	if kind, _ := cliDecodeErrorForTest(t, malformed.Stderr); kind != string(KindValidation) {
		t.Fatalf("unexpected kind %q", kind)
	}

	h.send([]byte(`{"id": 2}`))
	if noArgs := h.read(); noArgs.ExitCode != ExitInvalid || string(noArgs.ID) != "2" {
		t.Fatalf("a request without args must be rejected, got %+v", noArgs)
	}

	// Blank lines are ignored: the next response belongs to request 3.
	h.send([]byte("   "))
	for _, tc := range []struct {
		id   int
		args []string
		text string
	}{
		{3, []string{"repl"}, "not supported inside serve"},
		{4, []string{"--json", "index", "watch", "--db", filepath.Join(t.TempDir(), "x.db")}, "not supported inside serve"},
		{5, []string{"--json", "serve", "--stdio"}, "not supported inside serve"},
		{6, []string{"--json", "doc", "put", "c", "d", "--file", "/dev/stdin"}, "protocol stream"},
		{7, []string{"--json", "doc", "put", "c", "d", "--file=/dev/fd/0"}, "protocol stream"},
	} {
		response := h.call(tc.id, tc.args...)
		if response.ExitCode != ExitInvalid || string(response.ID) != strings.TrimSpace(string(serveTestJSON(t, tc.id))) {
			t.Fatalf("request %d: unexpected response %+v", tc.id, response)
		}
		if !strings.Contains(response.Stderr, tc.text) {
			t.Fatalf("request %d: stderr %q does not mention %q", tc.id, response.Stderr, tc.text)
		}
	}

	// Still alive: a normal request works after the rejections.
	if status := h.call(8, "--json", "status"); status.ExitCode != 0 {
		t.Fatalf("serve must keep serving, got %+v", status)
	}
	if code := h.close(); code != 0 {
		t.Fatalf("exit code %d", code)
	}
}

// serveTestJSON returns the JSON encoding of v, and fails the test when v
// has none.
//
// Time: O(n) | Space: O(n), where n is the size of the encoding.
func serveTestJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestServePassesStdinAndEncodesBinaryOutput checks, with commands of its
// own added to the tree of every request (server.prepare), that the stdin
// of a request reaches the command, that a request without one reads
// nothing, that output that is not UTF-8 travels base64-encoded and says
// so, and that a command that panics becomes an internal error while serve
// survives.
func TestServePassesStdinAndEncodesBinaryOutput(t *testing.T) {
	echo := func() *cobra.Command {
		return &cobra.Command{Use: "echo-stdin", RunE: func(cmd *cobra.Command, _ []string) error {
			data, err := io.ReadAll(cmd.InOrStdin())
			if err != nil {
				return err
			}
			if string(data) == "binary" {
				_, err = cmd.OutOrStdout().Write([]byte{0xff, 0xfe, 0x00})
				return err
			}
			_, err = cmd.OutOrStdout().Write(data)
			return err
		}}
	}
	explode := func() *cobra.Command {
		return &cobra.Command{Use: "explode", RunE: func(*cobra.Command, []string) error {
			panic("boom")
		}}
	}
	repo := cliInitRepoForTest(t)
	// The server runs as `serve --stdio --repo <repo> --auto-maintenance=false`
	// builds it, and every request tree gets the two commands above.
	h := newServeHarness(t)
	srv, err := newServer(&RootOptions{RepoFlag: repo, log: slog.New(slog.NewTextHandler(h.stderr, nil)), deps: testDeps(), env: noEnv},
		serveOptions{stdio: true, looseThreshold: defaultMaintenanceLooseThreshold, idle: defaultMaintenanceIdle})
	if err != nil {
		t.Fatal(err)
	}
	srv.prepare = func(root *cobra.Command, args []string) {
		refuseUnsupported(root, args)
		root.AddCommand(echo(), explode())
	}
	h.start(func(in io.Reader, out io.Writer) int {
		return ExitCode(srv.run(context.Background(), in, out, nil))
	})

	h.send([]byte(`{"id":1,"args":["echo-stdin"],"stdin":"héllo\nworld"}`))
	if echo := h.read(); echo.ExitCode != 0 || echo.Stdout != "héllo\nworld" || echo.StdoutEncoding != "" {
		t.Fatalf("stdin must reach the command, got %+v", echo)
	}
	h.send([]byte(`{"id":2,"args":["echo-stdin"]}`))
	if empty := h.read(); empty.ExitCode != 0 || empty.Stdout != "" {
		t.Fatalf("without stdin the command must read nothing, got %+v", empty)
	}
	h.send([]byte(`{"id":3,"args":["echo-stdin"],"stdin":"binary"}`))
	binary := h.read()
	decoded, err := base64.StdEncoding.DecodeString(binary.Stdout)
	if binary.StdoutEncoding != serveStreamBase64 || err != nil || !bytes.Equal(decoded, []byte{0xff, 0xfe, 0x00}) {
		t.Fatalf("non UTF-8 output must be base64 encoded, got %+v", binary)
	}

	panicked := h.call(4, "--json", "explode")
	if panicked.ExitCode != ExitInternal || !strings.Contains(panicked.Stderr, "boom") {
		t.Fatalf("a panicking command must become an internal error, got %+v", panicked)
	}
	if kind, _ := cliDecodeErrorForTest(t, panicked.Stderr); kind != string(KindInternal) {
		t.Fatalf("unexpected kind %q", kind)
	}
	if status := h.call(5, "--json", "status"); status.ExitCode != 0 {
		t.Fatalf("serve must survive a panic, got %+v", status)
	}
	if code := h.close(); code != 0 {
		t.Fatalf("exit code %d", code)
	}
}

// TestServeWriteThroughOnlyForServeRepository checks that a write to another
// repository than serve's (--repo in the request) neither creates nor
// refreshes --index-db, and that a write another process makes to serve's
// repository is indexed by the next request, even a read.
func TestServeWriteThroughOnlyForServeRepository(t *testing.T) {
	repo := cliInitRepoForTest(t)
	other := cliInitRepoForTest(t)
	db := filepath.Join(t.TempDir(), "index.db")
	h := startServe(t, "--repo", repo, "--index-db", db, "--auto-maintenance=false")

	elsewhere := h.call(1, "--json", "--sync=false", "--durability", "relaxed", "--repo", other, "doc", "put", "c", "d", "--payload", `{"x":1}`)
	if elsewhere.ExitCode != 0 || elsewhere.IndexSync != nil {
		t.Fatalf("writes to another repository must not touch --index-db: %+v", elsewhere)
	}
	if _, err := os.Stat(db); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the sidecar must not be created by a foreign write, stat err=%v", err)
	}
	if mainRefForTest(t, other) == "" || mainRefForTest(t, repo) != "" {
		t.Fatal("the write must land in the requested repository only")
	}

	// A write made by another process is picked up by the next request.
	commit := cliPutDocForTest(t, repo, "c", "outside", `{"y":2}`)
	read := h.call(2, "--json", "doc", "get", "c", "outside")
	if read.ExitCode != 0 || read.IndexSync == nil || read.IndexSync.LastCommit != commit {
		t.Fatalf("main moved by another process must trigger the write-through: %+v", read)
	}
	if sidecarHeadForTest(t, db) != commit {
		t.Fatal("sidecar must be at the externally written commit")
	}
	if code := h.close(); code != 0 {
		t.Fatalf("exit code %d", code)
	}
}

// TestServeAutoMaintenanceRunsWhenIdle checks idle maintenance: once more
// objects than the threshold were written and serve stayed idle, it runs
// maintenance between requests, logs it, and leaves packs that reads
// through the warm handle see; with nothing new written, later idle periods
// do not run it again.
func TestServeAutoMaintenanceRunsWhenIdle(t *testing.T) {
	testutil.RequireGitOnPath(t)
	repo := cliInitRepoForTest(t)
	db := filepath.Join(t.TempDir(), "index.db")
	idleChecks := make(chan struct{}, 8)
	h := startServeOn(t, func(deps Deps) Deps {
		deps.Resident = serveIdleChecks{Resident: deps.Resident, checked: idleChecks}
		return deps
	}, "--repo", repo, "--index-db", db,
		"--maintenance-loose-threshold", "20", "--maintenance-idle", "100ms")

	for i, id := range []string{"a", "b", "c"} {
		if put := h.call(i, "--json", "--sync=false", "--durability", "relaxed", "doc", "put", "docs", id, "--payload", `{"v":"`+id+`"}`); put.ExitCode != 0 {
			t.Fatalf("put failed: %+v", put)
		}
	}
	record := filepath.Join(repo, domain.MaintenanceRecordFile)
	deadline := time.Now().Add(20 * time.Second)
	for {
		if _, err := os.Stat(record); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("auto-maintenance did not run (stderr: %s)", h.stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Reads go through the warm handle whose loose objects were just packed.
	for _, id := range []string{"a", "b", "c"} {
		get := h.call("get-"+id, "--json", "doc", "get", "docs", id)
		if get.ExitCode != 0 || !strings.Contains(get.Stdout, `"v": "`+id+`"`) {
			t.Fatalf("get after maintenance failed: %+v", get)
		}
	}
	stats, err := gitrepo.NewRuntime().NewMaintainer(repo).ObjectStats(context.Background())
	if err != nil || stats.Packs == 0 {
		t.Fatalf("expected packed objects, got %+v err=%v", stats, err)
	}
	info, err := os.Stat(record)
	if err != nil {
		t.Fatal(err)
	}
	// Nothing new to pack: idle periods must not rerun maintenance. Each
	// count of the objects is an idle period that came to its decision; the
	// second one read here began after the first one ended, so one whole
	// idle period, and the maintenance it would have run, lies between the
	// two readings of the record.
	for len(idleChecks) > 0 {
		<-idleChecks
	}
	for i := 0; i < 2; i++ {
		testutil.Receive(t, "an idle period of serve", idleChecks)
	}
	if again, err := os.Stat(record); err != nil || !again.ModTime().Equal(info.ModTime()) {
		t.Fatalf("maintenance must not rerun without new loose objects")
	}
	if !strings.Contains(h.stderr.String(), "auto-maintenance complete") {
		t.Fatalf("auto-maintenance must be logged on stderr, got %s", h.stderr.String())
	}
	if code := h.close(); code != 0 {
		t.Fatalf("exit code %d", code)
	}
}

// TestServeRequiresStdio checks that serve without --stdio, its only
// transport, is a validation error (exit 2) that names the flag.
func TestServeRequiresStdio(t *testing.T) {
	code, stdout, stderr := cliInvokeForTest(t, "--json", "serve")
	if code != ExitInvalid || stdout != "" || !strings.Contains(stderr, "--stdio") {
		t.Fatalf("serve without --stdio must be rejected, got %d %q %q", code, stdout, stderr)
	}
}

// serveIdleFakes is the Resident and the Maintenance of a server whose idle
// maintenance a test steers: the count of pending objects is loose, and
// every maintenance run counts in runs and fails with err, or leaves 60
// objects pending.
//
// Invariants: the embedded families are nil, so anything but the count and
// the run panics.
// Concurrency: the goroutine of the test.
type serveIdleFakes struct {
	Resident    // nil: only ObjectStats is called
	Maintenance // nil: only RunService is called

	loose int64
	runs  int
	err   error
}

// ObjectStats reports loose pending objects.
func (f *serveIdleFakes) ObjectStats(context.Context, Config) (domain.ObjectStats, error) {
	return domain.ObjectStats{PendingObjects: f.loose}, nil
}

// RunService returns f as the maintenance run.
func (f *serveIdleFakes) RunService(Config) MaintenanceRunner { return f }

// Run counts the run and fails with err, or reports what a run leaves.
func (f *serveIdleFakes) Run(context.Context, maintenanceapp.RunOptions) (maintenanceapp.RunResult, error) {
	f.runs++
	if f.err != nil {
		return maintenanceapp.RunResult{}, f.err
	}
	// A geometric repack keeps small packs; unreachable objects younger
	// than the grace period stay loose.
	return maintenanceapp.RunResult{After: domain.ObjectStats{PendingObjects: 60}}, nil
}

// TestServeMaintenanceScheduling checks when idle maintenance runs, on a
// server whose clock (that of its due policy), object count and maintenance
// are fakes, the last two as the Resident and the Maintenance families it
// asks: not below the
// threshold, once at it, not again until the pending count grows by a
// threshold over what the last run left; after a failure it backs off,
// doubling up to a cap, and a success resets the backoff; a lower count
// (an external repack) lowers the baseline; --auto-maintenance=false runs
// nothing.
func TestServeMaintenanceScheduling(t *testing.T) {
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	fail := errors.New("repository is busy")
	idle := &serveIdleFakes{}
	s := &server{
		due:  maintenanceapp.DuePolicy{Enabled: true, Threshold: 100, Clock: serveTestClock(func() time.Time { return now })},
		log:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		deps: Deps{Resident: idle, Maintenance: idle},
	}
	ctx := context.Background()

	idle.loose = 99
	s.maybeMaintain(ctx)
	if idle.runs != 0 {
		t.Fatal("below the threshold nothing runs")
	}
	idle.loose = 100
	s.maybeMaintain(ctx)
	if idle.runs != 1 {
		t.Fatal("at the threshold maintenance runs")
	}
	idle.loose = 150
	s.maybeMaintain(ctx)
	if idle.runs != 1 {
		t.Fatal("leftover loose objects must not retrigger maintenance until the count grows by a threshold")
	}
	idle.loose = 160
	idle.err = fail
	s.maybeMaintain(ctx)
	if idle.runs != 2 || !s.due.NotBefore.Equal(now.Add(maintenanceapp.DueMinBackoff)) {
		t.Fatalf("a failure must back off, runs=%d next=%v", idle.runs, s.due.NotBefore)
	}
	s.maybeMaintain(ctx)
	if idle.runs != 2 {
		t.Fatal("no attempt during the backoff")
	}
	now = now.Add(maintenanceapp.DueMinBackoff)
	s.maybeMaintain(ctx)
	if idle.runs != 3 || !s.due.NotBefore.Equal(now.Add(2*maintenanceapp.DueMinBackoff)) {
		t.Fatalf("the backoff must double, runs=%d next=%v", idle.runs, s.due.NotBefore)
	}
	for i := 0; i < 10; i++ {
		now = s.due.NotBefore
		s.maybeMaintain(ctx)
	}
	if got := s.due.NotBefore.Sub(now); got != maintenanceapp.DueMaxBackoff {
		t.Fatalf("the backoff must be capped, got %v", got)
	}
	now = s.due.NotBefore
	idle.err = nil
	s.maybeMaintain(ctx)
	if s.due.Failures != 0 || !s.due.NotBefore.IsZero() || s.due.Baseline != 60 {
		t.Fatalf("success must reset the backoff: %+v", s.due)
	}
	idle.loose = 10
	s.maybeMaintain(ctx)
	if s.due.Baseline != 10 {
		t.Fatal("an external repack must lower the baseline")
	}
	s.due.Enabled = false
	idle.loose = 1000
	runsBefore := idle.runs
	s.maybeMaintain(ctx)
	if idle.runs != runsBefore {
		t.Fatal("--auto-maintenance=false must disable maintenance")
	}
}

// serveTestClock is a clock a test moves: the chain.Clock of a server whose
// backoffs the test times. It is a function, and not the shared
// fakes.ManualClock, because these tests move the time by assigning the
// variable it reads, between two steps of one goroutine.
type serveTestClock func() time.Time

// Now returns the time the test set.
func (c serveTestClock) Now() time.Time { return c() }
