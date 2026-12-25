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
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqlitemaint"
	"github.com/spf13/cobra"
)

// serveLogBuffer is a goroutine-safe buffer for the serve stderr (logs).
type serveLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *serveLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *serveLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// serveHarness drives `ledgerdb serve --stdio` in-process over pipes.
type serveHarness struct {
	t      *testing.T
	in     *io.PipeWriter
	out    *bufio.Reader
	stderr *serveLogBuffer
	done   chan int
	closed bool
}

func startServe(t *testing.T, args ...string) *serveHarness {
	t.Helper()
	h := newServeHarness(t)
	h.start(func(in io.Reader, out io.Writer) int {
		return executeArgs(context.Background(), append([]string{"serve", "--stdio"}, args...), in, out, h.stderr)
	})
	return h
}

// newServeHarness returns a harness whose server is not running yet: start
// runs it.
func newServeHarness(t *testing.T) *serveHarness {
	return &serveHarness{t: t, stderr: &serveLogBuffer{}, done: make(chan int, 1)}
}

// start runs serve, which reads requests from in and answers on out until in
// ends, and returns its exit code, on a goroutine that close awaits.
func (h *serveHarness) start(serve func(in io.Reader, out io.Writer) int) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	h.in, h.out = inW, bufio.NewReader(outR)
	go func() {
		code := serve(inR, outW)
		_ = outW.Close()
		h.done <- code
	}()
	h.t.Cleanup(func() {
		if !h.closed {
			_ = h.close()
		}
	})
}

func (h *serveHarness) send(line []byte) {
	h.t.Helper()
	if _, err := h.in.Write(append(line, '\n')); err != nil {
		h.t.Fatalf("write request: %v", err)
	}
}

func (h *serveHarness) read() serveResponse {
	h.t.Helper()
	line, err := h.out.ReadBytes('\n')
	if err != nil {
		h.t.Fatalf("read response: %v (stderr: %s)", err, h.stderr.String())
	}
	var response serveResponse
	if err := json.Unmarshal(line, &response); err != nil {
		h.t.Fatalf("response is not one JSON line: %v: %q", err, line)
	}
	return response
}

func (h *serveHarness) call(id any, args ...string) serveResponse {
	h.t.Helper()
	request, err := json.Marshal(map[string]any{"id": id, "args": args})
	if err != nil {
		h.t.Fatal(err)
	}
	h.send(request)
	return h.read()
}

// close ends stdin and returns the serve exit code.
func (h *serveHarness) close() int {
	h.closed = true
	_ = h.in.Close()
	select {
	case code := <-h.done:
		return code
	case <-time.After(30 * time.Second):
		h.t.Fatal("serve did not exit after EOF")
		return -1
	}
}

func sidecarHeadForTest(t *testing.T, dbPath string) string {
	t.Helper()
	head, err := sqlitemaint.New().IndexHead(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("read sidecar head: %v", err)
	}
	return head.LastCommit
}

func mainRefForTest(t *testing.T, repo string) string {
	t.Helper()
	head, err := gitrepo.ReadMainHead(repo)
	if err != nil {
		t.Fatalf("read main: %v", err)
	}
	return head
}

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

func serveTestJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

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
	srv, err := newServer(repo, serveOptions{stdio: true, looseThreshold: defaultMaintenanceLooseThreshold, idle: defaultMaintenanceIdle},
		slog.New(slog.NewTextHandler(h.stderr, nil)), testDeps())
	if err != nil {
		t.Fatal(err)
	}
	srv.prepare = func(root *cobra.Command) {
		disableUnsupportedCommands(root)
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

func TestServeAutoMaintenanceRunsWhenIdle(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	repo := cliInitRepoForTest(t)
	db := filepath.Join(t.TempDir(), "index.db")
	h := startServe(t, "--repo", repo, "--index-db", db,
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
	stats, err := gitrepo.NewRuntime().NewMaintainer().ObjectStats(context.Background(), repo)
	if err != nil || stats.Packs == 0 {
		t.Fatalf("expected packed objects, got %+v err=%v", stats, err)
	}
	info, err := os.Stat(record)
	if err != nil {
		t.Fatal(err)
	}
	// Nothing new to pack: idle periods must not rerun maintenance.
	time.Sleep(400 * time.Millisecond)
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

func TestServeRequiresStdio(t *testing.T) {
	code, stdout, stderr := cliInvokeForTest(t, "--json", "serve")
	if code != ExitInvalid || stdout != "" || !strings.Contains(stderr, "--stdio") {
		t.Fatalf("serve without --stdio must be rejected, got %d %q %q", code, stdout, stderr)
	}
}

func TestServeMaintenanceScheduling(t *testing.T) {
	now := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	loose := int64(0)
	runs := 0
	fail := errors.New("repository is busy")
	var nextErr error
	s := &server{
		autoMaintain:   true,
		looseThreshold: 100,
		log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:            func() time.Time { return now },
		pendingObjects: func(context.Context) (int64, error) { return loose, nil },
		maintain: func(context.Context) (maintenanceapp.RunResult, error) {
			runs++
			if nextErr != nil {
				return maintenanceapp.RunResult{}, nextErr
			}
			// A geometric repack keeps small packs; unreachable objects
			// younger than the grace period stay loose.
			return maintenanceapp.RunResult{After: maintenanceapp.ObjectStats{PendingObjects: 60}}, nil
		},
	}
	ctx := context.Background()

	loose = 99
	s.maybeMaintain(ctx)
	if runs != 0 {
		t.Fatal("below the threshold nothing runs")
	}
	loose = 100
	s.maybeMaintain(ctx)
	if runs != 1 {
		t.Fatal("at the threshold maintenance runs")
	}
	loose = 150
	s.maybeMaintain(ctx)
	if runs != 1 {
		t.Fatal("leftover loose objects must not retrigger maintenance until the count grows by a threshold")
	}
	loose = 160
	nextErr = fail
	s.maybeMaintain(ctx)
	if runs != 2 || !s.nextAttempt.Equal(now.Add(autoMaintenanceMinBackoff)) {
		t.Fatalf("a failure must back off, runs=%d next=%v", runs, s.nextAttempt)
	}
	s.maybeMaintain(ctx)
	if runs != 2 {
		t.Fatal("no attempt during the backoff")
	}
	now = now.Add(autoMaintenanceMinBackoff)
	s.maybeMaintain(ctx)
	if runs != 3 || !s.nextAttempt.Equal(now.Add(2*autoMaintenanceMinBackoff)) {
		t.Fatalf("the backoff must double, runs=%d next=%v", runs, s.nextAttempt)
	}
	for i := 0; i < 10; i++ {
		now = s.nextAttempt
		s.maybeMaintain(ctx)
	}
	if got := s.nextAttempt.Sub(now); got != autoMaintenanceMaxBackoff {
		t.Fatalf("the backoff must be capped, got %v", got)
	}
	now = s.nextAttempt
	nextErr = nil
	s.maybeMaintain(ctx)
	if s.failures != 0 || !s.nextAttempt.IsZero() || s.pendingAfterLastRun != 60 {
		t.Fatalf("success must reset the backoff: %+v", s)
	}
	loose = 10
	s.maybeMaintain(ctx)
	if s.pendingAfterLastRun != 10 {
		t.Fatal("an external repack must lower the baseline")
	}
	s.autoMaintain = false
	loose = 1000
	runsBefore := runs
	s.maybeMaintain(ctx)
	if runs != runsBefore {
		t.Fatal("--auto-maintenance=false must disable maintenance")
	}
}
