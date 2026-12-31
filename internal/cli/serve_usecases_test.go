package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"github.com/spf13/cobra"
)

// Tests of what serve does itself, on fake families: the write-through of
// its sidecar on the index sync use case, the roles of the commands it
// treats apart, the limit of a request line, and the end of its reader.

// throughResident is a Resident whose main ref is head and whose due policy
// waits by clock, the clock a test moves.
//
// Invariants: the embedded Resident is nil, so the object counts panic.
type throughResident struct {
	Resident // nil: only MainHead and DuePolicy are called

	head  string
	clock chain.Clock
}

// MainHead returns the head the test set.
func (r *throughResident) MainHead(context.Context, Config) (string, error) { return r.head, nil }

// DuePolicy returns the policy the composition root builds, on the clock of
// the test.
func (r *throughResident) DuePolicy(enabled bool, threshold int64) maintenanceapp.DuePolicy {
	return maintenanceapp.DuePolicy{Enabled: enabled, Threshold: threshold, Clock: r.clock}
}

// throughIndex is an Index whose sync is itself: it counts the sidecars it
// opened and the options of every sync, and answers a sync with the head of
// resident, or with err, and the close of a sidecar with closeErr. Like a
// real sidecar it holds the file at its path open, when there is one, until
// it is closed: a file that is open keeps its identity, which serve compares
// to learn that another file took the path.
//
// Invariants: the embedded Index is nil, so the metrics, the audit log and
// query explain panic.
type throughIndex struct {
	Index // nil: only IndexSync is called

	resident *throughResident
	err      error                  // the error of every sync, nil for a success
	opened   []Config               // the Config of every IndexSync
	synced   []indexapp.SyncOptions // the options of every Sync
	closed   int
	closeErr error    // the error of every Close, nil for a success
	held     *os.File // the file of the sidecar that is open, nil when none is
}

// IndexSync records cfg, opens the file at db when there is one, and returns
// i as the sync and as the sidecar.
func (i *throughIndex) IndexSync(_ context.Context, cfg Config, db string, _ bool) (Sidecar, error) {
	i.opened = append(i.opened, cfg)
	i.release()
	i.held, _ = os.Open(db)
	return Sidecar{New: func(indexapp.Observer) IndexSyncer { return i }, Closer: i}, nil
}

// release closes the file the sidecar holds, if it holds one.
func (i *throughIndex) release() {
	if i.held != nil {
		_ = i.held.Close()
		i.held = nil
	}
}

// Sync records opts and reports the head of main as the commit indexed, or
// fails with err.
func (i *throughIndex) Sync(_ context.Context, opts indexapp.SyncOptions) (indexapp.SyncResult, error) {
	i.synced = append(i.synced, opts)
	return indexapp.SyncResult{LastCommit: i.resident.head}, i.err
}

// Close counts the sidecars closed, lets go of the file, and fails with
// closeErr.
func (i *throughIndex) Close() error {
	i.closed++
	i.release()
	return i.closeErr
}

// throughServer returns a server on fake families whose sidecar is at
// db, and the fakes a test steers: the documents, the index and the main
// ref, and the clock of the backoff, which the server takes from the due
// policy its Resident builds. The file of the sidecar exists, empty, as a
// sidecar that was opened leaves one: serve looks at it before every sync
// to learn whether the sidecar it holds is still the one at its path.
func throughServer(t *testing.T, now *time.Time) (*server, *passedDocs, *throughIndex, *throughResident) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.db"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	docs, resident := &passedDocs{}, &throughResident{clock: serveTestClock(func() time.Time { return *now })}
	index := &throughIndex{resident: resident}
	t.Cleanup(index.release) // before the directory is removed: Windows keeps a file that is open
	deps := Deps{Repo: portsRepo{}, Docs: docs, Index: index, Resident: resident}
	so := serveOptions{stdio: true, indexDB: filepath.Join(dir, "index.db"), looseThreshold: defaultMaintenanceLooseThreshold, idle: defaultMaintenanceIdle, passOn: []string{"--sync=false"}}
	srv, err := newServer(&RootOptions{RepoFlag: filepath.Join(dir, "repo"), log: slog.New(slog.NewTextHandler(io.Discard, nil)), deps: deps, env: noEnv}, so)
	if err != nil {
		t.Fatal(err)
	}
	return srv, docs, index, resident
}

// TestServeTakesItsDuePolicyFromTheRoot checks who builds the policy of the
// idle maintenance of serve, and on which clock its backoffs run: the
// composition root (Resident.DuePolicy), asked with what the flags of serve
// say (--auto-maintenance, --maintenance-loose-threshold), and the clock of
// that policy, which is also the clock of the backoff of the write-through.
// Before, serve built the policy itself, with a clock of its own that no
// option of the root reached.
func TestServeTakesItsDuePolicyFromTheRoot(t *testing.T) {
	t.Parallel()
	clock := fakes.Clock{At: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)}
	for _, enabled := range []bool{true, false} {
		deps := Deps{Resident: &throughResident{clock: clock}}
		so := serveOptions{stdio: true, autoMaintenance: enabled, looseThreshold: 7, idle: defaultMaintenanceIdle}
		srv, err := newServer(&RootOptions{RepoFlag: t.TempDir(), deps: deps, env: noEnv}, so)
		if err != nil {
			t.Fatal(err)
		}
		want := maintenanceapp.DuePolicy{Enabled: enabled, Threshold: 7, Clock: clock}
		if srv.due != want || srv.through.Clock != chain.Clock(clock) {
			t.Errorf("--auto-maintenance=%v: serve got the policy %+v and the clock %v; want %+v, the policy of the root, and its clock", enabled, srv.due, srv.through.Clock, want)
		}
	}
}

// throughRequest answers one request of args on srv.
func throughRequest(srv *server, args ...string) serveResponse {
	line, _ := json.Marshal(map[string]any{"id": 1, "args": args})
	return srv.handleLine(context.Background(), requestLine{data: line})
}

// TestServeWriteThroughCallsTheIndexSyncUseCase checks what the
// write-through of serve asks the index sync use case for, now that it
// calls it instead of running `index sync` and reading its JSON: a state
// sync without a fetch, 200 commits per transaction, on the serve
// repository with the format of its manifest, which says whether a vanished
// commit may rebuild the sidecar (amend mode); the commit the sync reached
// is the one reported. The sidecar stays open after a sync that succeeded,
// for the next one, and is closed when the loop of serve ends
// (TestServeKeepsItsSidecarOpen has the rest); before, every sync opened
// and closed it.
func TestServeWriteThroughCallsTheIndexSyncUseCase(t *testing.T) {
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	srv, _, index, resident := throughServer(t, &now)
	resident.head = "c1"

	response := throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}")
	if response.ExitCode != 0 || response.IndexSync == nil || !response.IndexSync.OK || response.IndexSync.LastCommit != "c1" {
		t.Fatalf("a write: %+v with index_sync %+v; want a successful write-through at c1", response, response.IndexSync)
	}
	want := indexapp.SyncOptions{Mode: indexapp.ModeState, AllowReset: true, BatchCommits: 200, StateBatchSize: indexapp.DefaultStateBatchSize}
	if len(index.synced) != 1 || index.synced[0] != want {
		t.Errorf("the write-through synced with %+v, want one sync with %+v", index.synced, want)
	}
	if cfg := index.opened[0]; cfg.RepoPath != srv.cfg.RepoPath || cfg.StreamLayout != domain.StreamLayoutFlat || cfg.HistoryMode != domain.HistoryModeAmend {
		t.Errorf("the sidecar was opened for %+v; want the serve repository with the format of its manifest (flat, amend)", cfg)
	}
	if index.closed != 0 {
		t.Errorf("the sidecar was closed %d time(s) after a sync that succeeded, want it kept open", index.closed)
	}

	// A read with main where the sidecar is leaves the sidecar alone.
	if read := throughRequest(srv, "doc", "get", "users", "u1"); read.IndexSync != nil || len(index.synced) != 1 {
		t.Errorf("a read with the sidecar at main: index_sync %+v after %d sync(s); want none", read.IndexSync, len(index.synced))
	}
	if srv.closeIndex(); index.closed != 1 || len(index.opened) != 1 {
		t.Errorf("at the end of the loop the sidecar was opened %d time(s) and closed %d time(s), want once each", len(index.opened), index.closed)
	}
}

// TestServeWriteThroughBacksOffAfterAFailure checks the backoff of the
// write-through: once a sync failed, a request that changed nothing does not
// run the same sync again before the wait is over, and still reports the
// failure; the wait starts at one second and doubles; a write, or a main
// that moved, is tried at once; a success ends the backoff. Before, every
// request, reads included, ran a sync that failed the same way.
func TestServeWriteThroughBacksOffAfterAFailure(t *testing.T) {
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	srv, _, index, resident := throughServer(t, &now)
	resident.head = "c1"
	index.err = errors.New("open sqlite index: file is not a database")
	read := func() serveResponse { return throughRequest(srv, "doc", "get", "users", "u1") }
	failed := func(what string, response serveResponse, syncs int) {
		t.Helper()
		if response.IndexSync == nil || response.IndexSync.OK || response.IndexSync.Error != index.err.Error() || len(index.synced) != syncs {
			t.Fatalf("%s: index_sync %+v after %d sync(s); want the failure reported after %d sync(s)", what, response.IndexSync, len(index.synced), syncs)
		}
	}

	failed("the first read behind main", read(), 1)
	failed("a read during the backoff", read(), 1)
	now = now.Add(indexapp.WriteThroughMinBackoff - time.Millisecond)
	failed("a read just before the backoff ends", read(), 1)
	now = now.Add(time.Millisecond)
	failed("a read once the backoff is over", read(), 2)
	now = now.Add(2*indexapp.WriteThroughMinBackoff - time.Millisecond)
	failed("a read before the doubled backoff ends", read(), 2)

	failed("a write during the backoff", throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}"), 3)
	resident.head = "c2"
	failed("a read after main moved", read(), 4)

	// The wait never passes the cap of index watch.
	for i := 0; i < 12; i++ {
		now = srv.through.NotBefore
		read()
	}
	if wait := srv.through.NotBefore.Sub(now); wait != indexapp.DefaultWatchMaxBackoff {
		t.Errorf("the backoff after many failures is %v, want the cap %v", wait, indexapp.DefaultWatchMaxBackoff)
	}

	index.err = nil
	now = srv.through.NotBefore
	if ok := read(); ok.IndexSync == nil || !ok.IndexSync.OK || ok.IndexSync.LastCommit != "c2" || srv.through.Failures != 0 {
		t.Fatalf("a sync that succeeds: index_sync %+v, %d failure(s) kept; want a success that ends the backoff", ok.IndexSync, srv.through.Failures)
	}
	if again := read(); again.IndexSync != nil {
		t.Errorf("a read with the sidecar at main again: index_sync %+v, want none", again.IndexSync)
	}
}

// explodingIndex is an Index whose sidecar panics when it is opened.
//
// Invariants: the embedded Index is nil, so anything else panics too.
type explodingIndex struct {
	Index // nil: only IndexSync is called
}

// IndexSync panics.
func (explodingIndex) IndexSync(context.Context, Config, string, bool) (Sidecar, error) {
	panic("the sidecar exploded")
}

// TestServeLogsAPanicOfItsWriteThroughUnderItsOwnMessage checks what serve
// logs when the write-through of its sidecar panics after a request that
// ran well: an error "serve: index write-through panicked" with the value
// of the panic and the stack, then the warning every failed write-through
// gets, and nothing that says a request panicked. The request is answered
// with its own exit code and the failure of the write-through beside it.
// Before, the panic was logged as "serve: request panicked", the message of
// a command that panicked, for a command that had succeeded.
func TestServeLogsAPanicOfItsWriteThroughUnderItsOwnMessage(t *testing.T) {
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	srv, docs, _, resident := throughServer(t, &now)
	resident.head = "c1"
	var logs bytes.Buffer
	srv.log = slog.New(slog.NewTextHandler(&logs, nil))
	srv.deps.Index = explodingIndex{}

	response := throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}")
	if response.ExitCode != 0 || len(docs.payloads) != 1 || response.IndexSync == nil || response.IndexSync.OK || response.IndexSync.Error != "internal error: the sidecar exploded" {
		t.Fatalf("a write whose write-through panics: %+v after %d put(s), with index_sync %+v; want the write answered and the panic reported beside it", response, len(docs.payloads), response.IndexSync)
	}
	text := logs.String()
	for _, want := range []string{
		`level=ERROR msg="serve: index write-through panicked" panic="the sidecar exploded" stack=`,
		`level=WARN msg="serve: index write-through failed" db=`,
		` error="internal error: the sidecar exploded"`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the log lacks %s:\n%s", want, text)
		}
	}
	if strings.Contains(text, "request panicked") {
		t.Errorf("the log says a request panicked, and none did:\n%s", text)
	}
}

// TestServeMarksOnTheCommandsThemselves pins which commands serve treats
// apart, now that their roles are the rows of one table of command paths
// (serveRoles) and no longer marks their constructors put on them: the
// commands after which the sidecar is refreshed, and the ones that cannot
// run inside the resident process. A command that is added to the tree
// without a row runs inside serve and leaves the sidecar alone.
//
// It also checks the table against the command tree: every row names a
// command of the tree, and the rows are in the order of their paths, each
// path once, so a command that is renamed or removed fails here until its
// row follows.
func TestServeMarksOnTheCommandsThemselves(t *testing.T) {
	t.Parallel()
	marked := map[serveRole][]string{}
	inTree := map[string]bool{}
	var walk func(cmd *cobra.Command, path string)
	walk = func(cmd *cobra.Command, path string) {
		inTree[path] = true
		if role := serveRoleOf(cmd); role != roleNone {
			marked[role] = append(marked[role], path)
		}
		// No command carries a mark any more: the table is all serve reads,
		// and a map on every marked command would cost every invocation.
		if len(cmd.Annotations) != 0 {
			t.Errorf("the command %q carries the annotations %v, want none", path, cmd.Annotations)
		}
		for _, sub := range cmd.Commands() {
			walk(sub, strings.TrimSpace(path+" "+sub.Name()))
		}
	}
	root := CommandTree(Deps{}, noEnv, false)
	walk(root, "")
	for role, want := range map[serveRole][]string{
		roleMutating: {
			"collection apply", "doc delete", "doc patch", "doc put", "doc revert",
			"maintenance snapshot", "migrate apply", "restore", "sync",
		},
		roleUnsupported: {"index watch", "repl", "serve"},
	} {
		got := marked[role]
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("commands of role %d = %q, want %q", role, got, want)
		}
	}
	if len(marked) != 2 {
		t.Errorf("roles in the tree = %v, want the two of serveRoles", marked)
	}

	for i, row := range serveRoles {
		if !inTree[row.path] || row.path == "" {
			t.Errorf("serveRoles names %q, which is no command of the tree", row.path)
		}
		if row.role != roleMutating && row.role != roleUnsupported {
			t.Errorf("serveRoles gives %q the role %d, which is none serve treats apart", row.path, row.role)
		}
		if i > 0 && serveRoles[i-1].path >= row.path {
			t.Errorf("serveRoles lists %q before %q: the rows are not in the order of their paths", serveRoles[i-1].path, row.path)
		}
	}
	if got := serveRoleOf(root); got != roleNone {
		t.Errorf("the role of the root, which ran when no command did, is %d, want none", got)
	}
}

// TestServeAnswersALineLongerThanItsLimit checks that a request line longer
// than the limit of serve is read to its end, dropped and answered with a
// validation error (exit 2, id null), and that serve goes on: the request
// after it runs. Before, a line had no limit, and input without a newline
// grew the process until it was killed.
func TestServeAnswersALineLongerThanItsLimit(t *testing.T) {
	now := time.Now()
	srv, _, _, _ := throughServer(t, &now)
	srv.indexDB, srv.maxLine = "", 256

	long := `{"id":1,"args":["doc","put","users","u1","--payload","` + strings.Repeat("x", 100<<10) + `"]}`
	fits := `{"id":2,"args":["doc","get","users","u1"]}`
	var out bytes.Buffer
	if err := srv.run(context.Background(), strings.NewReader(long+"\n"+fits+"\n"+long), &out, nil); err != nil {
		t.Fatalf("serve: %v", err)
	}
	responses := passedResponses(t, out.String())
	if len(responses) != 3 {
		t.Fatalf("serve answered %d line(s), want 3: %s", len(responses), out.String())
	}
	for _, i := range []int{0, 2} {
		refused := responses[i]
		if refused.ExitCode != ExitInvalid || string(refused.ID) != "null" || !strings.Contains(refused.Stderr, "invalid request: line longer than 256 bytes") {
			t.Errorf("line %d, longer than the limit: %+v; want a validation error that names the limit", i+1, refused)
		}
	}
	if responses[1].ExitCode != 0 || string(responses[1].ID) != "2" {
		t.Errorf("the request after a line that was dropped: %+v; want it answered", responses[1])
	}

	// A line of exactly the limit, newline included, is a request.
	exact := fits + strings.Repeat(" ", 255-len(fits))
	out.Reset()
	if err := srv.run(context.Background(), strings.NewReader(exact+"\n"), &out, nil); err != nil {
		t.Fatal(err)
	}
	if responses := passedResponses(t, out.String()); len(responses) != 1 || responses[0].ExitCode != 0 {
		t.Errorf("a line of exactly the limit: %s; want it answered", out.String())
	}
}

// TestServeEndsItsReaderWhenItStops checks the shutdown of serve on a
// stream whose read can be interrupted (a pipe of this process): when the
// loop stops, on a signal or with its context, the goroutine that reads the
// requests has ended when run returns, and reads nothing more, so a line
// written afterwards is still in the pipe. Before, run returned and left
// the goroutine blocked on its read, where it took the next line.
func TestServeEndsItsReaderWhenItStops(t *testing.T) {
	for _, how := range []string{"a signal", "its context"} {
		t.Run(how, func(t *testing.T) {
			now := time.Now()
			srv, _, _, _ := throughServer(t, &now)
			srv.indexDB = ""
			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = reader.Close()
				_ = writer.Close()
			}()
			if reader.SetReadDeadline(time.Time{}) != nil {
				t.Skip("a pipe takes no read deadline on this platform")
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop := make(chan os.Signal, 1)
			out := &serveLogBuffer{}
			done := make(chan error, 1)
			go func() { done <- srv.run(ctx, reader, out, stop) }()

			// One request proves the loop is running and the reader is back in
			// its read when the loop is told to stop.
			if _, err := writer.WriteString(`{"id":1,"args":["doc","get","users","u1"]}` + "\n"); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(30 * time.Second)
			for !strings.Contains(out.String(), `"id":1`) {
				if time.Now().After(deadline) {
					t.Fatalf("serve did not answer: %q", out.String())
				}
				time.Sleep(time.Millisecond)
			}
			if how == "a signal" {
				stop <- os.Interrupt
			} else {
				cancel()
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("serve stopped by %s returned %v, want nil", how, err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("serve did not stop on %s", how)
			}

			// Nothing reads the pipe any more: the next line stays in it.
			line := `{"id":2,"args":["doc","get","users","u1"]}` + "\n"
			if _, err := writer.WriteString(line); err != nil {
				t.Fatal(err)
			}
			if err := reader.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(line))
			if _, err := io.ReadFull(reader, got); err != nil || string(got) != line {
				t.Fatalf("the line written after serve stopped: %q, %v; want it unread in the pipe", got, err)
			}
			if strings.Contains(out.String(), `"id":2`) {
				t.Errorf("serve answered a request after it stopped: %q", out.String())
			}
		})
	}
}

// TestServeHandsTheStdinOfARequestToItsCommand checks the advice serve gives
// a request that names the process stdin ("send the content in \"stdin\""):
// `doc put --file -` reads the standard input of its command, which is the
// "stdin" of a request of serve and the standard input of a process. Before,
// no command read it: --file - looked for a file named "-".
func TestServeHandsTheStdinOfARequestToItsCommand(t *testing.T) {
	now := time.Now()
	srv, docs, _, _ := throughServer(t, &now)
	srv.indexDB = ""

	line := `{"id":1,"args":["doc","put","users","u1","--file","-"],"stdin":"{\"from\":\"stdin\"}"}`
	response := srv.handleLine(context.Background(), requestLine{data: []byte(line)})
	if response.ExitCode != 0 || len(docs.payloads) != 1 || docs.payloads[0] != `{"from":"stdin"}` {
		t.Fatalf("doc put --file - in a request with stdin: %+v, payloads %q; want the stdin of the request written", response, docs.payloads)
	}

	code, _, stderr := passedRun(Deps{Repo: portsRepo{}, Docs: docs}, `{"from":"a pipe"}`,
		"--repo", srv.cfg.RepoPath, "--sync=false", "doc", "put", "users", "u2", "--file", "-")
	if code != 0 || len(docs.payloads) != 2 || docs.payloads[1] != `{"from":"a pipe"}` {
		t.Fatalf("doc put --file - of a process: exit %d, stderr %q, payloads %q; want its standard input written", code, stderr, docs.payloads)
	}
}
