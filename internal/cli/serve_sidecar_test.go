package cli

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of the sidecar serve keeps and of its write-through
// (serve_sidecar.go): on fake families, but for the two that share the real
// sidecar with another process and remove it under serve.

// countingRepo is portsRepo that counts the manifests it loads.
type countingRepo struct {
	portsRepo
	loads *int
}

// LoadManifest counts the load and answers as portsRepo does.
func (r countingRepo) LoadManifest(ctx context.Context, cfg Config, given string) (domain.Manifest, error) {
	*r.loads++
	return r.portsRepo.LoadManifest(ctx, cfg, given)
}

// TestServeKeepsItsSidecarOpen checks the life of the sidecar of --index-db
// inside serve: the first write-through opens it, the ones after it sync
// through the same sidecar, a sync that fails closes it, with the error of
// that close joined to the error of the sync, the next write-through opens
// it again, and the end of the loop closes it. Before, every write-through
// opened the sidecar and closed it, and dropped the error of the close.
func TestServeKeepsItsSidecarOpen(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	srv, _, index, resident := throughServer(t, &now)
	put := func(head string) serveResponse {
		t.Helper()
		resident.head = head
		return throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}")
	}
	counts := func(what string, opened, synced, closed int) {
		t.Helper()
		if len(index.opened) != opened || len(index.synced) != synced || index.closed != closed {
			t.Fatalf("%s: the sidecar was opened %d, synced %d and closed %d time(s); want %d, %d and %d",
				what, len(index.opened), len(index.synced), index.closed, opened, synced, closed)
		}
	}

	if first := put("c1"); first.IndexSync == nil || !first.IndexSync.OK {
		t.Fatalf("the first write: index_sync %+v, want a success", first.IndexSync)
	}
	counts("after the first write", 1, 1, 0)
	if second := put("c2"); second.IndexSync == nil || second.IndexSync.LastCommit != "c2" {
		t.Fatalf("the second write: index_sync %+v, want a success at c2", second.IndexSync)
	}
	counts("after the second write", 1, 2, 0)

	index.err, index.closeErr = errors.New("database is locked"), errors.New("close sqlite index: disk full")
	failed := put("c3")
	if failed.ExitCode != 0 || failed.IndexSync == nil || failed.IndexSync.OK || failed.IndexSync.Error != "database is locked\nclose sqlite index: disk full" {
		t.Fatalf("a write whose sync fails: %+v with index_sync %+v; want the write answered, and the error of the sync with the error of the close", failed, failed.IndexSync)
	}
	counts("after a sync that failed", 1, 3, 1)

	index.err, index.closeErr = nil, nil
	if again := put("c4"); again.IndexSync == nil || !again.IndexSync.OK || again.IndexSync.LastCommit != "c4" {
		t.Fatalf("the write after a failed sync: index_sync %+v, want a success at c4", again.IndexSync)
	}
	counts("after the sync that followed the failure", 2, 4, 1)

	// The loop closes the sidecar when it ends, here at the end of its input.
	var out bytes.Buffer
	if err := srv.run(context.Background(), strings.NewReader(""), &out, nil); err != nil {
		t.Fatal(err)
	}
	counts("after the loop ended", 2, 4, 2)
}

// TestServeLogsASidecarItCannotCloseWhenItEnds checks that the error of
// closing the sidecar at the end of the loop is logged as a warning, where
// no response is left to carry it, and does not fail serve.
func TestServeLogsASidecarItCannotCloseWhenItEnds(t *testing.T) {
	now := time.Now()
	srv, _, index, resident := throughServer(t, &now)
	var logs bytes.Buffer
	srv.log = slog.New(slog.NewTextHandler(&logs, nil))
	resident.head = "c1"
	index.closeErr = errors.New("close sqlite index: disk full")

	line := `{"id":1,"args":["doc","put","users","u1","--payload","{}"]}` + "\n"
	var out bytes.Buffer
	if err := srv.run(context.Background(), strings.NewReader(line), &out, nil); err != nil {
		t.Fatalf("serve whose sidecar does not close returned %v, want nil", err)
	}
	if responses := passedResponses(t, out.String()); len(responses) != 1 || responses[0].IndexSync == nil || !responses[0].IndexSync.OK {
		t.Fatalf("the write: %s; want it answered with a write-through that succeeded", out.String())
	}
	if want := `level=WARN msg="serve: index close failed" db=` + srv.indexDB + ` error="close sqlite index: disk full"`; !strings.Contains(logs.String(), want) {
		t.Errorf("the log lacks %s:\n%s", want, logs.String())
	}
}

// TestServeReadsTheManifestOnceForARequestAndItsWriteThrough checks where
// the write-through takes the format of the serve repository from: from the
// request it follows, when that request loaded the manifest of the serve
// repository in its pre-run, so a write costs one load of db.yaml where it
// cost two; and from a load of its own after a request that read none
// (version, whose pre-run loads no manifest), when another process moved
// main.
func TestServeReadsTheManifestOnceForARequestAndItsWriteThrough(t *testing.T) {
	now := time.Now()
	srv, _, index, resident := throughServer(t, &now)
	loads := 0
	srv.deps.Repo = countingRepo{loads: &loads}

	resident.head = "c1"
	if put := throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}"); put.IndexSync == nil || !put.IndexSync.OK {
		t.Fatalf("a write: index_sync %+v, want a success", put.IndexSync)
	}
	if loads != 1 {
		t.Fatalf("a write and its write-through loaded the manifest %d time(s), want once, in the pre-run of the write", loads)
	}
	if cfg := index.opened[0]; cfg.StreamLayout != domain.StreamLayoutFlat || cfg.HistoryMode != domain.HistoryModeAmend || !index.synced[0].AllowReset {
		t.Errorf("the write-through ran with the format %s, %s and reset allowed %v; want the manifest the request loaded (flat, amend), which allows a reset",
			cfg.StreamLayout, cfg.HistoryMode, index.synced[0].AllowReset)
	}

	// Another process moved main, and the request loads no manifest.
	resident.head = "c2"
	if version := throughRequest(srv, "version"); version.ExitCode != 0 || version.IndexSync == nil || !version.IndexSync.OK || version.IndexSync.LastCommit != "c2" {
		t.Fatalf("a request that loads no manifest, after main moved: %+v with index_sync %+v; want a write-through at c2", version, version.IndexSync)
	}
	if loads != 2 || !index.synced[1].AllowReset {
		t.Fatalf("the write-through after a request without a manifest: %d load(s), reset allowed %v; want one load of its own and the format of the manifest", loads, index.synced[1].AllowReset)
	}
}

// TestServeOpensItsSidecarAgainWhenItsFileIsGone checks that serve does not
// go on syncing into a sidecar nobody can open: when the file of
// --index-db was removed since serve opened it (the way a rebuild of the
// sidecar is asked for), or another file took its name, the next
// write-through closes the sidecar it holds and opens the path again, as
// every write-through did when each opened the sidecar itself. Windows does
// not let the file of an open sidecar be removed or replaced, so there is
// nothing to check there.
func TestServeOpensItsSidecarAgainWhenItsFileIsGone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows refuses to remove the file of a sidecar that is open")
	}
	now := time.Now()
	srv, _, index, resident := throughServer(t, &now)
	put := func(head string) {
		t.Helper()
		resident.head = head
		if response := throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}"); response.IndexSync == nil || !response.IndexSync.OK {
			t.Fatalf("the write at %s: index_sync %+v, want a success", head, response.IndexSync)
		}
	}
	put("c1")
	put("c2")
	if len(index.opened) != 1 || index.closed != 0 {
		t.Fatalf("two writes opened the sidecar %d time(s) and closed it %d time(s), want one sidecar kept open", len(index.opened), index.closed)
	}

	// Another file under the same name: removed and written again.
	if err := os.Remove(srv.indexDB); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(srv.indexDB+".new", []byte("another file"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(srv.indexDB+".new", srv.indexDB); err != nil {
		t.Fatal(err)
	}
	put("c3")
	if len(index.opened) != 2 || index.closed != 1 {
		t.Fatalf("after another file took the name of the sidecar it was opened %d time(s) and closed %d time(s), want 2 and 1", len(index.opened), index.closed)
	}

	// Removed, and not there when the write-through looks.
	if err := os.Remove(srv.indexDB); err != nil {
		t.Fatal(err)
	}
	put("c4")
	if len(index.opened) != 3 || index.closed != 2 {
		t.Fatalf("after the sidecar was removed it was opened %d time(s) and closed %d time(s), want 3 and 2", len(index.opened), index.closed)
	}
}

// failingPutDocs is a Documents whose put commits and then fails, as a
// write does whose flush failed once main had moved
// (domain.ErrDurabilityUnknown, exit 1).
//
// Its reads find no document, and with explode set its put panics.
//
// Invariants: the embedded Documents is nil, so any doc command but put and
// get panics.
// Why the panic is one the fake raises, and not the call of a use case that
// is not there: a nil dereference is a hardware exception, which Windows
// delivers on the stack of the goroutine that faulted, and the runtime ends
// the process when that stack has no room left for it.
type failingPutDocs struct {
	Documents // nil: only PutService and GetService are called

	explode bool
}

// PutService returns d as the use case of `doc put`.
func (d failingPutDocs) PutService(Config) DocPutter { return d }

// GetService returns d as the use case of `doc get`.
func (d failingPutDocs) GetService(Config) DocGetter { return d }

// Put reports the commit of the write beside the error of its flush, or
// panics when d explodes.
func (d failingPutDocs) Put(context.Context, string, string, []byte) (chain.PutResult, error) {
	if d.explode {
		panic("the put exploded")
	}
	return chain.PutResult{CommitHash: "commit-1", TxHash: "hash-1", TxID: "tx-1"}, domain.ErrDurabilityUnknown
}

// Get finds no document.
func (failingPutDocs) Get(context.Context, string, string) (docapp.GetResult, error) {
	return docapp.GetResult{}, domain.ErrDocNotFound
}

// TestServeSyncsAfterAWriteThatExitedNonZero checks that the write-through
// follows a command that changes what the index reads however it ended: a
// write that committed and could not say whether it is durable exits 1, and
// the sidecar is behind all the same. Before, only a command that exited 0
// counted as a write, and here, where the head serve reads is the one it
// indexed last, nothing was synced.
func TestServeSyncsAfterAWriteThatExitedNonZero(t *testing.T) {
	now := time.Now()
	srv, _, index, resident := throughServer(t, &now)
	resident.head = "c1"
	if put := throughRequest(srv, "doc", "put", "users", "u1", "--payload", "{}"); put.IndexSync == nil || !put.IndexSync.OK {
		t.Fatalf("a write: index_sync %+v, want a success", put.IndexSync)
	}

	srv.deps.Docs = failingPutDocs{}
	failed := throughRequest(srv, "doc", "put", "users", "u2", "--payload", "{}")
	if failed.ExitCode != ExitInternal || !strings.Contains(failed.Stderr, domain.ErrDurabilityUnknown.Error()) {
		t.Fatalf("a write whose flush failed: %+v; want exit 1 with the error of the flush", failed)
	}
	if failed.IndexSync == nil || !failed.IndexSync.OK || len(index.synced) != 2 {
		t.Fatalf("after a write that exited 1: index_sync %+v after %d sync(s); want the write-through to run", failed.IndexSync, len(index.synced))
	}

	// A command that changes nothing the index reads still asks for nothing.
	if read := throughRequest(srv, "doc", "get", "users", "u1"); read.IndexSync != nil || len(index.synced) != 2 {
		t.Errorf("a read with the sidecar at main: index_sync %+v after %d sync(s); want none", read.IndexSync, len(index.synced))
	}
	// Nor does a request whose command panicked: its result names none.
	srv.deps.Docs = failingPutDocs{explode: true}
	if panicked := throughRequest(srv, "doc", "put", "users", "u3", "--payload", "{}"); panicked.ExitCode != ExitInternal || panicked.IndexSync != nil {
		t.Errorf("a write that panicked: %+v with index_sync %+v; want an internal error and no write-through", panicked, panicked.IndexSync)
	}
}

// The environment of the process TestServeSharesItsOpenSidecarWithOtherProcesses
// starts: the repository and the sidecar it works on.
const (
	sidecarHelperRepo = "LEDGERDB_TEST_SIDECAR_REPO"
	sidecarHelperDB   = "LEDGERDB_TEST_SIDECAR_DB"
)

// TestServeSharesItsOpenSidecarWithOtherProcesses checks that the sidecar
// serve holds open stops nobody else: while serve runs, with its sidecar
// open after a write, another process reads the rows of the sidecar and
// runs `index sync` on it, both with success, and serve's next write goes
// through to the same sidecar. The other process is this test binary,
// started again to run TestSidecarHelperProcess. On Windows the open file
// is shared for reading and writing (SQLite opens it so), which is what the
// test proves there; the file cannot be removed while serve holds it, and
// the loop closes it when it ends, before the test removes its directory.
func TestServeSharesItsOpenSidecarWithOtherProcesses(t *testing.T) {
	repo := cliInitRepoForTest(t)
	db := filepath.Join(t.TempDir(), "index.db")
	h := startServe(t, "--repo", repo, "--index-db", db, "--auto-maintenance=false")
	put := func(id int, doc string) {
		t.Helper()
		response := h.call(id, "--json", "--sync=false", "--durability", "relaxed", "doc", "put", "users", doc, "--payload", `{"name":"`+doc+`"}`)
		if response.ExitCode != 0 || response.IndexSync == nil || !response.IndexSync.OK {
			t.Fatalf("put %s: %+v with index_sync %+v (stderr of serve: %s)", doc, response, response.IndexSync, h.stderr.String())
		}
		if main := mainRefForTest(t, repo); response.IndexSync.LastCommit != main || sidecarHeadForTest(t, db) != main {
			t.Fatalf("after put %s the sidecar is at %s, main at %s", doc, sidecarHeadForTest(t, db), main)
		}
	}
	put(1, "u1")

	// serve holds the sidecar open now. Another process reads and syncs it.
	helper := exec.Command(os.Args[0], "-test.run=^TestSidecarHelperProcess$", "-test.v")
	helper.Env = append(os.Environ(), sidecarHelperRepo+"="+repo, sidecarHelperDB+"="+db)
	if output, err := helper.CombinedOutput(); err != nil || !strings.Contains(string(output), "sidecar helper: 1 row(s), index sync exit 0") {
		t.Fatalf("another process on the sidecar serve holds open: %v\n%s", err, output)
	}

	put(2, "u2")
	if code := h.close(); code != 0 {
		t.Fatalf("serve exited %d (stderr %s)", code, h.stderr.String())
	}
	// The loop closed the sidecar: nothing of this process holds the file.
	if err := os.Remove(db); err != nil {
		t.Fatalf("remove the sidecar after serve ended: %v", err)
	}
}

// TestServeRebuildsASidecarRemovedUnderIt is
// TestServeOpensItsSidecarAgainWhenItsFileIsGone on the real sidecar: the
// files of --index-db are removed while serve runs with the sidecar open,
// and the next write leaves a sidecar at the path again, at main, with the
// documents written before the removal too. Windows does not let the file
// of an open sidecar be removed, so there is nothing to check there.
func TestServeRebuildsASidecarRemovedUnderIt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows refuses to remove the file of a sidecar that is open")
	}
	repo := cliInitRepoForTest(t)
	db := filepath.Join(t.TempDir(), "index.db")
	h := startServe(t, "--repo", repo, "--index-db", db, "--auto-maintenance=false")
	put := func(id int, doc string) {
		t.Helper()
		response := h.call(id, "--json", "--sync=false", "--durability", "relaxed", "doc", "put", "users", doc, "--payload", `{"name":"`+doc+`"}`)
		if response.ExitCode != 0 || response.IndexSync == nil || !response.IndexSync.OK {
			t.Fatalf("put %s: %+v with index_sync %+v (stderr of serve: %s)", doc, response, response.IndexSync, h.stderr.String())
		}
	}
	put(1, "u1")
	for _, file := range []string{db, db + "-wal", db + "-shm"} {
		if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	put(2, "u2")
	if main := mainRefForTest(t, repo); sidecarHeadForTest(t, db) != main {
		t.Fatalf("after its file was removed the sidecar at %s is at %q, main at %s", db, sidecarHeadForTest(t, db), main)
	}
	if code := h.close(); code != 0 {
		t.Fatalf("serve exited %d (stderr %s)", code, h.stderr.String())
	}
	reader, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	rows := 0
	if err := reader.QueryRow(`SELECT count(*) FROM "collection_users"`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("the rebuilt sidecar holds %d document(s) (%v), want the two of the repository", rows, err)
	}
}

// TestSidecarHelperProcess is the process
// TestServeSharesItsOpenSidecarWithOtherProcesses starts: it reads
// the rows of the collection in the sidecar it is given, as a reader of the
// sidecar does, then runs `index sync` from the repository it is given, and
// prints what it found. It does nothing when the test binary runs as usual.
func TestSidecarHelperProcess(t *testing.T) {
	repo, db := os.Getenv(sidecarHelperRepo), os.Getenv(sidecarHelperDB)
	if repo == "" {
		return
	}
	reader, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	if err := reader.QueryRow(`SELECT count(*) FROM "collection_users"`).Scan(&rows); err != nil {
		t.Fatalf("read the sidecar another process holds open: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "index", "sync", "--db", db, "--fetch=false")
	if code != 0 {
		t.Fatalf("index sync on a sidecar another process holds open: exit %d, %s", code, stderr)
	}
	fmt.Printf("sidecar helper: %d row(s), index sync exit %d\n", rows, code)
}
