package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// charCall is one call of the adapter on a repository path, reduced to the
// error it returns.
type charCall struct {
	name string
	call func(path string) error
}

// charHashA and charHashB are well-formed object ids no repository of these
// tests holds.
const (
	charHashA = "00000000000000000000000000000000000000aa"
	charHashB = "00000000000000000000000000000000000000bb"
)

// charStoreCalls are the calls that open the repository through the handle
// cache or, for the network operations, through a handle of their own. Each
// binds a store, or an inspector, of testRuntime to the path it is given,
// as a composition root does. None of them needs the git program to find
// out that there is no repository.
func charStoreCalls() []charCall {
	ctx := context.Background()
	const stream = "documents/users/DOC_x"
	return []charCall{
		{"LoadStreamHead", func(p string) error { _, _, err := NewStore(p).LoadStreamHead(ctx, stream); return err }},
		{"LoadHeadTx", func(p string) error { _, err := NewStore(p).LoadHeadTx(ctx, stream); return err }},
		{"LoadStreamTxs", func(p string) error { _, err := NewStore(p).LoadStreamTxs(ctx, stream); return err }},
		{"WalkStreamTxs", func(p string) error {
			return NewStore(p).WalkStreamTxs(ctx, stream, chain.WalkOptions{}, func(chain.TxBlob) (bool, error) { return false, nil })
		}},
		{"ListDocStreams", func(p string) error { _, err := NewStore(p).ListDocStreams(ctx); return err }},
		{"ScanStreams", func(p string) error {
			_, err := NewStore(p).ScanStreams(ctx, integrityapp.ScanOptions{}, func(integrityapp.StreamData) error { return nil })
			return err
		}},
		{"PutTx", func(p string) error {
			_, err := NewStore(p).PutTx(ctx, chain.TxWrite{StreamPath: stream, TxBytes: []byte("tx"), Tx: domain.Transaction{TxID: "01CHAR", Timestamp: 1, Op: domain.TxOpPut}})
			return err
		}},
		{"LoadStatus", func(p string) error { _, err := NewStore(p).LoadStatus(ctx); return err }},
		{"ReadBlob", func(p string) error { _, err := NewStore(p).ReadBlob(ctx, charHashA); return err }},
		{"SetRemote", func(p string) error { return NewStore(p).SetRemote(ctx, "origin", "/somewhere/else.git") }},
		{"RunGC", func(p string) error { return NewStore(p).RunGC(ctx, "") }},
		{"Fetch", func(p string) error { return NewStore(p).Fetch(ctx) }},
		{"Push", func(p string) error { return NewStore(p).Push(ctx) }},
		{"Sync", func(p string) error { _, err := NewStore(p).Sync(ctx, domain.SyncOptions{}); return err }},
		{"ReadLedgerRef", func(p string) error { _, err := NewStore(p).ReadLedgerRef(ctx, "refs/ledgerdb/verified"); return err }},
		{"UpdateLedgerRef", func(p string) error {
			_, err := NewStore(p).UpdateLedgerRef(ctx, "refs/ledgerdb/verified", "", charHashA)
			return err
		}},
		{"ListCommitHashes", func(p string) error { _, err := NewStore(p).ListCommitHashes(ctx, ""); return err }},
		{"CommitTxs", func(p string) error { _, err := NewStore(p).CommitTxs(ctx, charHashA); return err }},
		{"commitTxsForRoot(state)", func(p string) error {
			_, err := NewStore(p).commitTxsForRoot(ctx, charHashA, domain.StateRoot)
			return err
		}},
		{"StateTxsSince", func(p string) error {
			_, err := NewStore(p).StateTxsSince(ctx, indexapp.State{}, indexapp.BatchLimits{}, func(indexapp.StateBatch) error { return nil })
			return err
		}},
		{"ResolveRefHash", func(p string) error { _, err := NewStore(p).ResolveRefHash(ctx, "HEAD"); return err }},
		{"CommitsInRange", func(p string) error { _, err := NewStore(p).CommitsInRange(ctx, "", charHashA); return err }},
		{"CollectCommitTxs", func(p string) error { _, err := NewStore(p).CollectCommitTxs(ctx, charHashA); return err }},
		{"AheadBehind", func(p string) error {
			_, _, err := NewStore(p).AheadBehind(ctx, "refs/heads/main", "refs/remotes/origin/main")
			return err
		}},
		{"DetectStreamFormat", func(p string) error { _, err := testRuntime.DetectStreamFormat(ctx, p); return err }},
		{"Inspector.DetectFormat", func(p string) error { _, err := testRuntime.NewInspector(p).DetectFormat(ctx); return err }},
		{"Inspector.CommitsBehind", func(p string) error {
			_, err := testRuntime.NewInspector(p).CommitsBehind(ctx, charHashA, charHashB, 10)
			return err
		}},
	}
}

// charGitDirCalls are the calls that resolve the git directory themselves,
// without a go-git handle: maintenance, the doctor's inspection and
// ReadMainHead. Each binds a maintainer, or an inspector, of testRuntime to
// the path it is given. The Maintainer methods that run git check the
// directory before they look for the program.
func charGitDirCalls() []charCall {
	ctx := context.Background()
	return []charCall{
		{"ReadMainHead", func(p string) error { _, err := ReadMainHead(p); return err }},
		{"Maintainer.LockExclusive", func(p string) error {
			_, err := testRuntime.NewMaintainer(p).LockExclusive(ctx, time.Millisecond)
			return err
		}},
		{"Maintainer.ObjectStats", func(p string) error { _, err := testRuntime.NewMaintainer(p).ObjectStats(ctx); return err }},
		{"Maintainer.PackRefs", func(p string) error { return testRuntime.NewMaintainer(p).PackRefs(ctx) }},
		{"Maintainer.ExpireReflogs", func(p string) error { return testRuntime.NewMaintainer(p).ExpireReflogs(ctx, "90.days.ago") }},
		{"Maintainer.PruneLoose", func(p string) error { return testRuntime.NewMaintainer(p).PruneLoose(ctx, "2.weeks.ago") }},
		{"Maintainer.CheckConnectivity", func(p string) error { _, err := testRuntime.NewMaintainer(p).CheckConnectivity(ctx); return err }},
		{"Maintainer.RemoveOrphanPacks", func(p string) error {
			_, err := testRuntime.NewMaintainer(p).RemoveOrphanPacks(ctx, time.Hour)
			return err
		}},
		{"Maintainer.ReadRecord", func(p string) error { _, _, err := testRuntime.NewMaintainer(p).ReadRecord(ctx); return err }},
		{"Maintainer.WriteRecord", func(p string) error { return testRuntime.NewMaintainer(p).WriteRecord(ctx, domain.MaintenanceRecord{}) }},
		{"Inspector.Inspect", func(p string) error { _, err := testRuntime.NewInspector(p).Inspect(ctx); return err }},
		{"Inspector.Remote", func(p string) error { _, err := testRuntime.NewInspector(p).Remote(ctx, ""); return err }},
	}
}

// TestCharacterizationMissingRepositoryErrors pins what every entry point
// answers for a path that is not a repository, be it a directory that does
// not exist or an empty one, and that none of them leaves anything there.
//
// There are two answers, and the difference is pinned as it is:
//
//   - the store, format detection and the doctor's history walks say
//     "open git repo: repository does not exist", which matches
//     git.ErrRepositoryNotExists (the manifest resolution behind LoadManifest
//     and ResolveManifest tests for it to fall back to the defaults outside a
//     repository);
//   - maintenance, the doctor's inspection and ReadMainHead say
//     "<path> is not a git repository", which matches nothing.
//
// The first text comes from the handle cache and from the handles the network
// operations open themselves: moving the cache into an explicit value must
// not double the prefix (it once read "open git repo: open git repo: ...")
// nor lose the sentinel.
func TestCharacterizationMissingRepositoryErrors(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	missing := filepath.Join(root, "missing")
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{missing, empty} {
		for _, c := range charStoreCalls() {
			err := c.call(path)
			if err == nil || err.Error() != "open git repo: repository does not exist" || !errors.Is(err, git.ErrRepositoryNotExists) {
				t.Errorf("%s(%s): %v; want \"open git repo: repository does not exist\" wrapping git.ErrRepositoryNotExists", c.name, filepath.Base(path), err)
			}
		}
		for _, c := range charGitDirCalls() {
			err := c.call(path)
			if err == nil || err.Error() != path+" is not a git repository" || errors.Is(err, git.ErrRepositoryNotExists) {
				t.Errorf("%s(%s): %v; want \"<path> is not a git repository\", not git.ErrRepositoryNotExists", c.name, filepath.Base(path), err)
			}
		}
	}
	gittest.EqualStrings(t, "directory the calls ran on", charListing(t, root), []string{"empty/"})

	// Two calls answer without looking for a repository at all.
	store := NewStore(missing)
	if size, err := store.RepoDiskBytes(context.Background()); err != nil || size != 0 {
		t.Errorf("RepoDiskBytes of a missing path = %d, %v; want 0 and no error", size, err)
	}
	if err := store.SetRemote(context.Background(), "origin", "  "); err != nil {
		t.Errorf("SetRemote with an empty URL on a missing path: %v; want nothing done and no error", err)
	}

	// An empty path is refused by name. The calls that are left out resolve
	// it to the working directory instead (see the truncate test below).
	for _, c := range charStoreCalls() {
		switch c.name {
		case "PutTx", "RunGC", "Fetch", "Push", "Sync":
			continue
		}
		if err := c.call(""); err == nil || err.Error() != "open git repo: empty path" || errors.Is(err, git.ErrRepositoryNotExists) {
			t.Errorf("%s(\"\"): %v; want \"open git repo: empty path\"", c.name, err)
		}
	}
	for _, c := range charGitDirCalls() {
		if err := c.call("  "); err == nil || err.Error() != "repository path is required" {
			t.Errorf("%s(\"  \"): %v; want \"repository path is required\"", c.name, err)
		}
	}
}

// TestCharacterizationTruncateOutsideRepository pins what Truncate does to a
// path that is not a repository: it fails, and it leaves nothing behind.
// Truncate used to take the repository lock before it checked that there was
// a repository (writes and gc check first), so it created ledgerdb.lock in
// a directory that is not one, and with an empty path in the working
// directory of the process; the two listings below pinned that file, and
// now pin that there is none.
//
// The errors are pinned, as they were: a directory that is not a repository
// gives the store's "repository does not exist", a path that does not exist
// an error about the lock file that wraps os.ErrNotExist, and a repository
// without commits "read main ref: reference not found".
func TestCharacterizationTruncateOutsideRepository(t *testing.T) {
	ctx := context.Background()
	plan, unbound := truncateapp.TruncatePlan{}, ""

	notARepository := t.TempDir()
	_, err := NewStore(notARepository).Truncate(ctx, plan, unbound)
	if err == nil || err.Error() != "open git repo: repository does not exist" || !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("Truncate of a directory that is not a repository: %v", err)
	}
	gittest.EqualStrings(t, "directory that is not a repository, after Truncate", charListing(t, notARepository), nil)

	missing := filepath.Join(t.TempDir(), "missing")
	_, err = NewStore(missing).Truncate(ctx, plan, unbound)
	if !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "open repository lock: ") || errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("Truncate of a missing path: %v", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Truncate created the missing path: %v", err)
	}

	workDir := t.TempDir()
	t.Chdir(workDir)
	_, err = NewStore("").Truncate(ctx, plan, unbound)
	if err == nil || err.Error() != "open git repo: empty path" {
		t.Fatalf("Truncate of an empty path: %v", err)
	}
	gittest.EqualStrings(t, "working directory after Truncate of an empty path", charListing(t, workDir), nil)

	emptyRepo := gittest.NewBareRepo(t)
	_, err = NewStore(emptyRepo).Truncate(ctx, plan, unbound)
	if err == nil || err.Error() != "read main ref: reference not found" || !errors.Is(err, plumbing.ErrReferenceNotFound) {
		t.Fatalf("Truncate of a repository without commits: %v", err)
	}
	gittest.EqualStrings(t, "refs of a repository without commits, after Truncate", charRefs(t, emptyRepo), []string{"HEAD -> refs/heads/master"})
}

// TestCharacterizationMissingDocumentErrors pins how the store answers for
// what is not there, in a repository without commits and in one that has
// other documents: the head hash of a missing stream is "" without error,
// reading it is domain.ErrDocNotFound itself (not wrapped), listing is empty,
// and each lookup of an object or a commit that does not exist has its own
// sentinel and text.
//
// Callers tell "no such document" from a failure by these: the put service
// creates the document on an empty head hash, and the CLI maps
// domain.ErrDocNotFound to an exit code of its own. A refactor must not wrap,
// reword or swap them.
func TestCharacterizationMissingDocumentErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const absent = "documents/users/DOC_absent"
	visitNothing := func(chain.TxBlob) (bool, error) { return false, nil }

	check := func(t *testing.T, store *Store) {
		t.Helper()
		if head, _, err := store.LoadStreamHead(ctx, absent); err != nil || head != "" {
			t.Errorf("LoadStreamHead = %q, %v; want \"\" and no error", head, err)
		}
		if blob, err := store.LoadHeadTx(ctx, absent); err != domain.ErrDocNotFound || blob.Path != "" || blob.Bytes != nil {
			t.Errorf("LoadHeadTx = %+v, %v; want domain.ErrDocNotFound itself", blob, err)
		}
		if blobs, err := store.LoadStreamTxs(ctx, absent); err != domain.ErrDocNotFound || blobs != nil {
			t.Errorf("LoadStreamTxs = %v, %v; want domain.ErrDocNotFound itself", blobs, err)
		}
		if err := store.WalkStreamTxs(ctx, absent, chain.WalkOptions{}, visitNothing); err != domain.ErrDocNotFound {
			t.Errorf("WalkStreamTxs: %v; want domain.ErrDocNotFound itself", err)
		}
	}

	t.Run("repository without commits", func(t *testing.T) {
		t.Parallel()
		store, repo := charRepoWithDocs(t, testRuntime)
		check(t, store)
		if streams, err := store.ListDocStreams(ctx); err != nil || streams != nil {
			t.Errorf("ListDocStreams = %v, %v; want nil", streams, err)
		}
		if commits, err := store.ListCommitHashes(ctx, charHashA); err != nil || commits != nil {
			t.Errorf("ListCommitHashes since an unknown commit = %v, %v; want nil: there is no history to look in", commits, err)
		}
		if head, err := ReadMainHead(repo); err != nil || head != "" {
			t.Errorf("ReadMainHead = %q, %v", head, err)
		}
		if ahead, behind, err := store.AheadBehind(ctx, "refs/heads/main", "refs/remotes/origin/main"); err != nil || ahead != 0 || behind != 0 {
			t.Errorf("AheadBehind of missing refs = %d, %d, %v; want zeros and no error", ahead, behind, err)
		}
		_, err := store.ResolveRefHash(ctx, "HEAD")
		if err == nil || err.Error() != "resolve HEAD: reference not found" || !errors.Is(err, plumbing.ErrReferenceNotFound) {
			t.Errorf("ResolveRefHash(HEAD): %v", err)
		}
		_, err = store.StateTxsSince(ctx, indexapp.State{}, indexapp.BatchLimits{}, func(indexapp.StateBatch) error {
			t.Error("StateTxsSince called back for a repository without commits")
			return nil
		})
		if err != nil {
			t.Errorf("StateTxsSince: %v; want no error and no batch", err)
		}
	})

	t.Run("repository with other documents", func(t *testing.T) {
		t.Parallel()
		store, repo := charRepoWithDocs(t, testRuntime, "a")
		main := charReadMain(t, repo)
		check(t, store)

		if err := store.WalkStreamTxs(ctx, absent, chain.WalkOptions{From: "../escape"}, visitNothing); err == nil || err.Error() != `invalid walk start "../escape"` {
			t.Errorf("WalkStreamTxs from a name with a slash: %v", err)
		}
		if _, err := store.ReadBlob(ctx, "not-a-hash"); err != inspectapp.ErrInvalidHash {
			t.Errorf("ReadBlob of a malformed id: %v; want inspect.ErrInvalidHash itself", err)
		}
		// An id that names nothing, and ids that name a commit and a tree:
		// only blobs are found.
		for _, id := range []string{charHashA, main.hash.String(), main.commit.TreeHash.String()} {
			if data, err := store.ReadBlob(ctx, id); err != inspectapp.ErrBlobNotFound || data != nil {
				t.Errorf("ReadBlob(%s) = %q, %v; want inspect.ErrBlobNotFound itself", id, data, err)
			}
		}
		if _, err := store.ListCommitHashes(ctx, charHashA); err != indexapp.ErrCommitNotFound {
			t.Errorf("ListCommitHashes since an unknown commit: %v; want index.ErrCommitNotFound itself", err)
		}
		_, err := store.ResolveRefHash(ctx, "no-such-branch")
		if err == nil || err.Error() != "resolve no-such-branch: reference not found" || !errors.Is(err, plumbing.ErrReferenceNotFound) {
			t.Errorf("ResolveRefHash of an unknown name: %v", err)
		}
		for name, call := range map[string]func() error{
			"CommitTxs":               func() error { _, err := store.CommitTxs(ctx, charHashA); return err },
			"commitTxsForRoot(state)": func() error { _, err := store.commitTxsForRoot(ctx, charHashA, domain.StateRoot); return err },
			"CollectCommitTxs":        func() error { _, err := store.CollectCommitTxs(ctx, charHashA); return err },
		} {
			if err := call(); err == nil || err.Error() != "read commit: object not found" || !errors.Is(err, plumbing.ErrObjectNotFound) {
				t.Errorf("%s of an unknown commit: %v", name, err)
			}
		}
		for from, want := range map[string]string{"": "read to commit: object not found", charHashB: "read from commit: object not found"} {
			if _, err := store.CommitsInRange(ctx, from, charHashA); err == nil || err.Error() != want || !errors.Is(err, plumbing.ErrObjectNotFound) {
				t.Errorf("CommitsInRange(%q, unknown): %v; want %q", from, err, want)
			}
		}
		_, err = store.ScanStreams(ctx, integrityapp.ScanOptions{Since: charHashA}, func(integrityapp.StreamData) error { return nil })
		if !errors.Is(err, integrityapp.ErrBaseCommitNotFound) || err.Error() != "base commit not found: "+charHashA+": object not found" {
			t.Errorf("ScanStreams since an unknown commit: %v", err)
		}
	})
}

// TestCharacterizationDanglingStreamHead pins how a stream whose HEAD file
// is damaged reads, which differs from one function to the next (pinned as
// found; integrity verification is what reports such a stream):
//
//   - HEAD names a file that is not there: LoadStreamHead and WalkStreamTxs
//     fail with "stream tx missing at <path>", while LoadHeadTx says
//     domain.ErrDocNotFound, as if there were no document (by its text and
//     to errors.Is; the error is of the class errHeadTxMissing).
//   - HEAD is empty: LoadStreamHead returns "" (no document yet), LoadHeadTx
//     and WalkStreamTxs say domain.ErrDocNotFound; a write then proceeds as for
//     a new stream.
//
// Both are on the read path every command uses.
func TestCharacterizationDanglingStreamHead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime)
	const dangling, blank = "documents/users/DOC_dangling", "documents/users/DOC_blank"
	commitFiles(t, repo, map[string][]byte{
		dangling + "/HEAD":          []byte("tx/9_put.txpb\n"),
		dangling + "/tx/1_put.txpb": []byte("an older tx"),
		blank + "/HEAD":             []byte(" \n"),
		blank + "/tx/1_put.txpb":    []byte("a tx HEAD does not name"),
	})
	visitNothing := func(chain.TxBlob) (bool, error) { return false, nil }
	const missing = "stream tx missing at " + dangling + "/tx/9_put.txpb"

	if head, _, err := store.LoadStreamHead(ctx, dangling); head != "" || err == nil || err.Error() != missing {
		t.Errorf("LoadStreamHead of a dangling HEAD = %q, %v; want the error %q", head, err, missing)
	}
	if err := store.WalkStreamTxs(ctx, dangling, chain.WalkOptions{}, visitNothing); err == nil || err.Error() != missing {
		t.Errorf("WalkStreamTxs of a dangling HEAD: %v; want the error %q", err, missing)
	}
	if _, err := store.LoadHeadTx(ctx, dangling); !errors.Is(err, domain.ErrDocNotFound) || err.Error() != domain.ErrDocNotFound.Error() || !errors.Is(err, errHeadTxMissing) {
		t.Errorf("LoadHeadTx of a dangling HEAD: %v; want the text and the match of domain.ErrDocNotFound, in the class of a missing head tx", err)
	}
	// The files of tx/ are still listed, whatever HEAD says.
	if blobs, err := store.LoadStreamTxs(ctx, dangling); err != nil || len(blobs) != 1 || blobs[0].Path != dangling+"/tx/1_put.txpb" {
		t.Errorf("LoadStreamTxs of a dangling HEAD = %+v, %v", blobs, err)
	}

	if head, _, err := store.LoadStreamHead(ctx, blank); head != "" || err != nil {
		t.Errorf("LoadStreamHead of an empty HEAD = %q, %v; want \"\" and no error", head, err)
	}
	if _, err := store.LoadHeadTx(ctx, blank); err != domain.ErrDocNotFound {
		t.Errorf("LoadHeadTx of an empty HEAD: %v; want domain.ErrDocNotFound itself", err)
	}
	if err := store.WalkStreamTxs(ctx, blank, chain.WalkOptions{}, visitNothing); err != domain.ErrDocNotFound {
		t.Errorf("WalkStreamTxs of an empty HEAD: %v; want domain.ErrDocNotFound itself", err)
	}
}

// TestCharacterizationTornMainRef pins how the repository reads when
// refs/heads/main is damaged, as a crash of an old release could leave it.
//
//   - An empty file: writes refuse with a message that says how to recover,
//     but reads take the ref for absent. Looks like a bug, pinned: the
//     repository reads as empty (no head, no document, no stream) without
//     any error, so a `get` says "document not found".
//   - A file that holds no object id: ReadMainHead and writes fail and name
//     the ref.
//
// The checks sit in different functions (the write base, the ref reader, go
// git); a refactor of refs must keep both the refusal to write, which
// protects the history, and its text.
func TestCharacterizationTornMainRef(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
	refPath := filepath.Join(repo, "refs", "heads", "main")
	packs := charPacks(t, repo)
	write := func() error {
		tx := putTxDoc("b", 2)
		_, err := store.PutTx(ctx, buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx))
		return err
	}

	if err := os.WriteFile(refPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	const refuse = "refs/heads/main is empty, probably torn by a crash during an earlier write; " +
		"restore it (for example from `git fsck --lost-found`) before writing"
	if err := write(); err == nil || err.Error() != refuse {
		t.Errorf("PutTx over an empty main: %v; want %q", err, refuse)
	}
	if head, err := ReadMainHead(repo); err != nil || head != "" {
		t.Errorf("ReadMainHead of an empty main = %q, %v; want \"\" and no error", head, err)
	}
	if head, _, err := store.LoadStreamHead(ctx, stream); err != nil || head != "" {
		t.Errorf("LoadStreamHead with an empty main = %q, %v; want \"\" and no error", head, err)
	}
	if _, err := store.LoadHeadTx(ctx, stream); err != domain.ErrDocNotFound {
		t.Errorf("LoadHeadTx with an empty main: %v; want domain.ErrDocNotFound itself", err)
	}
	if streams, err := store.ListDocStreams(ctx); err != nil || streams != nil {
		t.Errorf("ListDocStreams with an empty main = %v, %v; want nil", streams, err)
	}
	if status, err := store.LoadStatus(ctx); err != nil || status.HasHead || status.HeadHash != "" {
		t.Errorf("LoadStatus with an empty main = %+v, %v; want no head and no error", status, err)
	}

	if err := os.WriteFile(refPath, []byte("not an object id\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if head, err := ReadMainHead(repo); head != "" || err == nil || err.Error() != "ref refs/heads/main holds an invalid value" {
		t.Errorf("ReadMainHead of a main without an id = %q, %v", head, err)
	}
	if err := write(); err == nil || err.Error() != "read main ref: ref refs/heads/main holds an invalid value" {
		t.Errorf("PutTx over a main without an id: %v", err)
	}

	// Neither refused write left a pack behind, and neither touched the ref.
	if now := charPacks(t, repo); len(now) != len(packs) {
		t.Errorf("refused writes left packs: %d, had %d", len(now), len(packs))
	}
	if got := charReadFile(t, repo, "refs/heads/main"); got != "not an object id\n" {
		t.Errorf("refs/heads/main holds %q after a refused write", got)
	}
}

// TestCharacterizationWriteConflictErrors pins the errors of a write that
// lost: to a change of the document (the stream head is not what the writer
// built on) and to contention on refs/heads/main.
//
//   - A stale parent hash, in a write of the append mode, and a stale
//     expected stream head, in a write of any mode, return
//     domain.ErrHeadChanged itself, "stream head changed".
//   - A ref lock that is never released exhausts the retries and returns an
//     error that matches both domain.ErrHeadChanged and go-git's
//     storage.ErrReferenceHasChanged, with this exact text: existing clients
//     retry on the words "reference has changed concurrently".
//   - A write that lost leaves no pack and moves neither main nor its reflog.
//
// The texts are assembled across the write loop and the ref update; a
// refactor of either changes the chain of wrapped errors.
func TestCharacterizationWriteConflictErrors(t *testing.T) {
	t.Parallel()
	started := time.Now()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
	head, _, err := store.LoadStreamHead(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	main, packs := charReadMain(t, repo).hash, charPacks(t, repo)
	update := func(parent string) chain.TxWrite {
		tx := putTxDoc("a", 2)
		tx.ParentHash = parent
		return buildTxWrite(t, stream, tx)
	}

	// The document exists: a write that starts a new chain has a stale
	// parent.
	if _, err := store.PutTx(ctx, update("")); err != domain.ErrHeadChanged || err.Error() != "stream head changed" {
		t.Errorf("PutTx with a stale parent hash: %v; want domain.ErrHeadChanged itself", err)
	}
	stale := update(head)
	stale.ExpectedStreamHead = chain.ExpectNoStream
	if _, err := store.PutTx(ctx, stale); err != domain.ErrHeadChanged {
		t.Errorf("PutTx expecting no stream: %v; want domain.ErrHeadChanged itself", err)
	}
	stale.ExpectedStreamHead = strings.Repeat("0", 64)
	stale.HistoryMode = domain.HistoryModeAmend
	if _, err := store.PutTx(ctx, stale); err != domain.ErrHeadChanged {
		t.Errorf("PutTx in amend mode with a stale expected head: %v; want domain.ErrHeadChanged itself", err)
	}

	lockPath := filepath.Join(repo, "refs", "heads", "main.lock")
	if err := os.WriteFile(lockPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = store.PutTx(ctx, update(head))
	const locked = "stream head changed: update main ref: reference has changed concurrently: ref is locked by another writer"
	if err == nil || err.Error() != locked || !errors.Is(err, domain.ErrHeadChanged) || !errors.Is(err, storage.ErrReferenceHasChanged) {
		t.Errorf("PutTx while main is locked: %v; want %q", err, locked)
	}
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}

	if now := charPacks(t, repo); len(now) != len(packs) {
		t.Errorf("writes that lost left packs: %d, had %d", len(now), len(packs))
	}
	if got := charReadMain(t, repo).hash; got != main {
		t.Errorf("a write that lost moved main from %s to %s", main, got)
	}
	if moves := charReflog(t, repo, "refs/heads/main", started); len(moves) != 1 {
		t.Errorf("a write that lost wrote to the reflog of main: %+v", moves)
	}
	gittest.EqualStrings(t, "repository directory after the lost writes", charListing(t, repo), charWrittenListing())

	// The same write goes through once nothing is in its way.
	if _, err := store.PutTx(ctx, update(head)); err != nil {
		t.Fatalf("PutTx after the conflicts: %v", err)
	}
}

// TestCharacterizationBusyRepositoryErrors pins the error of an operation
// that could not get the repository lock in time: domain.ErrRepoBusy itself
// for a write, for gc and for the maintenance lock, and a wrapped one, with
// its text, for a maintenance run, which also leaves the previous record
// alone.
//
// The lock timeouts are fields of the runtime that the tests shorten; a
// refactor that moves them again must keep the error and that a write
// refused for this reason has written nothing.
func TestCharacterizationBusyRepositoryErrors(t *testing.T) {
	const busy = "repository is busy (maintenance or another writer holds the lock)"
	if domain.ErrRepoBusy.Error() != busy {
		t.Fatalf("domain.ErrRepoBusy says %q", domain.ErrRepoBusy.Error())
	}
	shortenLockTimeout(t, &testRuntime.writeLockTimeout)
	shortenLockTimeout(t, &testRuntime.gcLockTimeout)
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	maintainer := testRuntime.NewMaintainer(repo)
	packs := charPacks(t, repo)

	exclusive, err := objstore.LockRepoExclusive(ctx, repo, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tx := putTxDoc("b", 2)
	if _, err := store.PutTx(ctx, buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)); err != domain.ErrRepoBusy {
		t.Errorf("PutTx during maintenance: %v; want domain.ErrRepoBusy itself", err)
	}
	if now := charPacks(t, repo); len(now) != len(packs) {
		t.Errorf("a write refused as busy left a pack")
	}
	// Reads do not take the repository lock.
	if streams, err := store.ListDocStreams(ctx); err != nil || len(streams) != 1 {
		t.Errorf("ListDocStreams during maintenance = %v, %v", streams, err)
	}
	if err := exclusive.Unlock(); err != nil {
		t.Fatal(err)
	}

	shared, err := objstore.LockRepoShared(ctx, repo, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	// Without a prune expiry gc asks for the lock before it runs git.
	if err := store.RunGC(ctx, ""); err != domain.ErrRepoBusy {
		t.Errorf("RunGC during a write: %v; want domain.ErrRepoBusy itself", err)
	}
	if _, err := maintainer.LockExclusive(ctx, 20*time.Millisecond); err != domain.ErrRepoBusy {
		t.Errorf("Maintainer.LockExclusive during a write: %v; want domain.ErrRepoBusy itself", err)
	}
	service := maintenanceapp.NewRunService(repo, maintenanceapp.RunPorts{Repo: maintainer, Clock: charTickingClock(time.Second)})
	_, err = service.Run(ctx, maintenanceapp.RunOptions{LockTimeout: 20 * time.Millisecond})
	if !errors.Is(err, domain.ErrRepoBusy) || err.Error() != "lock repository for maintenance: "+busy {
		t.Errorf("maintenance run during a write: %v", err)
	}
	if _, ok, err := maintainer.ReadRecord(ctx); err != nil || ok {
		t.Errorf("a maintenance run that never got the lock wrote a record (%v, %v)", ok, err)
	}
	if err := shared.Unlock(); err != nil {
		t.Fatal(err)
	}
}

// TestCharacterizationWriteWaitsForMaintenance pins the other half of the
// busy error: by default an operation does not give up at once. A write
// waits up to 30 seconds for maintenance to release the repository, and gc
// up to two minutes for the writers; when the lock is released in time the
// write simply goes through.
//
// The two timeouts are fields of the runtime, which the tests that need a
// busy error shorten (shortenLockTimeout): this test and
// TestNewRuntimeBehavesAsThePackageDid are what notice a runtime that leaves
// them at zero, which turns every wait into an immediate "repository is
// busy".
//
// It runs beside other tests: their load can only lengthen the wait it
// checks, and once the lock is free the write has 20 seconds to finish.
func TestCharacterizationWriteWaitsForMaintenance(t *testing.T) {
	t.Parallel()
	if testRuntime.writeLockTimeout != 30*time.Second || testRuntime.gcLockTimeout != 2*time.Minute {
		t.Fatalf("lock timeouts are %v for a write and %v for gc, want 30s and 2m", testRuntime.writeLockTimeout, testRuntime.gcLockTimeout)
	}
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime, "a")
	tx := putTxDoc("b", 2)
	write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)

	maintenance, err := objstore.LockRepoExclusive(ctx, repo, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := store.PutTx(ctx, write)
		done <- err
	}()
	select {
	case err := <-done:
		_ = maintenance.Unlock()
		t.Fatalf("PutTx returned (%v) while maintenance held the repository: it must wait", err)
	case <-time.After(250 * time.Millisecond):
	}
	if err := maintenance.Unlock(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("PutTx after maintenance released the repository: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("PutTx did not finish after maintenance released the repository")
	}
	if got := charHead(t, store, "b"); got != write.TxHash {
		t.Fatalf("head of the document written after the wait = %q, want %q", got, write.TxHash)
	}
}

// TestCharacterizationInvalidOptionErrors pins the errors for options the
// adapter rejects, with the values named in the text, and the one it does not
// reject.
//
//   - An unknown durability fails every write with
//     domain.ErrInvalidDurability, before the repository is looked at; reads
//     through the same store work.
//   - An unknown conflict policy fails a sync with
//     domain.ErrInvalidConflictPolicy, before the repository is looked at.
//   - A name outside refs/ledgerdb/, or an id that is not one, is refused by
//     the ledger refs.
//   - An unknown history mode of a write is not an error: the store writes
//     it as in append mode.
func TestCharacterizationInvalidOptionErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, repo := charRepoWithDocs(t, testRuntime, "a")
	missing := filepath.Join(t.TempDir(), "missing")
	stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "b")
	write := buildTxWrite(t, stream, putTxDoc("b", 2))

	const durability = `invalid durability "Fsync-Always": expected "full", "ordered" or "relaxed"`
	careless := StoreOptions{Durability: "Fsync-Always"}
	for _, path := range []string{repo, missing} {
		if _, err := testRuntime.NewStore(path, careless).PutTx(ctx, write); !errors.Is(err, domain.ErrInvalidDurability) || err.Error() != durability {
			t.Errorf("PutTx with an unknown durability: %v; want %q", err, durability)
		}
	}
	if _, err := domain.ParseDurability("Fsync-Always"); !errors.Is(err, domain.ErrInvalidDurability) || err.Error() != durability {
		t.Errorf("ParseDurability: %v; want %q", err, durability)
	}
	if streams, err := testRuntime.NewStore(repo, careless).ListDocStreams(ctx); err != nil || len(streams) != 1 {
		t.Errorf("ListDocStreams through a store with an unknown durability = %v, %v", streams, err)
	}

	const policy = `invalid conflict policy (use fail, theirs or ours): "mine"`
	for _, path := range []string{repo, missing} {
		if _, err := NewStore(path).Sync(ctx, domain.SyncOptions{OnConflict: "mine"}); !errors.Is(err, domain.ErrInvalidConflictPolicy) || err.Error() != policy {
			t.Errorf("Sync with an unknown conflict policy: %v; want %q", err, policy)
		}
	}

	store := NewStore(repo)
	main := charReadMain(t, repo).hash.String()
	for name, want := range map[string]string{
		"refs/heads/main":             `invalid ledgerdb ref "refs/heads/main"`,
		"refs/ledgerdb/":              `invalid ledgerdb ref "refs/ledgerdb/"`,
		"refs/ledgerdb/../heads/main": `invalid ledgerdb ref "refs/ledgerdb/../heads/main"`,
		"refs/ledgerdb/verified.lock": `invalid ledgerdb ref "refs/ledgerdb/verified.lock"`,
		"refs/ledgerdb/two words":     `invalid ledgerdb ref "refs/ledgerdb/two words"`,
	} {
		if _, err := store.ReadLedgerRef(ctx, name); err == nil || err.Error() != want {
			t.Errorf("ReadLedgerRef(%q): %v; want %q", name, err, want)
		}
		if moved, err := store.UpdateLedgerRef(ctx, name, "", main); moved || err == nil || err.Error() != want {
			t.Errorf("UpdateLedgerRef(%q): %v, %v; want %q", name, moved, err, want)
		}
	}
	if _, err := store.UpdateLedgerRef(ctx, "refs/ledgerdb/verified", "", "HEAD"); err == nil || err.Error() != `invalid commit "HEAD" for refs/ledgerdb/verified` {
		t.Errorf("UpdateLedgerRef to something that is not an id: %v", err)
	}
	if _, err := store.UpdateLedgerRef(ctx, "refs/ledgerdb/verified", "main", main); err == nil || err.Error() != `invalid expected commit "main" for refs/ledgerdb/verified` {
		t.Errorf("UpdateLedgerRef from something that is not an id: %v", err)
	}
	gittest.EqualStrings(t, "refs after the refused updates", charRefs(t, repo), []string{"HEAD -> refs/heads/main", "refs/heads/main " + main})

	lenient := buildTxWrite(t, stream, putTxDoc("b", 7))
	lenient.HistoryMode = "rewrite"
	if _, err := store.PutTx(ctx, lenient); err != nil {
		t.Fatalf("PutTx with an unknown history mode: %v", err)
	}
	if blob, err := store.LoadHeadTx(ctx, stream); err != nil || blob.Path != stream+"/tx/7_put.txpb" {
		t.Errorf("an unknown history mode wrote %q (%v); want the append-mode name tx/7_put.txpb", blob.Path, err)
	}
	if parents := charReadMain(t, repo).commit.ParentHashes; len(parents) != 1 || parents[0].String() != main {
		t.Errorf("an unknown history mode wrote a commit with parents %v; want main, as in append mode", parents)
	}
}

// TestCharacterizationPruneExpiryError pins the error of a gc whose prune
// expiry git cannot read as a date: domain.ErrInvalidPrune, with the value
// and what to write instead. It is found before the lock is asked for.
func TestCharacterizationPruneExpiryError(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	store, _ := charRepoWithDocs(t, rt, "a")
	err := store.RunGC(context.Background(), " next tuesday-ish ")
	const want = `invalid prune expiry "next tuesday-ish": git does not read it as a date (use "now", "never" or a date such as "2.weeks.ago")`
	if !errors.Is(err, domain.ErrInvalidPrune) || err.Error() != want {
		t.Fatalf("RunGC with an unreadable prune expiry: %v; want %q", err, want)
	}
}
