package gitrepo

import (
	"context"
	"errors"
	"path"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// scanAll runs ScanStreams over repo with opts and returns its result and
// every stream it reported, by stream path; an error fails the test.
//
// Time: O(S) | Space: O(S), where S is the size of the streams scanned:
// their trees, their transactions and, with IncludeState, their state.
func scanAll(t *testing.T, store *Store, repo string, opts integrityapp.ScanOptions) (integrityapp.ScanResult, map[string]integrityapp.StreamData) {
	t.Helper()
	got := map[string]integrityapp.StreamData{}
	result, err := store.ScanStreams(context.Background(), repo, opts, func(data integrityapp.StreamData) error {
		got[data.Path] = data
		return nil
	})
	if err != nil {
		t.Fatalf("ScanStreams: %v", err)
	}
	return result, got
}

// mainCommit returns the commit refs/heads/main of repo points to, in hex
// (plumbing.ZeroHash's when there is none), as syncTestMain reads it from
// disk: the scan tests compare it with the commit ScanStreams reports and
// use it as a base.
//
// Time: O(r) | Space: O(1), as for syncTestRef.
func mainCommit(t *testing.T, repo string) string {
	t.Helper()
	return syncTestMain(t, repo).String()
}

// sortedKeys returns the stream paths of a scanAll result, sorted.
//
// Time: O(n·log n) | Space: O(n), where n is len(m).
func sortedKeys(m map[string]integrityapp.StreamData) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// TestScanStreamsReadsEveryStreamInOnePass checks that one ScanStreams pass
// reports what the per-stream reads return: every stream ListDocStreams
// lists, each with its head, all its transactions and, with IncludeState,
// its state entry, under the commit of main; and that without IncludeState
// nothing under state/ is read.
func TestScanStreamsReadsEveryStreamInOnePass(t *testing.T) {
	a := newWalkFixture(t, "a")
	a.state = true
	a.put(`{"v":1}`)
	a.patch(`[{"op":"replace","path":"/v","value":2}]`)
	b := &walkFixture{t: t, ctx: a.ctx, store: a.store, repo: a.repo, docID: "b", stream: domain.StreamPath(domain.StreamLayoutSharded, "users", "b"), state: true, ts: a.ts}
	b.put(`{"v":3}`)

	result, got := scanAll(t, a.store, a.repo, integrityapp.ScanOptions{IncludeState: true})
	if result.Commit != mainCommit(t, a.repo) || result.Since != "" {
		t.Fatalf("unexpected scan result %+v", result)
	}
	listed, err := a.store.ListDocStreams(a.ctx, a.repo)
	if err != nil {
		t.Fatalf("ListDocStreams: %v", err)
	}
	if strings.Join(sortedKeys(got), ",") != strings.Join(listed, ",") {
		t.Fatalf("scan saw %v, ListDocStreams %v", sortedKeys(got), listed)
	}

	for _, f := range []*walkFixture{a, b} {
		data := got[f.stream]
		if data.HeadErr != nil || data.TxsErr != nil || data.StateErr != nil {
			t.Fatalf("%s: unexpected errors %+v", f.stream, data)
		}
		if data.HeadHash != f.head {
			t.Fatalf("%s: head %s, want %s", f.stream, data.HeadHash, f.head)
		}
		txs, err := f.store.LoadStreamTxs(f.ctx, f.repo, f.stream)
		if err != nil || len(txs) != len(data.Txs) {
			t.Fatalf("%s: scan read %d txs, LoadStreamTxs %d (%v)", f.stream, len(data.Txs), len(txs), err)
		}
		stateBlob, err := f.store.LoadHeadTx(f.ctx, f.repo, domain.StatePath(domain.StreamLayoutSharded, "users", f.docID))
		if err != nil || data.State == nil || string(data.State.Bytes) != string(stateBlob.Bytes) || data.State.Path != stateBlob.Path {
			t.Fatalf("%s: state %+v vs %+v (%v)", f.stream, data.State, stateBlob, err)
		}
	}

	// Without IncludeState nothing under state/ is read.
	_, shallow := scanAll(t, a.store, a.repo, integrityapp.ScanOptions{})
	if shallow[a.stream].State != nil {
		t.Fatal("state must not be read without IncludeState")
	}
}

// TestScanStreamsSinceVisitsOnlyChangedStreams checks the incremental scan:
// since a base commit only the streams whose tree changed are visited, none
// when nothing changed, and a change confined to state/ counts only when
// IncludeState asks for the state.
func TestScanStreamsSinceVisitsOnlyChangedStreams(t *testing.T) {
	a := newWalkFixture(t, "a")
	a.state = true
	a.put(`{"v":1}`)
	b := &walkFixture{t: t, ctx: a.ctx, store: a.store, repo: a.repo, docID: "b", stream: domain.StreamPath(domain.StreamLayoutSharded, "users", "b"), state: true, ts: a.ts + 10_000}
	b.put(`{"v":1}`)
	base := mainCommit(t, a.repo)

	if result, got := scanAll(t, a.store, a.repo, integrityapp.ScanOptions{Since: base}); len(got) != 0 || result.Since != base {
		t.Fatalf("nothing changed since the base, got %v (%+v)", sortedKeys(got), result)
	}

	a.patch(`[{"op":"replace","path":"/v","value":2}]`)
	_, got := scanAll(t, a.store, a.repo, integrityapp.ScanOptions{Since: base})
	if strings.Join(sortedKeys(got), ",") != a.stream {
		t.Fatalf("expected only %s, got %v", a.stream, sortedKeys(got))
	}

	// A change confined to state/ (here: b's state rewritten by a write to an
	// unrelated stream) is visible only when state is part of the scan.
	dummy := domain.StreamPath(domain.StreamLayoutSharded, "users", "dummy")
	stale := domain.Transaction{TxID: "01STALE00000000000000000000", Timestamp: 5, Collection: "users", DocID: "b", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"tampered"}`)}
	staleBytes, err := txv3.Encode(stale)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	dummyTx := domain.Transaction{TxID: "01DUMMY00000000000000000000", Timestamp: 6, Collection: "users", DocID: "dummy", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}
	dummyBytes, err := txv3.Encode(dummyTx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	base = mainCommit(t, a.repo)
	if _, err := a.store.PutTx(a.ctx, doc.TxWrite{
		RepoPath: a.repo, StreamPath: dummy, TxBytes: dummyBytes, TxHash: hashBytes(dummyBytes), Tx: dummyTx,
		StatePath: domain.StatePath(domain.StreamLayoutSharded, "users", "b"), StateTxBytes: staleBytes, StateTxHash: hashBytes(staleBytes), StateTx: stale,
	}); err != nil {
		t.Fatalf("PutTx: %v", err)
	}
	_, docsOnly := scanAll(t, a.store, a.repo, integrityapp.ScanOptions{Since: base})
	if strings.Join(sortedKeys(docsOnly), ",") != dummy {
		t.Fatalf("documents-only scan: %v", sortedKeys(docsOnly))
	}
	_, withState := scanAll(t, a.store, a.repo, integrityapp.ScanOptions{Since: base, IncludeState: true})
	want := []string{b.stream, dummy}
	sort.Strings(want)
	if strings.Join(sortedKeys(withState), ",") != strings.Join(want, ",") {
		t.Fatalf("state-aware scan: %v, want %v", sortedKeys(withState), want)
	}
	if got := withState[b.stream].State; got == nil || string(got.Bytes) != string(staleBytes) {
		t.Fatalf("expected the rewritten state, got %+v", got)
	}
}

// TestScanStreamsUnknownBaseAndEmptyRepo checks the edges of ScanStreams: a
// repository without commits reports no stream and no commit, a base that
// names no commit fails with integrity.ErrBaseCommitNotFound, and a ref
// name is accepted as a base.
func TestScanStreamsUnknownBaseAndEmptyRepo(t *testing.T) {
	f := newWalkFixture(t, "a")
	if result, got := scanAll(t, f.store, f.repo, integrityapp.ScanOptions{}); len(got) != 0 || result.Commit != "" {
		t.Fatalf("empty repository: %+v %v", result, got)
	}
	f.put(`{"v":1}`)
	for _, since := range []string{strings.Repeat("ab", 20), "no-such-ref"} {
		_, err := f.store.ScanStreams(f.ctx, f.repo, integrityapp.ScanOptions{Since: since}, func(integrityapp.StreamData) error { return nil })
		if !errors.Is(err, integrityapp.ErrBaseCommitNotFound) {
			t.Fatalf("since %q: expected ErrBaseCommitNotFound, got %v", since, err)
		}
	}
	// A ref name resolves like a commit.
	if _, got := scanAll(t, f.store, f.repo, integrityapp.ScanOptions{Since: "main"}); len(got) != 0 {
		t.Fatalf("since main: %v", sortedKeys(got))
	}
}

// TestScanStreamsReportsDanglingHead checks that a scan reports damaged
// streams in their StreamData instead of failing: a HEAD that names a
// missing tx file sets HeadErr (the tx files are still read), a stream
// without tx/ sets TxsErr to doc.ErrDocNotFound, and a collection named
// DOC_* is not taken for a stream, while the streams inside it are found.
func TestScanStreamsReportsDanglingHead(t *testing.T) {
	f := newWalkFixture(t, "a")
	stream := "documents/users/DOC_" + strings.Repeat("0", 64)
	tx := domain.Transaction{TxID: "01X", Timestamp: 1, Collection: "users", DocID: "a", Op: domain.TxOpPut, Snapshot: []byte(`{}`)}
	data, err := txv3.Encode(tx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	commitFiles(t, f.repo, map[string][]byte{
		stream + "/HEAD":            []byte("tx/2_patch.txpb\n"),
		stream + "/tx/1_put.txpb":   data,
		"documents/c2/DOC_b/HEAD":   []byte("tx/1_put.txpb\n"),
		"documents/DOC_col/x/DOC_c": nil, // collection named DOC_col: still a collection
	})

	_, got := scanAll(t, f.store, f.repo, integrityapp.ScanOptions{})
	broken := got[stream]
	if broken.HeadErr == nil || !strings.Contains(broken.HeadErr.Error(), "stream tx missing") || len(broken.Txs) != 1 {
		t.Fatalf("expected a dangling HEAD error, got %+v", broken)
	}
	if noTx := got["documents/c2/DOC_b"]; !errors.Is(noTx.TxsErr, doc.ErrDocNotFound) {
		t.Fatalf("a stream without tx/ must report it, got %+v", noTx)
	}
	if _, ok := got["documents/DOC_col"]; ok {
		t.Fatal("a collection named DOC_* must not be read as a stream")
	}
	if _, ok := got["documents/DOC_col/x/DOC_c"]; !ok {
		t.Fatalf("streams inside it must be found, got %v", sortedKeys(got))
	}
}

// commitFiles points main at a new root commit holding exactly files (a nil
// content creates an empty directory). It builds trees with go-git
// primitives so tests can describe states PutTx never writes. The objects go
// through the runtime's cached handle, the commit is by test@local at
// 1970-01-01T00:00:01Z with the message "test", and main moves through
// go-git without a reflog line, so the history it had is no longer reachable
// from main. Any error fails the test. commitFormatTestFiles is the same for
// any ref, with string contents and another commit.
//
// Time: O(n·d + F) | Space: O(n·d + F), where n is len(files), d the depth
// of the deepest path and F the total size of the contents.
func commitFiles(t testing.TB, repoPath string, files map[string][]byte) {
	t.Helper()
	repo, release, err := testRuntime.acquireRepo(repoPath)
	if err != nil {
		t.Fatalf("acquireRepo: %v", err)
	}
	defer release()

	root := buildTestTree(t, repo.Storer, files, "")
	sig := object.Signature{Name: "test", Email: "test@local", When: time.Unix(1, 0).UTC()}
	commit := &object.Commit{Author: sig, Committer: sig, Message: "test", TreeHash: root}
	obj := repo.Storer.NewEncodedObject()
	if err := commit.Encode(obj); err != nil {
		t.Fatalf("encode commit: %v", err)
	}
	hash, err := repo.Storer.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store commit: %v", err)
	}
	if err := repo.Storer.SetReference(plumbing.NewHashReference(plumbing.ReferenceName(mainRefName), hash)); err != nil {
		t.Fatalf("set main: %v", err)
	}
}

// buildTestTree stores in s the tree of the files whose path starts with
// prefix ("" for the root, otherwise a directory path ending in "/"), with
// every blob and subtree it needs, and returns its id. files maps full slash
// paths to contents; a nil content makes an empty directory instead of a
// file. Entries are files (0100644) and directories (040000), sorted as git
// sorts them, so equal files give equal ids. Requires: a path with nil
// content is no directory of another path. Any error fails the test.
//
// Time: O(n·d + F) | Space: O(n·d + F), where n is the number of files below
// prefix, d the depth of the deepest path and F the total size of their
// contents.
func buildTestTree(t testing.TB, s storer.EncodedObjectStorer, files map[string][]byte, prefix string) plumbing.Hash {
	t.Helper()
	children := map[string]map[string][]byte{}
	var entries []object.TreeEntry
	for name, content := range files {
		rel := strings.TrimPrefix(name, prefix)
		head, _, nested := strings.Cut(rel, "/")
		if nested {
			if children[head] == nil {
				children[head] = map[string][]byte{}
			}
			children[head][name] = content
			continue
		}
		if content == nil {
			children[head] = map[string][]byte{}
			continue
		}
		blob := s.NewEncodedObject()
		blob.SetType(plumbing.BlobObject)
		w, err := blob.Writer()
		if err != nil {
			t.Fatalf("blob writer: %v", err)
		}
		if _, err := w.Write(content); err != nil {
			t.Fatalf("write blob: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close blob: %v", err)
		}
		hash, err := s.SetEncodedObject(blob)
		if err != nil {
			t.Fatalf("store blob: %v", err)
		}
		entries = append(entries, object.TreeEntry{Name: head, Mode: filemode.Regular, Hash: hash})
	}
	for name, nested := range children {
		entries = append(entries, object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: buildTestTree(t, s, nested, path.Join(prefix, name)+"/")})
	}
	sort.Sort(object.TreeEntrySorter(entries))
	tree := &object.Tree{Entries: entries}
	obj := s.NewEncodedObject()
	if err := tree.Encode(obj); err != nil {
		t.Fatalf("encode tree: %v", err)
	}
	hash, err := s.SetEncodedObject(obj)
	if err != nil {
		t.Fatalf("store tree: %v", err)
	}
	return hash
}

// TestLedgerRefCompareAndSwap checks the refs integrity verification keeps
// under refs/ledgerdb/: an absent ref reads "", UpdateLedgerRef creates a ref
// only when it is expected absent and moves it only from the expected commit
// (a stale expectation returns false, not an error), and a name outside
// refs/ledgerdb/ or a commit that is not an id is refused.
func TestLedgerRefCompareAndSwap(t *testing.T) {
	f := newWalkFixture(t, "a")
	f.put(`{"v":1}`)
	c1 := mainCommit(t, f.repo)
	f.patch(`[{"op":"replace","path":"/v","value":2}]`)
	c2 := mainCommit(t, f.repo)
	const ref = "refs/ledgerdb/verified"

	if got, err := f.store.ReadLedgerRef(f.ctx, f.repo, ref); err != nil || got != "" {
		t.Fatalf("absent ref: %q %v", got, err)
	}
	if ok, err := f.store.UpdateLedgerRef(f.ctx, f.repo, ref, "", c1); err != nil || !ok {
		t.Fatalf("create: %v %v", ok, err)
	}
	if got, err := f.store.ReadLedgerRef(f.ctx, f.repo, ref); err != nil || got != c1 {
		t.Fatalf("after create: %q %v", got, err)
	}
	// A stale expectation loses the race without failing.
	if ok, err := f.store.UpdateLedgerRef(f.ctx, f.repo, ref, "", c2); err != nil || ok {
		t.Fatalf("create-only on an existing ref must not move it: %v %v", ok, err)
	}
	if ok, err := f.store.UpdateLedgerRef(f.ctx, f.repo, ref, c1, c2); err != nil || !ok {
		t.Fatalf("advance: %v %v", ok, err)
	}
	if got, _ := f.store.ReadLedgerRef(f.ctx, f.repo, ref); got != c2 {
		t.Fatalf("after advance: %q", got)
	}

	for _, bad := range []string{"refs/heads/main", "refs/ledgerdb/", "refs/ledgerdb/../heads/main", "refs/ledgerdb/x.lock"} {
		if _, err := f.store.ReadLedgerRef(f.ctx, f.repo, bad); err == nil {
			t.Fatalf("ref %q must be rejected", bad)
		}
		if _, err := f.store.UpdateLedgerRef(f.ctx, f.repo, bad, "", c1); err == nil {
			t.Fatalf("ref %q must be rejected", bad)
		}
	}
	if _, err := f.store.UpdateLedgerRef(f.ctx, f.repo, ref, c2, "not-a-hash"); err == nil {
		t.Fatal("an invalid commit must be rejected")
	}
}
