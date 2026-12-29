// Package integrity_test runs VerifyService against real repositories,
// written by the production services of internal/app/doc and
// internal/app/maintenance through the git adapter, internal/infra/gitrepo,
// so that verify is checked against every shape of history LedgerDB writes
// (patches, deletes, re-creations, snapshots) and the state entries beside
// it. It cannot be a test of package integrity: gitrepo imports integrity,
// whose Store port it implements, so a test inside integrity that imported
// it would close an import cycle.
package integrity_test

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// layout is the stream layout of the ledgers newLedger makes: their
// services write and streamOf names the streams in it. newLedgerIn makes a
// ledger in another layout or history mode.
const layout = domain.StreamLayoutSharded

// ledger drives the production services against a real repository, in its
// layout and history mode (sharded and append unless newLedgerIn was told
// otherwise), failing its test on the first error: every service it builds
// is given that layout and mode and hands the mode to the store in its
// writes, and the store and every service are bound to repoPath, as a
// composition root binds them.
// It belongs to the test that made it and is used from that test's goroutine
// only.
type ledger struct {
	t        *testing.T
	ctx      context.Context
	repoPath string
	store    *gitrepo.Store
	layout   domain.StreamLayout
	mode     domain.HistoryMode
}

// gitRuntime is the git runtime of the test process: every ledger's store
// shares its repository handles, as the stores of one process share one
// runtime in production. Sharing it is the point, so it stays at package
// level; the Windows-only init of idle_close_windows_test.go configures it
// before any test runs, and nothing changes it afterwards. Its methods may
// be called from any goroutine, and each test works on a repository of its
// own.
var gitRuntime = gitrepo.NewRuntime()

// newLedger initialises an empty repository in a new temporary directory
// and returns a ledger over it, in the sharded layout and the append mode,
// with a store of gitRuntime bound to it; it fails the test when the
// repository cannot be created. t.TempDir is absolute and clean, the form a
// driver resolves a repository path to.
//
// Time: O(1), one repository initialised | Space: O(1).
func newLedger(t *testing.T) *ledger {
	t.Helper()
	return newLedgerIn(t, layout, domain.HistoryModeAppend)
}

// newLedgerIn is newLedger for a repository in the given layout and history
// mode: every service the ledger builds writes in them.
//
// Time: O(1), one repository initialised | Space: O(1).
func newLedgerIn(t *testing.T, layout domain.StreamLayout, mode domain.HistoryMode) *ledger {
	t.Helper()
	repoPath := t.TempDir()
	store := gitRuntime.NewStore(repoPath, gitrepo.StoreOptions{})
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return &ledger{t: t, ctx: context.Background(), repoPath: repoPath, store: store, layout: layout, mode: mode}
}

// put writes payload as document docID of collection "items" through
// PutService.
//
// Time: O(d·log d), plus the store's calls | Space: O(d), where d is the
// size of payload (canonical JSON sorts the members of every object).
func (l *ledger) put(docID, payload string) {
	l.t.Helper()
	svc := docapp.NewPutService(l.repoPath, docapp.Ports{Read: l.store, Write: l.store}, chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{},
		Encoder:       txv3.Encoder{},
		Hasher:        hash.SHA256{},
		Clock:         platform.RealClock{},
		IDs:           ident.NewULIDGenerator(),
	}, l.layout, l.mode, docapp.Options{})
	if _, err := svc.Put(l.ctx, "items", docID, []byte(payload)); err != nil {
		l.t.Fatalf("put %s: %v", docID, err)
	}
}

// patch applies the JSON patch ops to document docID through PatchService.
//
// Time: O(m·log m), plus the store's calls | Space: O(m), where m is the
// size of the document and of ops (the state entry answers the current
// document).
func (l *ledger) patch(docID, ops string) {
	l.t.Helper()
	svc := docapp.NewPatchService(l.repoPath, docapp.Ports{Read: l.store, Write: l.store}, chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{},
		Encoder:       txv3.Encoder{},
		Decoder:       txv3.Decoder{},
		Patcher:       jsonpatch.Patcher{},
		Hasher:        hash.SHA256{},
		Clock:         platform.RealClock{},
		IDs:           ident.NewULIDGenerator(),
	}, l.layout, l.mode, docapp.Options{})
	if _, err := svc.Patch(l.ctx, "items", docID, []byte(ops)); err != nil {
		l.t.Fatalf("patch %s: %v", docID, err)
	}
}

// del deletes document docID through DeleteService.
//
// Time: O(h), plus the store's calls | Space: O(h), where h is the size of
// the head transaction.
func (l *ledger) del(docID string) {
	l.t.Helper()
	svc := docapp.NewDeleteService(l.repoPath, docapp.Ports{Read: l.store, Write: l.store}, chain.Codecs{
		Encoder: txv3.Encoder{},
		Decoder: txv3.Decoder{},
		Hasher:  hash.SHA256{},
		Clock:   platform.RealClock{},
		IDs:     ident.NewULIDGenerator(),
	}, l.layout, l.mode)
	if _, err := svc.Delete(l.ctx, "items", docID); err != nil {
		l.t.Fatalf("delete %s: %v", docID, err)
	}
}

// snapshot runs SnapshotService over the whole repository with the given
// threshold and returns its result.
//
// Time: O(S + Σ(b + k·d)), plus one write per snapshot | Space: O(S + b +
// d), where S is the number of streams and, for one stream, b is the size
// of its transactions, k their number and d the size of its document.
func (l *ledger) snapshot(threshold int) maintenanceapp.SnapshotResult {
	l.t.Helper()
	svc := maintenanceapp.NewSnapshotService(l.repoPath, maintenanceapp.SnapshotPorts{Streams: l.store, Read: l.store, Write: l.store}, chain.Codecs{
		Canonicalizer: canonicaljson.Canonicalizer{},
		Encoder:       txv3.Encoder{},
		Decoder:       txv3.Decoder{},
		Patcher:       jsonpatch.Patcher{},
		Hasher:        hash.SHA256{},
		Clock:         platform.RealClock{},
		IDs:           ident.NewULIDGenerator(),
	}, l.mode)
	result, err := svc.Snapshot(l.ctx, maintenanceapp.SnapshotOptions{Threshold: threshold})
	if err != nil {
		l.t.Fatalf("snapshot: %v", err)
	}
	return result
}

// verify runs VerifyService over the repository with opts and returns its
// result, over the git adapter's store, which scans and keeps the verified
// refs.
//
// Time: O(R + Σ(b + k·d) + S·log S) | Space: O(S + I + w·B), with R, S, b,
// k, d, I, w and B as in VerifyService.Verify.
func (l *ledger) verify(opts integrityapp.VerifyOptions) integrityapp.VerifyResult {
	l.t.Helper()
	svc := integrityapp.NewVerifyService(l.repoPath, l.store, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})
	result, err := svc.Verify(l.ctx, opts)
	if err != nil {
		l.t.Fatalf("verify %+v: %v", opts, err)
	}
	return result
}

// streamOf returns the path of the stream of document docID of "items", in
// layout.
func streamOf(docID string) string {
	return domain.StreamPath(layout, "items", docID)
}

// TestDeepVerifyAcceptsEverythingTheServicesWrite checks that a shallow and
// a deep verify find no issue in a repository written only by the
// services: payloads whose canonical form differs from what a JSON patch
// produces, patches, a delete, a snapshot, a write after the snapshot and a
// document re-created after its delete. It also checks that a default
// verify is a full one and writes no ref. A false issue here would make
// every restore of a sound backup fail.
func TestDeepVerifyAcceptsEverythingTheServicesWrite(t *testing.T) {
	l := newLedger(t)
	// Payloads whose canonical form differs from what JSON patches produce.
	l.put("a", `{"text":"café ☕","price":1.50,"big":9007199254740993,"nested":{"z":1,"a":[1,2,{"k":"v"}]}}`)
	l.patch("a", `[{"op":"replace","path":"/price","value":2.0},{"op":"add","path":"/nested/new","value":{"y":1e2}},{"op":"remove","path":"/text"}]`)
	l.patch("a", `[{"op":"add","path":"/nested/a/-","value":-0.0}]`)
	l.put("b", `{"x":1}`)
	l.del("b")
	l.put("c", `{"n":0}`)
	for i := 0; i < 5; i++ {
		l.patch("c", `[{"op":"add","path":"/n","value":1}]`)
	}
	if got := l.snapshot(3); got.Snapshotted != 1 {
		t.Fatalf("expected one snapshot, got %+v", got)
	}
	l.patch("c", `[{"op":"add","path":"/after","value":true}]`)
	l.put("d", `{"v":1}`)
	l.del("d")
	l.put("d", `{"v":2}`) // re-created after a delete

	for _, deep := range []bool{false, true} {
		result := l.verify(integrityapp.VerifyOptions{Deep: deep, Workers: 3})
		if result.Streams != 4 || result.Valid != 4 || len(result.Issues) != 0 {
			t.Fatalf("deep=%v: expected 4 valid streams, got %+v", deep, result)
		}
		if result.Mode != integrityapp.ModeFull || result.RefUpdated {
			t.Fatalf("deep=%v: a default verify must be a read-only full verify: %+v", deep, result)
		}
	}
	if ref, err := l.store.ReadLedgerRef(l.ctx, integrityapp.VerifiedRef); err != nil || ref != "" {
		t.Fatalf("a full verify must not write refs: %q %v", ref, err)
	}
}

// TestDeepVerifyDetectsStateThatDiffersFromTheStream checks that a write
// whose state entry disagrees with its stream is reported as a
// state_mismatch of that stream by a deep verify, and ignored by a shallow
// one, which does not read state.
func TestDeepVerifyDetectsStateThatDiffersFromTheStream(t *testing.T) {
	l := newLedger(t)
	l.put("a", `{"v":1}`)
	l.put("b", `{"v":1}`)
	head, err := l.store.LoadStreamHead(l.ctx, streamOf("a"))
	if err != nil {
		t.Fatalf("head: %v", err)
	}

	// A write whose state entry disagrees with its stream tx.
	streamTx := domain.Transaction{TxID: "01TAMPER000000000000000000", Timestamp: 1_900_000_000_000_000_000, Collection: "items", DocID: "a",
		Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/v","value":2}]`), ParentHash: head}
	stateTx := domain.Transaction{TxID: streamTx.TxID, Timestamp: streamTx.Timestamp, Collection: "items", DocID: "a",
		Op: domain.TxOpMerge, Snapshot: []byte(`{"v":3}`)}
	streamBytes, err := txv3.Encode(streamTx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	stateBytes, err := txv3.Encode(stateTx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := l.store.PutTx(l.ctx, chain.TxWrite{
		StreamPath: streamOf("a"), TxBytes: streamBytes, TxHash: hash.SHA256{}.SumHex(streamBytes), Tx: streamTx, HistoryMode: domain.HistoryModeAppend,
		StatePath: domain.StatePath(layout, "items", "a"), StateTxBytes: stateBytes, StateTxHash: hash.SHA256{}.SumHex(stateBytes), StateTx: stateTx,
	}); err != nil {
		t.Fatalf("PutTx: %v", err)
	}

	if shallow := l.verify(integrityapp.VerifyOptions{}); len(shallow.Issues) != 0 {
		t.Fatalf("shallow verify does not read state: %+v", shallow)
	}
	deep := l.verify(integrityapp.VerifyOptions{Deep: true})
	if deep.Valid != 1 || len(deep.Issues) != 1 {
		t.Fatalf("expected one state mismatch, got %+v", deep)
	}
	issue := deep.Issues[0]
	if issue.Code != chain.IssueStateMismatch || issue.StreamPath != streamOf("a") {
		t.Fatalf("unexpected issue %+v", issue)
	}
}

// TestIncrementalVerifyOnGit checks incremental verification on a real
// repository: the first run verifies everything and records the commit,
// an unchanged repository verifies nothing, a write verifies only its
// stream, a deep run keeps a ref of its own and starts over, and a since
// verify reads the changes without moving a ref.
func TestIncrementalVerifyOnGit(t *testing.T) {
	l := newLedger(t)
	l.put("a", `{"v":1}`)
	l.put("b", `{"v":1}`)

	first := l.verify(integrityapp.VerifyOptions{Incremental: true})
	if first.Streams != 2 || !first.RefUpdated || first.BaseCommit != "" {
		t.Fatalf("first run: %+v", first)
	}
	if ref, _ := l.store.ReadLedgerRef(l.ctx, integrityapp.VerifiedRef); ref != first.Commit {
		t.Fatalf("verified ref %q, want %q", ref, first.Commit)
	}

	if again := l.verify(integrityapp.VerifyOptions{Incremental: true}); again.Streams != 0 || again.RefUpdated || again.BaseCommit != first.Commit {
		t.Fatalf("unchanged repository: %+v", again)
	}

	l.patch("a", `[{"op":"replace","path":"/v","value":2}]`)
	third := l.verify(integrityapp.VerifyOptions{Incremental: true})
	if third.Streams != 1 || third.Valid != 1 || !third.RefUpdated || third.BaseCommit != first.Commit {
		t.Fatalf("after one write: %+v", third)
	}

	// Deep incremental tracks its own ref, so its first run rebuilds
	// everything.
	deep := l.verify(integrityapp.VerifyOptions{Incremental: true, Deep: true})
	if deep.Streams != 2 || deep.VerifiedRef != integrityapp.VerifiedDeepRef || !deep.RefUpdated {
		t.Fatalf("deep incremental: %+v", deep)
	}

	since := l.verify(integrityapp.VerifyOptions{Since: first.Commit})
	if since.Streams != 1 || since.Mode != integrityapp.ModeSince || since.RefUpdated {
		t.Fatalf("since: %+v", since)
	}
}
