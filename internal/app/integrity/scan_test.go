package integrity

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// scanStore is a Store fake over prepared streams. It also has the methods
// of a plain lister and reader, and those fail: the service must read a
// Store through its scan only, never stream by stream, as it once did for
// the stores that could not scan (a type assertion that brought that back
// would fail here). It records the options of every scan and counts the ref
// updates. Like the git adapter's, it stands for a store bound to the
// repository of the service, so no call names one.
//
// Concurrency: VerifyService calls a store from the goroutine of Verify
// only. ScanStreams still records under mu; the ref methods take no lock.
// Each test owns its store.
type scanStore struct {
	mu       sync.Mutex
	streams  []StreamData
	changed  map[string]bool // streams delivered when Since is set
	commit   string
	sinceErr error
	refs     map[string]string
	scans    []ScanOptions
	updates  int
}

// LoadStreamHead fails: a Store must not be read per stream.
func (s *scanStore) LoadStreamHead(context.Context, string) (string, error) {
	return "", errors.New("scanner stores must not be read per stream")
}

// LoadStreamTxs fails: a Store must not be read per stream.
func (s *scanStore) LoadStreamTxs(context.Context, string) ([]chain.TxBlob, error) {
	return nil, errors.New("scanner stores must not be read per stream")
}

// ListDocStreams fails: a Store must not be listed.
func (s *scanStore) ListDocStreams(context.Context) ([]string, error) {
	return nil, errors.New("scanner stores must not be listed")
}

// ScanStreams records opts and hands fn the prepared streams in order: with
// opts.Since only the changed ones, and without opts.IncludeState none of
// their state entries. It fails with sinceErr for a Since scan when that is
// set, and returns fn's error as it is.
//
// Time: O(S) | Space: O(1), where S is the number of prepared streams, plus
// what fn costs.
func (s *scanStore) ScanStreams(_ context.Context, opts ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	s.mu.Lock()
	s.scans = append(s.scans, opts)
	s.mu.Unlock()
	if opts.Since != "" && s.sinceErr != nil {
		return ScanResult{}, s.sinceErr
	}
	for _, data := range s.streams {
		if opts.Since != "" && !s.changed[data.Path] {
			continue
		}
		if !opts.IncludeState {
			data.State = nil
		}
		if err := fn(data); err != nil {
			return ScanResult{}, err
		}
	}
	return ScanResult{Commit: s.commit, Since: opts.Since}, nil
}

// ReadLedgerRef returns the commit refs holds for name, "" when it holds
// none.
func (s *scanStore) ReadLedgerRef(_ context.Context, name string) (string, error) {
	return s.refs[name], nil
}

// UpdateLedgerRef counts the call and moves name to next when it still
// holds expected, as a compare-and-swap; it reports false when it does not.
func (s *scanStore) UpdateLedgerRef(_ context.Context, name, expected, next string) (bool, error) {
	s.updates++
	if s.refs[name] != expected {
		return false, nil
	}
	s.refs[name] = next
	return true, nil
}

// streamBuilder encodes real txs (txv3 + sha256) for one document of
// "users", each linked to the one before and 1000 ns after it, so the
// verifier checks real bytes and hashes. Its methods fail its test when a
// tx cannot be encoded; one test's goroutine uses it.
type streamBuilder struct {
	t     *testing.T
	path  string
	docID string
	head  string
	ts    int64
	txs   []chain.TxBlob
	last  domain.Transaction
}

// newStreamBuilder returns a builder of the empty stream of document docID
// of "users", at its path in the flat layout (domain.StreamPath): a verify
// reports a stream filed under any other name as a stream_mismatch.
func newStreamBuilder(t *testing.T, docID string) *streamBuilder {
	return &streamBuilder{t: t, path: domain.StreamPath(domain.StreamLayoutFlat, "users", docID), docID: docID, ts: 1_700_000_000_000_000_000}
}

// add completes tx with the next id and timestamp, the document and the
// hash of the previous tx as its parent, encodes it as a tx file of the
// stream and makes it the head.
//
// Time: O(n) | Space: O(n), where n is the size of the encoded tx.
func (b *streamBuilder) add(tx domain.Transaction) *streamBuilder {
	b.t.Helper()
	b.ts += 1000
	tx.TxID = fmt.Sprintf("01TX%022d", len(b.txs)+1)
	tx.Timestamp = b.ts
	tx.Collection, tx.DocID = "users", b.docID
	tx.ParentHash = b.head
	data, err := txv3.Encode(tx)
	if err != nil {
		b.t.Fatalf("encode: %v", err)
	}
	b.txs = append(b.txs, chain.TxBlob{Path: fmt.Sprintf("%s/tx/%d_%s.txpb", b.path, tx.Timestamp, tx.Op), Bytes: data})
	b.head = hash.SHA256{}.SumHex(data)
	b.last = tx
	return b
}

// put adds a put of the whole document docJSON.
func (b *streamBuilder) put(docJSON string) *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(docJSON)})
}

// patch adds a patch with the JSON patch ops.
func (b *streamBuilder) patch(ops string) *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

// del adds a delete.
func (b *streamBuilder) del() *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpDelete})
}

// snapshot adds a merge that carries the whole document docJSON, as
// maintenance writes to bound replays.
func (b *streamBuilder) snapshot(docJSON string) *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(docJSON)})
}

// data returns the stream with a state entry holding state (nil: no state).
// A state without a tx id takes the id and timestamp of the head tx, and one
// without a collection takes the builder's document, so a test names only
// what differs. The tx files are copied: later adds do not change them.
//
// Time: O(t + n) | Space: O(t + n), where t is the number of tx files and n
// the size of the encoded state.
func (b *streamBuilder) data(state *domain.Transaction) StreamData {
	data := StreamData{Path: b.path, HeadHash: b.head, Txs: append([]chain.TxBlob{}, b.txs...)}
	if state != nil {
		tx := *state
		if tx.TxID == "" {
			tx.TxID, tx.Timestamp = b.last.TxID, b.last.Timestamp
		}
		if tx.Collection == "" {
			tx.Collection, tx.DocID = "users", b.docID
		}
		encoded, err := txv3.Encode(tx)
		if err != nil {
			b.t.Fatalf("encode state: %v", err)
		}
		data.State = &chain.TxBlob{Path: statePathOf(b.path) + "/tx/current.txpb", Bytes: encoded}
	}
	return data
}

// stateSnapshot returns a state entry that holds the whole document docJSON,
// as a write leaves it in state/, for streamBuilder.data.
func stateSnapshot(docJSON string) *domain.Transaction {
	return &domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(docJSON)}
}

// newScanVerifier builds a VerifyService bound to repoPath over store, with
// the production codecs, so only the store is fake.
func newScanVerifier(repoPath string, store *scanStore) *VerifyService {
	return NewVerifyService(repoPath, store, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})
}

// codes renders each issue as "<stream path>:<code>", in order, for a
// comparison that reads as one line.
//
// Time: O(n) | Space: O(n), where n is the total length of the rendered
// issues.
func codes(issues []chain.Issue) []string {
	out := make([]string, 0, len(issues))
	for _, issue := range issues {
		out = append(out, issue.StreamPath+":"+issue.Code)
	}
	return out
}

// TestVerifyScannerReportsIssuesInPathOrder checks that, with eight workers
// verifying 60 streams the scanner delivers in reverse path order, the
// counts are right and the issues come sorted by stream path whatever the
// workers' timing; and that a full verify scans once, without state, and
// touches no ref. The output of `integrity verify` must not depend on the
// scheduling.
func TestVerifyScannerReportsIssuesInPathOrder(t *testing.T) {
	store := &scanStore{commit: "c1"}
	var want []string
	for i := 0; i < 60; i++ {
		b := newStreamBuilder(t, fmt.Sprintf("%03d", i))
		b.put(`{"a":1}`).patch(`[{"op":"replace","path":"/a","value":2}]`)
		data := b.data(nil)
		if i%7 == 0 {
			data.Txs = data.Txs[1:] // drop the parent: chain_invalid
			want = append(want, data.Path+":"+chain.IssueChain)
		}
		store.streams = append(store.streams, data)
	}
	// A stream is named by the hash of its document, so the order of the
	// paths is not that of the document ids: the streams are delivered in
	// reverse path order, and the issues expected in path order.
	slices.SortFunc(store.streams, func(a, b StreamData) int { return strings.Compare(b.Path, a.Path) })
	slices.Sort(want)

	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Workers: 8})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if result.Streams != 60 || result.Valid != 60-len(want) {
		t.Fatalf("unexpected counts %+v", result)
	}
	if strings.Join(codes(result.Issues), ",") != strings.Join(want, ",") {
		t.Fatalf("issues %v, want %v", codes(result.Issues), want)
	}
	if result.Mode != ModeFull || result.Commit != "c1" || result.VerifiedRef != "" || result.RefUpdated {
		t.Fatalf("a full verify must not touch refs: %+v", result)
	}
	if len(store.scans) != 1 || store.scans[0].Since != "" || store.scans[0].IncludeState {
		t.Fatalf("unexpected scan options %+v", store.scans)
	}
}

// TestVerifyDeepComparesStateWithRebuiltDocument checks how a deep verify
// compares the state entry with the document rebuilt from the stream: as
// JSON values (key order and number spelling aside, big integers and array
// order kept), a missing entry accepted, a deleted document and a deleted
// state matching only each other, another document's state and an
// unreadable or undecodable entry reported; and that a patch that does not
// apply is reported even when a later snapshot hides it from readers.
func TestVerifyDeepComparesStateWithRebuiltDocument(t *testing.T) {
	base := func(t *testing.T) *streamBuilder {
		return newStreamBuilder(t, "doc").
			put(`{"price":1.50,"tags":["a","b"],"nested":{"x":1,"y":null}}`).
			patch(`[{"op":"add","path":"/big","value":9007199254740993},{"op":"replace","path":"/nested/x","value":2}]`)
	}
	cases := []struct {
		name  string
		build func(t *testing.T) StreamData
		want  []string
	}{
		{"canonical state with other key order and number spelling", func(t *testing.T) StreamData {
			return base(t).data(stateSnapshot(`{"big":9007199254740993,"nested":{"x":2,"y":null},"price":1.5,"tags":["a","b"]}`))
		}, nil},
		{"different big number", func(t *testing.T) StreamData {
			return base(t).data(stateSnapshot(`{"big":9007199254740992,"nested":{"x":2,"y":null},"price":1.5,"tags":["a","b"]}`))
		}, []string{chain.IssueStateMismatch}},
		{"array order matters", func(t *testing.T) StreamData {
			return base(t).data(stateSnapshot(`{"big":9007199254740993,"nested":{"x":2,"y":null},"price":1.5,"tags":["b","a"]}`))
		}, []string{chain.IssueStateMismatch}},
		{"no state entry", func(t *testing.T) StreamData { return base(t).data(nil) }, nil},
		{"state still deleted", func(t *testing.T) StreamData {
			return base(t).data(&domain.Transaction{Op: domain.TxOpDelete})
		}, []string{chain.IssueStateMismatch}},
		{"deleted document, deleted state", func(t *testing.T) StreamData {
			return base(t).del().data(&domain.Transaction{Op: domain.TxOpDelete})
		}, nil},
		{"deleted document, live state", func(t *testing.T) StreamData {
			return base(t).del().data(stateSnapshot(`{"a":1}`))
		}, []string{chain.IssueStateMismatch}},
		{"state of another document", func(t *testing.T) StreamData {
			return base(t).data(&domain.Transaction{Collection: "users", DocID: "other", Op: domain.TxOpMerge,
				Snapshot: []byte(`{"big":9007199254740993,"nested":{"x":2,"y":null},"price":1.5,"tags":["a","b"]}`)})
		}, []string{chain.IssueStateMismatch}},
		{"unreadable state", func(t *testing.T) StreamData {
			data := base(t).data(nil)
			data.StateErr = errors.New("tx missing at state/...")
			return data
		}, []string{chain.IssueStateMismatch}},
		{"undecodable state", func(t *testing.T) StreamData {
			data := base(t).data(nil)
			data.State = &chain.TxBlob{Path: "state/x", Bytes: []byte{0xff, 0xff}}
			return data
		}, []string{chain.IssueStateMismatch}},
		{"broken history hidden by a snapshot still compares the head", func(t *testing.T) StreamData {
			return newStreamBuilder(t, "doc").put(`{"a":1}`).
				patch(`[{"op":"remove","path":"/missing"}]`).
				snapshot(`{"a":3}`).
				data(stateSnapshot(`{"a":3}`))
		}, []string{chain.IssueRehydrate}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &scanStore{commit: "c1", streams: []StreamData{tc.build(t)}}
			result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Deep: true})
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			var got []string
			for _, issue := range result.Issues {
				got = append(got, issue.Code)
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("issues %+v, want %v", result.Issues, tc.want)
			}
			if !store.scans[0].IncludeState {
				t.Fatal("deep verify must read state")
			}
		})
	}
}

// TestVerifyShallowIgnoresState checks that a shallow verify does not
// compare the state entry, even one that disagrees with the stream.
func TestVerifyShallowIgnoresState(t *testing.T) {
	data := newStreamBuilder(t, "doc").put(`{"a":1}`).data(stateSnapshot(`{"a":"different"}`))
	store := &scanStore{commit: "c1", streams: []StreamData{data}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{})
	if err != nil || len(result.Issues) != 0 || result.Valid != 1 {
		t.Fatalf("shallow verify must not compare state: %+v %v", result, err)
	}
}

// twoStreams returns two valid one-put streams, of documents "a" and "b",
// each with a state entry that matches it; a new slice on each call.
func twoStreams(t *testing.T) []StreamData {
	return []StreamData{
		newStreamBuilder(t, "a").put(`{"a":1}`).data(stateSnapshot(`{"a":1}`)),
		newStreamBuilder(t, "b").put(`{"b":1}`).data(stateSnapshot(`{"b":1}`)),
	}
}

// TestVerifyIncrementalFirstRunVerifiesEverythingAndRecordsTheCommit checks
// that an incremental verify without a recorded commit verifies every
// stream and records the scanned commit in VerifiedRef.
func TestVerifyIncrementalFirstRunVerifiesEverythingAndRecordsTheCommit(t *testing.T) {
	store := &scanStore{commit: "c1", streams: twoStreams(t), refs: map[string]string{}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if result.Mode != ModeIncremental || result.Streams != 2 || result.BaseCommit != "" || result.Commit != "c1" {
		t.Fatalf("unexpected result %+v", result)
	}
	if result.VerifiedRef != VerifiedRef || !result.RefUpdated || store.refs[VerifiedRef] != "c1" {
		t.Fatalf("expected %s -> c1, got %+v (%v)", VerifiedRef, result, store.refs)
	}
}

// TestVerifyIncrementalVerifiesOnlyChangesSinceTheRecordedCommit checks that
// an incremental verify scans since the recorded commit, verifies only the
// changed stream and advances the ref, and that with nothing changed it
// verifies nothing and leaves the ref where it is.
func TestVerifyIncrementalVerifiesOnlyChangesSinceTheRecordedCommit(t *testing.T) {
	streams := twoStreams(t)
	store := &scanStore{commit: "c2", streams: streams, refs: map[string]string{VerifiedRef: "c1"}, changed: map[string]bool{streams[1].Path: true}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if store.scans[0].Since != "c1" || result.BaseCommit != "c1" || result.Streams != 1 || result.Valid != 1 {
		t.Fatalf("unexpected incremental run %+v (scans %+v)", result, store.scans)
	}
	if !result.RefUpdated || store.refs[VerifiedRef] != "c2" {
		t.Fatalf("ref not advanced: %+v %v", result, store.refs)
	}

	// Nothing changed since: no stream, no ref move.
	store.changed = nil
	store.refs[VerifiedRef] = "c2"
	again, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true})
	if err != nil || again.Streams != 0 || again.RefUpdated {
		t.Fatalf("unchanged repository: %+v %v", again, err)
	}
}

// TestVerifyIncrementalKeepsTheRefOnIssues checks that an incremental
// verify that finds an issue does not move the ref, nor even try to, so the
// broken stream is verified again on the next run.
func TestVerifyIncrementalKeepsTheRefOnIssues(t *testing.T) {
	streams := twoStreams(t)
	streams[0].HeadHash = ""
	store := &scanStore{commit: "c2", streams: streams, refs: map[string]string{VerifiedRef: "c1"}, changed: map[string]bool{streams[0].Path: true}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true})
	if err != nil || len(result.Issues) != 1 || result.RefUpdated || store.refs[VerifiedRef] != "c1" || store.updates != 0 {
		t.Fatalf("a failing incremental verify must not advance the ref: %+v %v %v", result, err, store.refs)
	}
}

// TestVerifyIncrementalDeepUsesItsOwnRef checks that a deep incremental
// verify reads and advances VerifiedDeepRef, so a current shallow ref never
// lets it skip streams whose documents were never rebuilt.
func TestVerifyIncrementalDeepUsesItsOwnRef(t *testing.T) {
	store := &scanStore{commit: "c2", streams: twoStreams(t), refs: map[string]string{VerifiedRef: "c2"}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true, Deep: true})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	// The shallow ref is current, but deep checks never ran: everything is
	// rebuilt.
	if result.VerifiedRef != VerifiedDeepRef || result.Streams != 2 || store.scans[0].Since != "" || !store.scans[0].IncludeState {
		t.Fatalf("unexpected deep incremental run %+v (scans %+v)", result, store.scans)
	}
	if store.refs[VerifiedDeepRef] != "c2" || store.refs[VerifiedRef] != "c2" {
		t.Fatalf("unexpected refs %v", store.refs)
	}
}

// TestVerifyIncrementalRecoversFromAMissingBase checks that when the
// recorded commit no longer resolves (history replaced, objects pruned) an
// incremental verify rescans everything and re-anchors the ref on the
// scanned commit instead of failing.
func TestVerifyIncrementalRecoversFromAMissingBase(t *testing.T) {
	store := &scanStore{
		commit:   "c3",
		streams:  twoStreams(t),
		refs:     map[string]string{VerifiedRef: "gone"},
		sinceErr: fmt.Errorf("%w: gone", ErrBaseCommitNotFound),
	}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if len(store.scans) != 2 || store.scans[1].Since != "" || result.Streams != 2 {
		t.Fatalf("expected a full rescan, got %+v (scans %+v)", result, store.scans)
	}
	if !result.RefUpdated || store.refs[VerifiedRef] != "c3" {
		t.Fatalf("expected the ref re-anchored on c3, got %v", store.refs)
	}
}

// TestVerifySinceIsReadOnly checks that a since verify, its commit trimmed,
// verifies the streams changed since that commit without moving any ref,
// and that a since commit that does not resolve is an error matching
// ErrBaseCommitNotFound, not a full verify.
func TestVerifySinceIsReadOnly(t *testing.T) {
	streams := twoStreams(t)
	store := &scanStore{commit: "c2", streams: streams, refs: map[string]string{}, changed: map[string]bool{streams[0].Path: true}}
	result, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Since: " c1 "})
	if err != nil || result.Mode != ModeSince || result.Streams != 1 || store.scans[0].Since != "c1" {
		t.Fatalf("unexpected since run %+v %v (scans %+v)", result, err, store.scans)
	}
	if store.updates != 0 || len(store.refs) != 0 || result.RefUpdated {
		t.Fatal("--since must not move refs")
	}

	store.sinceErr = fmt.Errorf("%w: c1", ErrBaseCommitNotFound)
	if _, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Since: "c1"}); !errors.Is(err, ErrBaseCommitNotFound) {
		t.Fatalf("an unknown --since commit is an error, got %v", err)
	}
}

// TestVerifyOptionValidation checks that Incremental with Since is
// ErrConflictingOptions, and that plain ports, which can neither select the
// streams changed since a commit nor keep refs (adapted by eachStream),
// answer both modes with ErrIncrementalUnsupported.
func TestVerifyOptionValidation(t *testing.T) {
	store := &scanStore{refs: map[string]string{}}
	if _, err := newScanVerifier(t.TempDir(), store).Verify(context.Background(), VerifyOptions{Incremental: true, Since: "c1"}); !errors.Is(err, ErrConflictingOptions) {
		t.Fatalf("expected ErrConflictingOptions, got %v", err)
	}

	legacy := NewVerifyService(t.TempDir(), eachStream{lister: fakeLister{}, store: fakeStore{}}, chain.Codecs{Decoder: fakes.MapDecoder{}, Hasher: fakes.MapHasher{}})
	for _, opts := range []VerifyOptions{{Incremental: true}, {Since: "c1"}} {
		if _, err := legacy.Verify(context.Background(), opts); !errors.Is(err, ErrIncrementalUnsupported) {
			t.Fatalf("%+v on a plain store: expected ErrIncrementalUnsupported, got %v", opts, err)
		}
	}
}

// TestVerifyOptionsValidate checks the rule the CLI asks the options for
// instead of writing it again: Incremental together with a Since that is not
// blank is ErrConflictingOptions itself, and every other combination passes,
// a blank Since and a negative number of workers included (Verify reads
// those as no commit and as GOMAXPROCS).
func TestVerifyOptionsValidate(t *testing.T) {
	for _, since := range []string{"c1", " c1 ", "refs/heads/main"} {
		if err := (VerifyOptions{Incremental: true, Since: since}).Validate(); err != ErrConflictingOptions {
			t.Errorf("Incremental with Since %q: Validate() = %v, want ErrConflictingOptions itself", since, err)
		}
	}
	for _, opts := range []VerifyOptions{
		{},
		{Deep: true},
		{Incremental: true},
		{Incremental: true, Deep: true, Since: " \t"},
		{Since: "c1"},
		{Since: "c1", Deep: true, Workers: 4},
		{Workers: -1},
	} {
		if err := opts.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v, want nil", opts, err)
		}
	}
}

// TestVerifyChecksOptionsBeforeTheRepositoryPath checks the order of the
// errors of a verify that cannot start: Incremental with Since is
// ErrConflictingOptions even from a service bound to a blank path, and
// otherwise a blank bound path is ErrRepoPathRequired itself, before any
// port is called (no scan, no ref read or moved) and with a zero result. A
// service bound to a blank path must fail instead of verifying the working
// directory.
func TestVerifyChecksOptionsBeforeTheRepositoryPath(t *testing.T) {
	for _, repoPath := range []string{"", " \t"} {
		store := &scanStore{commit: "c1", streams: twoStreams(t), refs: map[string]string{VerifiedRef: "c0"}}
		svc := newScanVerifier(repoPath, store)
		if _, err := svc.Verify(context.Background(), VerifyOptions{Incremental: true, Since: "c1"}); err != ErrConflictingOptions {
			t.Fatalf("repo %q: conflicting options gave %v, want ErrConflictingOptions", repoPath, err)
		}
		for _, opts := range []VerifyOptions{{}, {Deep: true}, {Incremental: true}, {Since: "c1"}} {
			result, err := svc.Verify(context.Background(), opts)
			if err != domain.ErrRepoPathRequired || !reflect.DeepEqual(result, VerifyResult{}) {
				t.Fatalf("repo %q, %+v: result %+v, err %v; want a zero result and ErrRepoPathRequired", repoPath, opts, result, err)
			}
		}
		if len(store.scans) != 0 || store.updates != 0 || store.refs[VerifiedRef] != "c0" {
			t.Fatalf("repo %q: the store was used: scans %+v, updates %d, refs %v", repoPath, store.scans, store.updates, store.refs)
		}
	}
}

// TestVerifyHonoursCancellation checks that a verify under a canceled
// context fails with an error matching context.Canceled instead of
// reporting a partial result.
func TestVerifyHonoursCancellation(t *testing.T) {
	store := &scanStore{commit: "c1", streams: twoStreams(t)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := newScanVerifier(t.TempDir(), store).Verify(ctx, VerifyOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// stateStore is a plain store that can also read state/ heads, the optional
// LoadHeadTx capability eachStream finds with a type assertion. No call
// changes it.
type stateStore struct {
	fakeStore
	state map[string]chain.TxBlob
}

// LoadHeadTx returns the tx the table holds for the state entry at
// streamPath, and domain.ErrDocNotFound when it holds none.
func (s stateStore) LoadHeadTx(_ context.Context, streamPath string) (chain.TxBlob, error) {
	blob, ok := s.state[streamPath]
	if !ok {
		return chain.TxBlob{}, domain.ErrDocNotFound
	}
	return blob, nil
}

// TestVerifyDeepReadsStateFromPlainStores checks that a deep verify over a
// plain store, adapted by eachStream, still reads the state entry through
// LoadHeadTx, at the state/ path of the stream, and reports a mismatch.
func TestVerifyDeepReadsStateFromPlainStores(t *testing.T) {
	b := newStreamBuilder(t, "doc").put(`{"a":1}`)
	data := b.data(stateSnapshot(`{"a":2}`))
	store := stateStore{
		fakeStore: fakeStore{head: data.HeadHash, txs: data.Txs},
		state:     map[string]chain.TxBlob{statePathOf(data.Path): *data.State},
	}
	service := NewVerifyService(t.TempDir(), eachStream{lister: fakeLister{streams: []string{data.Path}}, store: store}, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})
	result, err := service.Verify(context.Background(), VerifyOptions{Deep: true})
	if err != nil || len(result.Issues) != 1 || result.Issues[0].Code != chain.IssueStateMismatch {
		t.Fatalf("expected a state mismatch, got %+v %v", result, err)
	}
}

// TestJSONEqual checks the equality the state comparison uses: JSON values
// equal whatever their spacing, key order, string escapes and number
// spelling (exponents, trailing zeros, -0, magnitudes beyond float64), but
// not when two numbers differ in any digit, types differ, array order
// differs or a key is missing; and an error for text that is not one JSON
// value. Too loose and a damaged state entry passes, too strict and every
// restore of a sound backup fails.
func TestJSONEqual(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{`{"a":1,"b":[1,2]}`, `{ "b" : [1, 2], "a" : 1 }`, true},
		{`1.50`, `1.5`, true},
		{`100`, `1e2`, true},
		{`0.001`, `1E-3`, true},
		{`-0`, `0`, true},
		{`0.0`, `0`, true},
		{`9007199254740993`, `9007199254740992`, false},
		{`0.1234567890123456789`, `0.123456789012345678`, false},
		{`1e400`, `1e400`, true},
		{`1e400`, `10e399`, true},
		{`1e400`, `1e401`, false},
		{`-1`, `1`, false},
		{`"1"`, `1`, false},
		{`[1,2]`, `[2,1]`, false},
		{`{"a":null}`, `{}`, false},
		{`{"a":true}`, `{"a":false}`, false},
		{`"é"`, `"\u00e9"`, true},
	}
	for _, tc := range cases {
		got, err := jsonEqual([]byte(tc.a), []byte(tc.b))
		if err != nil {
			t.Fatalf("%s vs %s: %v", tc.a, tc.b, err)
		}
		if got != tc.want {
			t.Fatalf("jsonEqual(%s, %s) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
	for _, bad := range []string{`{"a":1} x`, `{`, ``} {
		if _, err := jsonEqual([]byte(bad), []byte(`{"a":2}`)); err == nil {
			t.Fatalf("%q: expected an error", bad)
		}
	}
}
