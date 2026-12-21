package integrity

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// scanStore is a StreamScanner + RefStore fake over prepared streams.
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

func (s *scanStore) LoadStreamHead(context.Context, string, string) (string, error) {
	return "", errors.New("scanner stores must not be read per stream")
}

func (s *scanStore) LoadStreamTxs(context.Context, string, string) ([]doc.TxBlob, error) {
	return nil, errors.New("scanner stores must not be read per stream")
}

func (s *scanStore) ListDocStreams(context.Context, string) ([]string, error) {
	return nil, errors.New("scanner stores must not be listed")
}

func (s *scanStore) ScanStreams(_ context.Context, _ string, opts ScanOptions, fn func(StreamData) error) (ScanResult, error) {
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

func (s *scanStore) ReadLedgerRef(_ context.Context, _ string, name string) (string, error) {
	return s.refs[name], nil
}

func (s *scanStore) UpdateLedgerRef(_ context.Context, _ string, name, expected, next string) (bool, error) {
	s.updates++
	if s.refs[name] != expected {
		return false, nil
	}
	s.refs[name] = next
	return true, nil
}

// streamBuilder encodes real txs (txv3 + sha256) for one document.
type streamBuilder struct {
	t     *testing.T
	path  string
	docID string
	head  string
	ts    int64
	txs   []doc.TxBlob
	last  domain.Transaction
}

func newStreamBuilder(t *testing.T, docID string) *streamBuilder {
	return &streamBuilder{t: t, path: "documents/users/DOC_" + docID, docID: docID, ts: 1_700_000_000_000_000_000}
}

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
	b.txs = append(b.txs, doc.TxBlob{Path: fmt.Sprintf("%s/tx/%d_%s.txpb", b.path, tx.Timestamp, tx.Op), Bytes: data})
	b.head = hash.SHA256{}.SumHex(data)
	b.last = tx
	return b
}

func (b *streamBuilder) put(docJSON string) *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(docJSON)})
}

func (b *streamBuilder) patch(ops string) *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

func (b *streamBuilder) del() *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpDelete})
}

func (b *streamBuilder) snapshot(docJSON string) *streamBuilder {
	return b.add(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(docJSON)})
}

// data returns the stream with a state entry holding state (nil: no state).
func (b *streamBuilder) data(state *domain.Transaction) StreamData {
	data := StreamData{Path: b.path, HeadHash: b.head, Txs: append([]doc.TxBlob{}, b.txs...)}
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
		data.State = &doc.TxBlob{Path: "state/users/DOC_" + b.docID + "/tx/current.txpb", Bytes: encoded}
	}
	return data
}

func stateSnapshot(docJSON string) *domain.Transaction {
	return &domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(docJSON)}
}

func newScanVerifier(store *scanStore) *VerifyService {
	return NewVerifyService(store, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{})
}

func codes(issues []Issue) []string {
	out := make([]string, 0, len(issues))
	for _, issue := range issues {
		out = append(out, issue.StreamPath+":"+issue.Code)
	}
	return out
}

func TestVerifyScannerReportsIssuesInPathOrder(t *testing.T) {
	store := &scanStore{commit: "c1"}
	var want []string
	for i := 0; i < 60; i++ {
		b := newStreamBuilder(t, fmt.Sprintf("%03d", 59-i)) // delivered in reverse path order
		b.put(`{"a":1}`).patch(`[{"op":"replace","path":"/a","value":2}]`)
		data := b.data(nil)
		if i%7 == 0 {
			data.Txs = data.Txs[1:] // drop the parent: chain_invalid
			want = append([]string{data.Path + ":" + IssueChain}, want...)
		}
		store.streams = append(store.streams, data)
	}

	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Workers: 8})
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
		}, []string{IssueStateMismatch}},
		{"array order matters", func(t *testing.T) StreamData {
			return base(t).data(stateSnapshot(`{"big":9007199254740993,"nested":{"x":2,"y":null},"price":1.5,"tags":["b","a"]}`))
		}, []string{IssueStateMismatch}},
		{"no state entry", func(t *testing.T) StreamData { return base(t).data(nil) }, nil},
		{"state still deleted", func(t *testing.T) StreamData {
			return base(t).data(&domain.Transaction{Op: domain.TxOpDelete})
		}, []string{IssueStateMismatch}},
		{"deleted document, deleted state", func(t *testing.T) StreamData {
			return base(t).del().data(&domain.Transaction{Op: domain.TxOpDelete})
		}, nil},
		{"deleted document, live state", func(t *testing.T) StreamData {
			return base(t).del().data(stateSnapshot(`{"a":1}`))
		}, []string{IssueStateMismatch}},
		{"state of another document", func(t *testing.T) StreamData {
			return base(t).data(&domain.Transaction{Collection: "users", DocID: "other", Op: domain.TxOpMerge,
				Snapshot: []byte(`{"big":9007199254740993,"nested":{"x":2,"y":null},"price":1.5,"tags":["a","b"]}`)})
		}, []string{IssueStateMismatch}},
		{"unreadable state", func(t *testing.T) StreamData {
			data := base(t).data(nil)
			data.StateErr = errors.New("tx missing at state/...")
			return data
		}, []string{IssueStateMismatch}},
		{"undecodable state", func(t *testing.T) StreamData {
			data := base(t).data(nil)
			data.State = &doc.TxBlob{Path: "state/x", Bytes: []byte{0xff, 0xff}}
			return data
		}, []string{IssueStateMismatch}},
		{"broken history hidden by a snapshot still compares the head", func(t *testing.T) StreamData {
			return newStreamBuilder(t, "doc").put(`{"a":1}`).
				patch(`[{"op":"remove","path":"/missing"}]`).
				snapshot(`{"a":3}`).
				data(stateSnapshot(`{"a":3}`))
		}, []string{IssueRehydrate}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &scanStore{commit: "c1", streams: []StreamData{tc.build(t)}}
			result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Deep: true})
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

func TestVerifyShallowIgnoresState(t *testing.T) {
	data := newStreamBuilder(t, "doc").put(`{"a":1}`).data(stateSnapshot(`{"a":"different"}`))
	store := &scanStore{commit: "c1", streams: []StreamData{data}}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{})
	if err != nil || len(result.Issues) != 0 || result.Valid != 1 {
		t.Fatalf("shallow verify must not compare state: %+v %v", result, err)
	}
}

func twoStreams(t *testing.T) []StreamData {
	return []StreamData{
		newStreamBuilder(t, "a").put(`{"a":1}`).data(stateSnapshot(`{"a":1}`)),
		newStreamBuilder(t, "b").put(`{"b":1}`).data(stateSnapshot(`{"b":1}`)),
	}
}

func TestVerifyIncrementalFirstRunVerifiesEverythingAndRecordsTheCommit(t *testing.T) {
	store := &scanStore{commit: "c1", streams: twoStreams(t), refs: map[string]string{}}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true})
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

func TestVerifyIncrementalVerifiesOnlyChangesSinceTheRecordedCommit(t *testing.T) {
	streams := twoStreams(t)
	store := &scanStore{commit: "c2", streams: streams, refs: map[string]string{VerifiedRef: "c1"}, changed: map[string]bool{streams[1].Path: true}}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true})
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
	again, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true})
	if err != nil || again.Streams != 0 || again.RefUpdated {
		t.Fatalf("unchanged repository: %+v %v", again, err)
	}
}

func TestVerifyIncrementalKeepsTheRefOnIssues(t *testing.T) {
	streams := twoStreams(t)
	streams[0].HeadHash = ""
	store := &scanStore{commit: "c2", streams: streams, refs: map[string]string{VerifiedRef: "c1"}, changed: map[string]bool{streams[0].Path: true}}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true})
	if err != nil || len(result.Issues) != 1 || result.RefUpdated || store.refs[VerifiedRef] != "c1" || store.updates != 0 {
		t.Fatalf("a failing incremental verify must not advance the ref: %+v %v %v", result, err, store.refs)
	}
}

func TestVerifyIncrementalDeepUsesItsOwnRef(t *testing.T) {
	store := &scanStore{commit: "c2", streams: twoStreams(t), refs: map[string]string{VerifiedRef: "c2"}}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true, Deep: true})
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	// The shallow ref is current, but deep checks never ran: everything is rebuilt.
	if result.VerifiedRef != VerifiedDeepRef || result.Streams != 2 || store.scans[0].Since != "" || !store.scans[0].IncludeState {
		t.Fatalf("unexpected deep incremental run %+v (scans %+v)", result, store.scans)
	}
	if store.refs[VerifiedDeepRef] != "c2" || store.refs[VerifiedRef] != "c2" {
		t.Fatalf("unexpected refs %v", store.refs)
	}
}

func TestVerifyIncrementalRecoversFromAMissingBase(t *testing.T) {
	store := &scanStore{
		commit:   "c3",
		streams:  twoStreams(t),
		refs:     map[string]string{VerifiedRef: "gone"},
		sinceErr: fmt.Errorf("%w: gone", ErrBaseCommitNotFound),
	}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true})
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

func TestVerifySinceIsReadOnly(t *testing.T) {
	streams := twoStreams(t)
	store := &scanStore{commit: "c2", streams: streams, refs: map[string]string{}, changed: map[string]bool{streams[0].Path: true}}
	result, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Since: " c1 "})
	if err != nil || result.Mode != ModeSince || result.Streams != 1 || store.scans[0].Since != "c1" {
		t.Fatalf("unexpected since run %+v %v (scans %+v)", result, err, store.scans)
	}
	if store.updates != 0 || len(store.refs) != 0 || result.RefUpdated {
		t.Fatal("--since must not move refs")
	}

	store.sinceErr = fmt.Errorf("%w: c1", ErrBaseCommitNotFound)
	if _, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Since: "c1"}); !errors.Is(err, ErrBaseCommitNotFound) {
		t.Fatalf("an unknown --since commit is an error, got %v", err)
	}
}

func TestVerifyOptionValidation(t *testing.T) {
	store := &scanStore{refs: map[string]string{}}
	if _, err := newScanVerifier(store).Verify(context.Background(), t.TempDir(), VerifyOptions{Incremental: true, Since: "c1"}); !errors.Is(err, ErrConflictingOptions) {
		t.Fatalf("expected ErrConflictingOptions, got %v", err)
	}

	legacy := NewVerifyService(fakeLister{}, fakeStore{}, mapDecoder{}, mapHasher{}, nil)
	for _, opts := range []VerifyOptions{{Incremental: true}, {Since: "c1"}} {
		if _, err := legacy.Verify(context.Background(), t.TempDir(), opts); !errors.Is(err, ErrIncrementalUnsupported) {
			t.Fatalf("%+v on a plain store: expected ErrIncrementalUnsupported, got %v", opts, err)
		}
	}
}

func TestVerifyHonoursCancellation(t *testing.T) {
	store := &scanStore{commit: "c1", streams: twoStreams(t)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := newScanVerifier(store).Verify(ctx, t.TempDir(), VerifyOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// stateStore is a plain store (no scanner) that can also read state/ heads.
type stateStore struct {
	fakeStore
	state map[string]doc.TxBlob
}

func (s stateStore) LoadHeadTx(_ context.Context, _, streamPath string) (doc.TxBlob, error) {
	blob, ok := s.state[streamPath]
	if !ok {
		return doc.TxBlob{}, doc.ErrDocNotFound
	}
	return blob, nil
}

func TestVerifyDeepReadsStateFromPlainStores(t *testing.T) {
	b := newStreamBuilder(t, "doc").put(`{"a":1}`)
	data := b.data(stateSnapshot(`{"a":2}`))
	store := stateStore{
		fakeStore: fakeStore{head: data.HeadHash, txs: data.Txs},
		state:     map[string]doc.TxBlob{"state/users/DOC_doc": *data.State},
	}
	service := NewVerifyService(fakeLister{streams: []string{data.Path}}, store, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{})
	result, err := service.Verify(context.Background(), t.TempDir(), VerifyOptions{Deep: true})
	if err != nil || len(result.Issues) != 1 || result.Issues[0].Code != IssueStateMismatch {
		t.Fatalf("expected a state mismatch, got %+v %v", result, err)
	}
}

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
