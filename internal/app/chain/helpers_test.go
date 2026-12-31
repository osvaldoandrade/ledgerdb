package chain_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// testBlob is one encoded tx file of a synthetic stream: its tree path, its
// TxV3 bytes, their SHA-256 and the transaction they encode.
type testBlob struct {
	path string
	data []byte
	hash string
	tx   domain.Transaction
}

// testStream builds a real (txv3 + sha256) chain in memory.
//
// Every transaction belongs to the document users/doc, with a tx id "TX"
// followed by its position (from 1), a timestamp 1 ns after the previous one
// (from 1.7e18) and the current head as its parent; its file is named
// "<timestamp>_<op>.txpb", so names follow the chain. t is the test or
// benchmark that fails when a transaction does not encode.
type testStream struct {
	t     testing.TB
	ts    int64
	head  string
	blobs []testBlob // write order, oldest first
}

// newTestStream returns an empty stream that reports to t.
func newTestStream(t testing.TB) *testStream {
	return &testStream{t: t, ts: 1_700_000_000_000_000_000}
}

// add stamps tx with the next id and timestamp, the document and the head
// as its parent, encodes it and appends it as the new head.
//
// Time: O(b) | Space: O(b), amortised, where b is the size of tx.
func (s *testStream) add(tx domain.Transaction) testBlob {
	s.t.Helper()
	s.ts++
	tx.TxID = fmt.Sprintf("TX%024d", len(s.blobs)+1)
	tx.Timestamp = s.ts
	tx.Collection = "users"
	tx.DocID = "doc"
	tx.ParentHash = s.head
	data, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		s.t.Fatalf("encode: %v", err)
	}
	b := testBlob{
		path: fmt.Sprintf("documents/users/DOC_x/tx/%d_%s.txpb", tx.Timestamp, tx.Op),
		data: data,
		hash: domain.TxHash(data),
		tx:   tx,
	}
	s.blobs = append(s.blobs, b)
	s.head = b.hash
	return b
}

// put appends a PUT of doc.
func (s *testStream) put(doc string) testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(doc)})
}

// patch appends a PATCH of the JSON Patch ops.
func (s *testStream) patch(ops string) testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

// snapshot appends a MERGE carrying doc, as `maintenance snapshot` writes
// it.
func (s *testStream) snapshot(doc string) testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(doc)})
}

// del appends a DELETE tombstone.
func (s *testStream) del() testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpDelete})
}

// newestFirst returns the blobs in reverse write order, the order a walker
// delivers them when file names follow the chain.
//
// Time: O(n) | Space: O(n), where n is the number of blobs (the slice is
// new, the bytes are shared).
func (s *testStream) newestFirst() []testBlob {
	out := make([]testBlob, 0, len(s.blobs))
	for i := len(s.blobs) - 1; i >= 0; i-- {
		out = append(out, s.blobs[i])
	}
	return out
}

// memSource is a chain.StreamStore of one stream over a fixed walk order:
// WalkStreamTxs delivers walk as it is, LoadStreamTxs returns all,
// LoadStreamHead answers head. noWalk makes it a store that cannot walk and
// walkErr one whose walk fails; the counters tell a test how much of the
// stream a Load read. It names no stream: every path is its one stream.
//
// Concurrency: no lock; one goroutine per source.
// Why charSource exists beside it: memSource cannot fail its head or its
// full read, and growing it would change BenchmarkRehydrate, which builds
// one memSource per iteration (sourceFor) inside its timed loop.
type memSource struct {
	walk      []testBlob
	all       []testBlob
	head      string
	walkErr   error
	noWalk    bool
	visits    int
	allCalls  int
	headCalls int
}

// WalkStreamTxs delivers walk in order, counting visits, until visit stops
// or fails; it answers chain.ErrWalkUnsupported when noWalk is set and
// walkErr when that is set, before delivering anything.
//
// Time: O(v·c) | Space: O(1), where v is the number of blobs delivered and c
// the cost of one call of visit.
func (m *memSource) WalkStreamTxs(_ context.Context, _ string, _ chain.WalkOptions, visit func(chain.TxBlob) (bool, error)) error {
	if m.noWalk {
		return chain.ErrWalkUnsupported
	}
	if m.walkErr != nil {
		return m.walkErr
	}
	for _, b := range m.walk {
		m.visits++
		stop, err := visit(chain.TxBlob{Path: b.path, Bytes: b.data})
		if err != nil {
			return err
		}
		if stop {
			return nil
		}
	}
	return nil
}

// LoadStreamHead counts the call and returns head; it never fails.
func (m *memSource) LoadStreamHead(context.Context, string) (string, int64, error) {
	m.headCalls++
	return m.head, 0, nil
}

// LoadStreamTxs counts the call and returns all, in order; it never fails.
//
// Time: O(n) | Space: O(n), where n is len(all).
func (m *memSource) LoadStreamTxs(context.Context, string) ([]chain.TxBlob, error) {
	m.allCalls++
	return txBlobsOf(m.all), nil
}

// sourceFor returns a source over s as a store whose file names follow the
// chain serves it: the walk delivers the blobs newest first, and the full
// read every blob in write order.
//
// Time: O(n) | Space: O(n), where n is the number of blobs of s.
func sourceFor(s *testStream) *memSource {
	return &memSource{walk: s.newestFirst(), all: s.blobs, head: s.head}
}

// countingPatcher wraps a patcher and counts applications.
//
// Concurrency: calls is a plain int; one goroutine per patcher.
type countingPatcher struct {
	inner chain.Patcher
	calls int
}

// Apply counts the call and hands it to inner.
func (p *countingPatcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	p.calls++
	return p.inner.Apply(ctx, doc, patch)
}

// appendPatcher is a trivial patcher: the patch bytes are appended to the doc.
// The order of the letters in a result shows the order the patches were
// applied in.
type appendPatcher struct{}

// Apply returns a new slice, doc followed by patch; it never fails and
// leaves both arguments unchanged.
//
// Time: O(d+p) | Space: O(d+p), where d is len(doc) and p len(patch).
func (appendPatcher) Apply(_ context.Context, doc, patch []byte) ([]byte, error) {
	out := append([]byte{}, doc...)
	return append(out, patch...), nil
}

// mapCodec decodes by looking the raw bytes up, so tests can build
// impossible chains (cycles) that the links of encoded transactions never
// produce: the hash of a blob is the real one, of its raw bytes
// (domain.TxHash), and a scripted transaction names its parent by the short
// name hashes gives the parent's bytes ("ha" for "a"), which Decode turns
// into that hash. It is not fakes.MapDecoder: the text of its decode error,
// "undecodable", is part of the error texts the characterization tests pin.
type mapCodec struct {
	txs    map[string]domain.Transaction
	hashes map[string]string // raw bytes -> the short name of their hash
}

// Decode returns the transaction scripted for data, its parent named by its
// real hash (real), or fails with "undecodable".
func (m mapCodec) Decode(data []byte) (domain.Transaction, error) {
	tx, ok := m.txs[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("undecodable")
	}
	tx.ParentHash = m.real(tx.ParentHash)
	return tx, nil
}

// real returns the hash the tests call name: the content hash of the bytes
// hashes gives that name, or name itself when no bytes have it (a hash the
// stream does not hold, the empty parent of a root).
//
// Time: O(n) | Space: O(1), where n is len(hashes).
func (m mapCodec) real(name string) string {
	for raw, short := range m.hashes {
		if short == name {
			return domain.TxHash([]byte(raw))
		}
	}
	return name
}

// hashes lists the hashes of entries in order, the form in which the tests
// compare chains.
//
// Time: O(n) | Space: O(n), where n is len(entries).
func hashes(entries []chain.Entry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Hash)
	}
	return out
}

// equalStrings reports whether a and b hold the same strings in the same
// order; nil and empty are equal.
//
// Time: O(n) | Space: O(1), where n is len(a).
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
