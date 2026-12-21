package chain_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// testBlob is one encoded tx file of a synthetic stream.
type testBlob struct {
	path string
	data []byte
	hash string
	tx   domain.Transaction
}

// testStream builds a real (txv3 + sha256) chain in memory.
type testStream struct {
	t     testing.TB
	ts    int64
	head  string
	blobs []testBlob // write order, oldest first
}

func newTestStream(t testing.TB) *testStream {
	return &testStream{t: t, ts: 1_700_000_000_000_000_000}
}

func (s *testStream) add(tx domain.Transaction) testBlob {
	s.t.Helper()
	s.ts++
	tx.TxID = fmt.Sprintf("TX%024d", len(s.blobs)+1)
	tx.Timestamp = s.ts
	tx.Collection = "users"
	tx.DocID = "doc"
	tx.ParentHash = s.head
	data, err := txv3.Encode(tx)
	if err != nil {
		s.t.Fatalf("encode: %v", err)
	}
	b := testBlob{
		path: fmt.Sprintf("documents/users/DOC_x/tx/%d_%s.txpb", tx.Timestamp, tx.Op),
		data: data,
		hash: hash.SHA256{}.SumHex(data),
		tx:   tx,
	}
	s.blobs = append(s.blobs, b)
	s.head = b.hash
	return b
}

func (s *testStream) put(doc string) testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(doc)})
}

func (s *testStream) patch(ops string) testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

func (s *testStream) snapshot(doc string) testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(doc)})
}

func (s *testStream) del() testBlob {
	return s.add(domain.Transaction{Op: domain.TxOpDelete})
}

// newestFirst returns the blobs in reverse write order, the order a walker
// delivers them when file names follow the chain.
func (s *testStream) newestFirst() []testBlob {
	out := make([]testBlob, 0, len(s.blobs))
	for i := len(s.blobs) - 1; i >= 0; i-- {
		out = append(out, s.blobs[i])
	}
	return out
}

// memSource is a chain.Source over a fixed walk order.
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

func (m *memSource) Walk(_ context.Context, visit func(string, []byte) (bool, error)) error {
	if m.noWalk {
		return chain.ErrWalkUnsupported
	}
	if m.walkErr != nil {
		return m.walkErr
	}
	for _, b := range m.walk {
		m.visits++
		stop, err := visit(b.path, b.data)
		if err != nil {
			return err
		}
		if stop {
			return nil
		}
	}
	return nil
}

func (m *memSource) Head(context.Context) (string, error) {
	m.headCalls++
	return m.head, nil
}

func (m *memSource) All(_ context.Context, visit func(string, []byte) error) error {
	m.allCalls++
	for _, b := range m.all {
		if err := visit(b.path, b.data); err != nil {
			return err
		}
	}
	return nil
}

func sourceFor(s *testStream) *memSource {
	return &memSource{walk: s.newestFirst(), all: s.blobs, head: s.head}
}

// countingPatcher wraps a patcher and counts applications.
type countingPatcher struct {
	inner chain.Patcher
	calls int
}

func (p *countingPatcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	p.calls++
	return p.inner.Apply(ctx, doc, patch)
}

// appendPatcher is a trivial patcher: the patch bytes are appended to the doc.
type appendPatcher struct{}

func (appendPatcher) Apply(_ context.Context, doc, patch []byte) ([]byte, error) {
	out := append([]byte{}, doc...)
	return append(out, patch...), nil
}

type failingPatcher struct{ err error }

func (p failingPatcher) Apply(context.Context, []byte, []byte) ([]byte, error) {
	return nil, p.err
}

// mapCodec decodes and hashes by looking the raw bytes up, so tests can build
// impossible chains (cycles) that real sha256 links never produce.
type mapCodec struct {
	txs    map[string]domain.Transaction
	hashes map[string]string
}

func (m mapCodec) Decode(data []byte) (domain.Transaction, error) {
	tx, ok := m.txs[string(data)]
	if !ok {
		return domain.Transaction{}, errors.New("undecodable")
	}
	return tx, nil
}

func (m mapCodec) SumHex(data []byte) string {
	return m.hashes[string(data)]
}

func hashes(entries []chain.Entry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Hash)
	}
	return out
}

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
