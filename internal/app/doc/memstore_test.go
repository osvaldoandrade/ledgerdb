package doc

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// memStore is an in-memory ReadStore + WriteStore + StreamWalker with the
// same on-disk shapes as the git store (HEAD -> "tx/<name>", state streams
// with tx/current.txpb). It counts reads so tests can assert that the lazy
// path stays bounded.
type memStore struct {
	streams map[string]*memStream

	walkVisits int
	fullLoads  int
	// hide lists tx file names the walk skips, simulating a walk that cannot
	// see a parent (e.g. one that sorts newer than where the walk started).
	hide map[string]bool
}

type memStream struct {
	head  string            // base name HEAD points to
	files map[string][]byte // tx/<name> -> bytes
}

func newMemStore() *memStore {
	return &memStore{streams: make(map[string]*memStream)}
}

func (m *memStore) stream(streamPath string) *memStream {
	s, ok := m.streams[streamPath]
	if !ok {
		s = &memStream{files: make(map[string][]byte)}
		m.streams[streamPath] = s
	}
	return s
}

// put writes raw tx bytes under name and points HEAD at it.
func (m *memStore) put(streamPath, name string, data []byte) {
	s := m.stream(streamPath)
	s.files[name] = data
	s.head = name
}

func (m *memStore) LoadStreamHead(_ context.Context, _, streamPath string) (string, error) {
	s, ok := m.streams[streamPath]
	if !ok || s.head == "" {
		return "", nil
	}
	return hash.SHA256{}.SumHex(s.files[s.head]), nil
}

func (m *memStore) LoadHeadTx(_ context.Context, _, streamPath string) (TxBlob, error) {
	s, ok := m.streams[streamPath]
	if !ok || s.head == "" {
		return TxBlob{}, ErrDocNotFound
	}
	return TxBlob{Path: path.Join(streamPath, "tx", s.head), Bytes: s.files[s.head]}, nil
}

func (m *memStore) LoadStreamTxs(_ context.Context, _, streamPath string) ([]TxBlob, error) {
	m.fullLoads++
	s, ok := m.streams[streamPath]
	if !ok {
		return nil, ErrDocNotFound
	}
	names := make([]string, 0, len(s.files))
	for name := range s.files {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]TxBlob, 0, len(names))
	for _, name := range names {
		out = append(out, TxBlob{Path: path.Join(streamPath, "tx", name), Bytes: s.files[name]})
	}
	return out, nil
}

func (m *memStore) WalkStreamTxs(_ context.Context, _, streamPath string, opts WalkOptions, fn func(TxBlob) (bool, error)) error {
	s, ok := m.streams[streamPath]
	if !ok || s.head == "" {
		return ErrDocNotFound
	}
	type keyed struct {
		name    string
		key     int64
		numeric bool
	}
	files := make([]keyed, 0, len(s.files))
	for name := range s.files {
		key, numeric := nameKey(name)
		files = append(files, keyed{name, key, numeric})
	}
	sort.Slice(files, func(i, j int) bool {
		a, b := files[i], files[j]
		if a.numeric != b.numeric {
			return a.numeric
		}
		if a.key != b.key {
			return a.key > b.key
		}
		return a.name > b.name
	})
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = f.name
	}

	start := s.head
	if opts.From != "" {
		if _, ok := s.files[opts.From]; !ok {
			return nil
		}
		start = opts.From
	}
	order := []string{start}
	for _, name := range names {
		if name == start || m.hide[name] {
			continue
		}
		if opts.From != "" && !newerName(start, name) {
			continue
		}
		order = append(order, name)
	}
	for _, name := range order {
		m.walkVisits++
		stop, err := fn(TxBlob{Path: path.Join(streamPath, "tx", name), Bytes: s.files[name]})
		if err != nil || stop {
			return err
		}
	}
	return nil
}

func newerName(a, b string) bool {
	ka, okA := nameKey(a)
	kb, okB := nameKey(b)
	if okA != okB {
		return okA
	}
	if ka != kb {
		return ka > kb
	}
	return a > b
}

func nameKey(name string) (int64, bool) {
	prefix, _, ok := strings.Cut(name, "_")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(prefix, 10, 64)
	return n, err == nil
}

func (m *memStore) PutTx(_ context.Context, write TxWrite) (PutResult, error) {
	name := fmt.Sprintf("%d_%s.txpb", write.Tx.Timestamp, write.Tx.Op)
	m.put(write.StreamPath, name, write.TxBytes)
	if write.StatePath != "" && len(write.StateTxBytes) > 0 {
		m.put(write.StatePath, domain.TxCompactFile, write.StateTxBytes)
	}
	return PutResult{CommitHash: "c", TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

// plainStore exposes only ReadStore (no StreamWalker), so services take the
// full-load path.
type plainStore struct{ m *memStore }

func (p plainStore) LoadStreamHead(ctx context.Context, repo, stream string) (string, error) {
	return p.m.LoadStreamHead(ctx, repo, stream)
}
func (p plainStore) LoadHeadTx(ctx context.Context, repo, stream string) (TxBlob, error) {
	return p.m.LoadHeadTx(ctx, repo, stream)
}
func (p plainStore) LoadStreamTxs(ctx context.Context, repo, stream string) ([]TxBlob, error) {
	return p.m.LoadStreamTxs(ctx, repo, stream)
}

// streamWriter appends real (txv3 + sha256) transactions to one stream of a
// memStore, bypassing the services so tests control exactly what is stored.
type streamWriter struct {
	t          testing.TB
	store      *memStore
	collection string
	docID      string
	stream     string
	ts         int64
	seq        int
}

func newStreamWriter(t testing.TB, store *memStore, docID string) *streamWriter {
	return &streamWriter{
		t:          t,
		store:      store,
		collection: "users",
		docID:      docID,
		stream:     domain.StreamPath(domain.StreamLayoutSharded, "users", docID),
		ts:         1_700_000_000_000_000_000,
	}
}

func (w *streamWriter) write(tx domain.Transaction) (string, string) {
	w.t.Helper()
	w.seq++
	w.ts += 1000
	tx.TxID = fmt.Sprintf("01TX%022d", w.seq)
	tx.Timestamp = w.ts
	tx.Collection = w.collection
	tx.DocID = w.docID
	head, err := w.store.LoadStreamHead(context.Background(), "", w.stream)
	if err != nil {
		w.t.Fatalf("head: %v", err)
	}
	tx.ParentHash = head
	data, err := txv3.Encode(tx)
	if err != nil {
		w.t.Fatalf("encode: %v", err)
	}
	name := fmt.Sprintf("%d_%s.txpb", tx.Timestamp, tx.Op)
	w.store.put(w.stream, name, data)
	return name, hash.SHA256{}.SumHex(data)
}

func (w *streamWriter) put(doc string) (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(doc)})
}

func (w *streamWriter) patch(ops string) (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

func (w *streamWriter) snapshot(doc string) (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(doc)})
}

func (w *streamWriter) del() (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpDelete})
}

// realDeps are the production codecs used by the services under test.
var (
	realDecoder = txv3.Decoder{}
	realEncoder = txv3.Encoder{}
	realHasher  = hash.SHA256{}
	realPatcher = jsonpatch.Patcher{}
	realCanon   = canonicaljson.Canonicalizer{}
)

type tickClock struct{ n atomic.Int64 }

func (c *tickClock) Now() time.Time {
	return time.Unix(0, 1_800_000_000_000_000_000+c.n.Add(1000))
}

type seqIDs struct{ n atomic.Int64 }

func (s *seqIDs) NewID() (string, error) {
	return fmt.Sprintf("01NEW%021d", s.n.Add(1)), nil
}
