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
//
// Concurrency: no lock; the maps and the counters belong to the one
// goroutine of the test that built the store.
// Why the walk sorts every name on every call: that is the order the git
// store's walk promises (see StreamWalker), and BenchmarkGetFallback times
// the walk as part of a read, so its numbers stay comparable across commits
// only while this cost stays as it is.
type memStore struct {
	streams map[string]*memStream

	// walkVisits counts the blobs WalkStreamTxs handed to its callback;
	// fullLoads counts the calls of LoadStreamTxs. Tests reset them freely.
	walkVisits int
	fullLoads  int
	// hide lists tx file names the walk skips, simulating a walk that cannot
	// see a parent (e.g. one that sorts newer than where the walk started).
	hide map[string]bool
}

// memStream is one stream of a memStore: its tx files by base name and the
// one its HEAD names ("" before the first write).
type memStream struct {
	head  string            // base name HEAD points to
	files map[string][]byte // tx/<name> -> bytes
}

// newMemStore returns an empty store.
func newMemStore() *memStore {
	return &memStore{streams: make(map[string]*memStream)}
}

// stream returns the stream at streamPath, created empty on first use.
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

// LoadStreamHead returns the SHA-256 of the file HEAD names, or "" for a
// stream without HEAD.
//
// Time: O(b) | Space: O(1), where b is the size of the head file.
func (m *memStore) LoadStreamHead(_ context.Context, _, streamPath string) (string, error) {
	s, ok := m.streams[streamPath]
	if !ok || s.head == "" {
		return "", nil
	}
	return hash.SHA256{}.SumHex(s.files[s.head]), nil
}

// LoadHeadTx returns the file HEAD names, with its tree path; ErrDocNotFound
// for a stream without HEAD, as the git store answers for a missing state
// entry.
func (m *memStore) LoadHeadTx(_ context.Context, _, streamPath string) (TxBlob, error) {
	s, ok := m.streams[streamPath]
	if !ok || s.head == "" {
		return TxBlob{}, ErrDocNotFound
	}
	return TxBlob{Path: path.Join(streamPath, "tx", s.head), Bytes: s.files[s.head]}, nil
}

// LoadStreamTxs counts a full load and returns every file of the stream in
// name order; ErrDocNotFound for a stream never written.
//
// Time: O(n log n) | Space: O(n), where n is the number of files of the
// stream (the bytes are shared, not copied).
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

// WalkStreamTxs walks the stream in the order StreamWalker promises: the
// file HEAD names (or opts.From), then the others newest name first (only
// those older than opts.From when it is set), skipping hidden names. It
// counts every blob it hands to fn, and stops when fn asks to or fails.
// Errors: ErrDocNotFound for a stream without HEAD; fn's error as it is. An
// opts.From that does not exist visits nothing.
//
// Time: O(n log n + v·c) | Space: O(n), where n is the number of files of
// the stream, v the number of blobs visited and c the cost of one call of
// fn.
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

// newerName reports whether tx file name a sorts newer than b in the walk
// order: a numeric "<unix-nanos>_" prefix beats none, a larger number is
// newer, and equal numbers fall back to the names themselves.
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

// nameKey returns the number before the first "_" of a tx file name, and
// false when there is none or it is not a decimal int64 (such names sort as
// oldest).
func nameKey(name string) (int64, bool) {
	prefix, _, ok := strings.Cut(name, "_")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(prefix, 10, 64)
	return n, err == nil
}

// PutTx stores write.TxBytes as "<timestamp>_<op>.txpb", the stream's new
// head, and the state tx, when there is one, as the state stream's
// domain.TxCompactFile. It never fails and does not check
// write.ExpectedStreamHead; the result is commit "c" with the write's own
// tx hash and id.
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

// LoadStreamHead is memStore.LoadStreamHead.
func (p plainStore) LoadStreamHead(ctx context.Context, repo, stream string) (string, error) {
	return p.m.LoadStreamHead(ctx, repo, stream)
}

// LoadHeadTx is memStore.LoadHeadTx.
func (p plainStore) LoadHeadTx(ctx context.Context, repo, stream string) (TxBlob, error) {
	return p.m.LoadHeadTx(ctx, repo, stream)
}

// LoadStreamTxs is memStore.LoadStreamTxs, so it counts a full load.
func (p plainStore) LoadStreamTxs(ctx context.Context, repo, stream string) ([]TxBlob, error) {
	return p.m.LoadStreamTxs(ctx, repo, stream)
}

// streamWriter appends real (txv3 + sha256) transactions to one stream of a
// memStore, bypassing the services so tests control exactly what is stored.
//
// Every transaction belongs to the document users/<docID> (sharded layout)
// and is chained to the stream's head, with a tx id "01TX" followed by its
// sequence number (seq, from 1) and a timestamp 1000 ns after the previous
// one (ts, from 1.7e18); a test may set seq or ts to forge a repeated id or
// an out-of-order name.
type streamWriter struct {
	t          testing.TB
	store      *memStore
	collection string
	docID      string
	stream     string
	ts         int64
	seq        int
}

// newStreamWriter returns a writer of the stream of users/docID in store;
// it fails the calling test or benchmark t when a transaction does not
// encode.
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

// write stamps tx with the next id and timestamp, the document and the
// current head as its parent, stores it as the stream's new head and returns
// its file name and content hash.
//
// Time: O(b) | Space: O(b), where b is the size of tx and of the head it
// hashes.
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

// put appends a PUT of doc; it returns the file name and the hash.
func (w *streamWriter) put(doc string) (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(doc)})
}

// patch appends a PATCH of the JSON Patch ops; it returns the file name and
// the hash.
func (w *streamWriter) patch(ops string) (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

// snapshot appends a MERGE carrying doc, what `maintenance snapshot` writes;
// it returns the file name and the hash.
func (w *streamWriter) snapshot(doc string) (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(doc)})
}

// del appends a DELETE tombstone; it returns the file name and the hash.
func (w *streamWriter) del() (string, string) {
	return w.write(domain.Transaction{Op: domain.TxOpDelete})
}

// The production codecs the services under test run with. They are empty
// structs without state, shared on purpose so that every test and
// BenchmarkGetFallback encode, hash and patch exactly as a release does;
// nothing writes these variables.
var (
	realDecoder = txv3.Decoder{}
	realEncoder = txv3.Encoder{}
	realHasher  = hash.SHA256{}
	realPatcher = jsonpatch.Patcher{}
	realCanon   = canonicaljson.Canonicalizer{}
)

// tickClock is a Clock that moves 1000 ns forward on every call, from
// 1.8e18 ns: the file of a write a service makes then sorts newer than every
// file a streamWriter wrote, as the walk order expects of the newest write.
//
// Concurrency: the counter is atomic, so one clock may serve several
// services, or goroutines, at once.
type tickClock struct{ n atomic.Int64 }

// Now returns the next instant.
func (c *tickClock) Now() time.Time {
	return time.Unix(0, 1_800_000_000_000_000_000+c.n.Add(1000))
}

// seqIDs is an IDGenerator of the ids "01NEW" followed by 1, 2, 3...
// zero-padded to 21 digits, so a test can predict the id of each write.
//
// Concurrency: the counter is atomic, like tickClock's.
type seqIDs struct{ n atomic.Int64 }

// NewID returns the next id; it never fails.
func (s *seqIDs) NewID() (string, error) {
	return fmt.Sprintf("01NEW%021d", s.n.Add(1)), nil
}
