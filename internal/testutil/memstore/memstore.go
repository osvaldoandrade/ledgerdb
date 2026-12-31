// Package memstore is a stream store in memory for the tests of the use
// cases: it implements the ports that read one stream (chain.StreamReader
// and chain.StreamWalker) and the read of a head and the write the document
// services add to them, with the same shapes as the git store (HEAD names a
// file "tx/<name>", a state stream holds tx/current.txpb), and counts its
// reads, so that a test can assert that a lazy read stays bounded.
//
// It exists for tests only (see package testutil). It imports the chain
// package, the domain and the two codecs it fills streams with, so the
// tests of those packages that live inside them cannot import it (an import
// cycle); every other test package may.
//
// Concurrency: no lock; a Store, its streams and its counters belong to the
// one goroutine of the test that built it.
package memstore

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// Store is an in-memory stream store: a read store (its walk included) and a
// write store.
//
// Why the walk sorts every name on every call: that is the order the git
// store's walk promises (see chain.StreamWalker), and BenchmarkGetFallback
// of internal/app/doc times the walk as part of a read, so its numbers stay
// comparable across commits only while this cost stays as it is.
type Store struct {
	// Streams holds every stream by its path. A test reads and edits the
	// files of a stream through it (to forge a parent link, to remove a
	// file).
	Streams map[string]*Stream

	// WalkVisits counts the blobs WalkStreamTxs handed to its callback;
	// FullLoads counts the calls of LoadStreamTxs. Tests reset them freely.
	WalkVisits int
	FullLoads  int
	// Hide lists tx file names the walk skips, simulating a walk that cannot
	// see a parent (e.g. one that sorts newer than where the walk started).
	Hide map[string]bool
}

// Stream is one stream of a Store: its tx files by base name and the one
// its HEAD names ("" before the first write).
type Stream struct {
	Head  string            // base name HEAD points to
	Files map[string][]byte // tx/<name> -> bytes
}

// New returns an empty store.
func New() *Store {
	return &Store{Streams: make(map[string]*Stream)}
}

// Stream returns the stream at streamPath, created empty on first use.
func (m *Store) Stream(streamPath string) *Stream {
	s, ok := m.Streams[streamPath]
	if !ok {
		s = &Stream{Files: make(map[string][]byte)}
		m.Streams[streamPath] = s
	}
	return s
}

// Put writes raw tx bytes under name and points HEAD at it.
func (m *Store) Put(streamPath, name string, data []byte) {
	s := m.Stream(streamPath)
	s.Files[name] = data
	s.Head = name
}

// LoadStreamHead returns the SHA-256 of the file HEAD names, or "" for a
// stream without HEAD, and the timestamp the name of that file begins with
// ("<unix nanoseconds>_<op>.txpb"), 0 for any other name, as the git store
// answers.
//
// Time: O(b) | Space: O(1), where b is the size of the head file.
func (m *Store) LoadStreamHead(_ context.Context, streamPath string) (string, int64, error) {
	s, ok := m.Streams[streamPath]
	if !ok || s.Head == "" {
		return "", 0, nil
	}
	nanos, _, found := strings.Cut(s.Head, "_")
	at, err := strconv.ParseInt(nanos, 10, 64)
	if err != nil || !found {
		at = 0
	}
	return domain.TxHash(s.Files[s.Head]), at, nil
}

// LoadHeadTx returns the file HEAD names, with its tree path;
// domain.ErrDocNotFound for a stream without HEAD, as the git store answers
// for a missing state entry.
func (m *Store) LoadHeadTx(_ context.Context, streamPath string) (chain.TxBlob, error) {
	s, ok := m.Streams[streamPath]
	if !ok || s.Head == "" {
		return chain.TxBlob{}, domain.ErrDocNotFound
	}
	return chain.TxBlob{Path: path.Join(streamPath, "tx", s.Head), Bytes: s.Files[s.Head]}, nil
}

// LoadStreamTxs counts a full load and returns every file of the stream in
// name order; domain.ErrDocNotFound for a stream never written.
//
// Time: O(n log n) | Space: O(n), where n is the number of files of the
// stream (the bytes are shared, not copied).
func (m *Store) LoadStreamTxs(_ context.Context, streamPath string) ([]chain.TxBlob, error) {
	m.FullLoads++
	s, ok := m.Streams[streamPath]
	if !ok {
		return nil, domain.ErrDocNotFound
	}
	names := make([]string, 0, len(s.Files))
	for name := range s.Files {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]chain.TxBlob, 0, len(names))
	for _, name := range names {
		out = append(out, chain.TxBlob{Path: path.Join(streamPath, "tx", name), Bytes: s.Files[name]})
	}
	return out, nil
}

// WalkStreamTxs walks the stream in the order chain.StreamWalker promises:
// the file HEAD names (or opts.From), then the others newest name first
// (only those older than opts.From when it is set), skipping hidden names.
// It counts every blob it hands to fn, and stops when fn asks to or fails.
// Errors: domain.ErrDocNotFound for a stream without HEAD; fn's error as it
// is. An opts.From that does not exist visits nothing.
//
// Time: O(n log n + v·c) | Space: O(n), where n is the number of files of
// the stream, v the number of blobs visited and c the cost of one call of
// fn.
func (m *Store) WalkStreamTxs(_ context.Context, streamPath string, opts chain.WalkOptions, fn func(chain.TxBlob) (bool, error)) error {
	s, ok := m.Streams[streamPath]
	if !ok || s.Head == "" {
		return domain.ErrDocNotFound
	}
	type keyed struct {
		name    string
		key     int64
		numeric bool
	}
	files := make([]keyed, 0, len(s.Files))
	for name := range s.Files {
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

	start := s.Head
	if opts.From != "" {
		if _, ok := s.Files[opts.From]; !ok {
			return nil
		}
		start = opts.From
	}
	order := []string{start}
	for _, name := range names {
		if name == start || m.Hide[name] {
			continue
		}
		if opts.From != "" && !newerName(start, name) {
			continue
		}
		order = append(order, name)
	}
	for _, name := range order {
		m.WalkVisits++
		stop, err := fn(chain.TxBlob{Path: path.Join(streamPath, "tx", name), Bytes: s.Files[name]})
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
// domain.TxCompactFile. It never fails, does not check
// write.ExpectedStreamHead and ignores write.HistoryMode (every write gets a
// file of its own, as in append mode); the result is commit "c" with the
// write's own tx hash and id.
func (m *Store) PutTx(_ context.Context, write chain.TxWrite) (chain.PutResult, error) {
	name := fmt.Sprintf("%d_%s.txpb", write.Tx.Timestamp, write.Tx.Op)
	m.Put(write.StreamPath, name, write.TxBytes)
	if write.StatePath != "" && len(write.StateTxBytes) > 0 {
		m.Put(write.StatePath, domain.TxCompactFile, write.StateTxBytes)
	}
	return chain.PutResult{CommitHash: "c", TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

// Writer appends real (txv3 + sha256) transactions to one stream of a
// Store, bypassing the services so tests control exactly what is stored.
//
// Every transaction belongs to the document Collection/DocID (sharded
// layout) and is chained to the stream's head, with a tx id "01TX" followed
// by its sequence number (Seq, from 1) and a timestamp 1000 ns after the
// previous one (TS, from 1.7e18); a test may set Seq or TS to forge a
// repeated id or an out-of-order name.
type Writer struct {
	t          testing.TB
	Store      *Store // the store the writer fills
	Collection string
	DocID      string
	Stream     string
	TS         int64
	Seq        int
}

// NewWriter returns a writer of the stream of users/docID in store; it
// fails the calling test or benchmark t when a transaction does not encode.
func NewWriter(t testing.TB, store *Store, docID string) *Writer {
	return &Writer{
		t:          t,
		Store:      store,
		Collection: "users",
		DocID:      docID,
		Stream:     domain.StreamPath(domain.StreamLayoutSharded, "users", docID),
		TS:         1_700_000_000_000_000_000,
	}
}

// Write stamps tx with the next id and timestamp, the document and the
// current head as its parent, stores it as the stream's new head and returns
// its file name and content hash.
//
// Time: O(b) | Space: O(b), where b is the size of tx and of the head it
// hashes.
func (w *Writer) Write(tx domain.Transaction) (string, string) {
	w.t.Helper()
	w.Seq++
	w.TS += 1000
	tx.TxID = fmt.Sprintf("01TX%022d", w.Seq)
	tx.Timestamp = w.TS
	tx.Collection = w.Collection
	tx.DocID = w.DocID
	head, _, err := w.Store.LoadStreamHead(context.Background(), w.Stream)
	if err != nil {
		w.t.Fatalf("head: %v", err)
	}
	tx.ParentHash = head
	data, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		w.t.Fatalf("encode: %v", err)
	}
	name := fmt.Sprintf("%d_%s.txpb", tx.Timestamp, tx.Op)
	w.Store.Put(w.Stream, name, data)
	return name, domain.TxHash(data)
}

// Put appends a PUT of doc; it returns the file name and the hash.
func (w *Writer) Put(doc string) (string, string) {
	return w.Write(domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(doc)})
}

// Patch appends a PATCH of the JSON Patch ops; it returns the file name and
// the hash.
func (w *Writer) Patch(ops string) (string, string) {
	return w.Write(domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)})
}

// Snapshot appends a MERGE carrying doc, what `maintenance snapshot` writes;
// it returns the file name and the hash.
func (w *Writer) Snapshot(doc string) (string, string) {
	return w.Write(domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte(doc)})
}

// Del appends a DELETE tombstone; it returns the file name and the hash.
func (w *Writer) Del() (string, string) {
	return w.Write(domain.Transaction{Op: domain.TxOpDelete})
}
