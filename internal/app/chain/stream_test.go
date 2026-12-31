package chain_test

// Tests of what Load asks of the store it reads a stream through (the doc
// reads, the snapshot run of maintenance): each step of Load is one call of
// one method of the store, for the stream Load was given, and every answer
// of the store comes back as it is. They were the tests of the adapter that
// stood between Load and the store, and keep their names.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// streamTestPath is the stream every Load of these tests reads.
const streamTestPath = "documents/users/DOC_x"

// fakeStreamStore is a chain.StreamStore that answers from its fields and
// logs every call as "<method> <stream path>", so a test sees which method
// of the store each step of Load called, and for which stream;
// walkOpts keeps the options of every walk.
//
// WalkStreamTxs fails with walkErr before it delivers anything when that is
// set; otherwise it delivers walk in order, as a store's walk does, until fn
// asks to stop or fails, counts the blobs it delivered and returns fn's
// error as it is. LoadStreamHead answers head and headErr; LoadStreamTxs
// answers all and allErr. It is not memstore.Store, which keeps what it is
// given and never fails: these tests script every answer and every error,
// and read the calls.
// Concurrency: no lock; each test builds its own store and uses it from one
// goroutine.
type fakeStreamStore struct {
	calls     []string
	walkOpts  []chain.WalkOptions
	walk      []chain.TxBlob
	walkErr   error
	delivered int
	head      string
	headErr   error
	all       []chain.TxBlob
	allErr    error
}

// LoadStreamHead logs the call and returns the scripted head and error.
func (f *fakeStreamStore) LoadStreamHead(_ context.Context, streamPath string) (string, int64, error) {
	f.calls = append(f.calls, "LoadStreamHead "+streamPath)
	return f.head, 0, f.headErr
}

// LoadStreamTxs logs the call and returns the scripted blobs and error.
func (f *fakeStreamStore) LoadStreamTxs(_ context.Context, streamPath string) ([]chain.TxBlob, error) {
	f.calls = append(f.calls, "LoadStreamTxs "+streamPath)
	return f.all, f.allErr
}

// WalkStreamTxs logs the call and its options, and walks as the type
// comment says.
//
// Time: O(v·c) | Space: O(1) amortized, where v is the number of blobs it
// delivers and c the cost of one call of fn.
func (f *fakeStreamStore) WalkStreamTxs(_ context.Context, streamPath string, opts chain.WalkOptions, fn func(chain.TxBlob) (bool, error)) error {
	f.calls = append(f.calls, "WalkStreamTxs "+streamPath)
	f.walkOpts = append(f.walkOpts, opts)
	if f.walkErr != nil {
		return f.walkErr
	}
	for _, blob := range f.walk {
		f.delivered++
		stop, err := fn(blob)
		if err != nil || stop {
			return err
		}
	}
	return nil
}

// txBlobsOf returns the blobs of a testStream as a store returns them: their
// paths and bytes, in the given order.
//
// Time: O(n) | Space: O(n), where n is len(blobs) (the bytes are shared, not
// copied).
func txBlobsOf(blobs []testBlob) []chain.TxBlob {
	out := make([]chain.TxBlob, len(blobs))
	for i, b := range blobs {
		out[i] = chain.TxBlob{Path: b.path, Bytes: b.data}
	}
	return out
}

// TestStreamSourceWalkDelegatesFromTheHead checks that the walk of Load is
// one walk of the store, for the stream Load was given and with no options,
// so that it starts at the transaction the HEAD names; that the chain gets
// the path and the bytes of each blob the store delivers, in its order; and
// that the stop of the chain reaches the store, which then delivers nothing
// more.
func TestStreamSourceWalkDelegatesFromTheHead(t *testing.T) {
	t.Parallel()
	s := newTestStream(t)
	s.put(`{"a":0}`)
	s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	blobs := txBlobsOf(s.newestFirst())
	store := &fakeStreamStore{walk: blobs, head: s.head, all: blobs}
	two := func(entries []chain.Entry) bool { return len(entries) == 2 }
	entries, err := chain.Load(context.Background(), store, streamTestPath, dec, chain.LoadOptions{Until: two})
	var visited []chain.TxBlob
	for _, e := range entries {
		for _, blob := range blobs {
			if e.Path == blob.Path && e.Hash == domain.TxHash(blob.Bytes) {
				visited = append(visited, blob)
			}
		}
	}
	if err != nil || !reflect.DeepEqual(visited, blobs[:2]) {
		t.Fatalf("Load linked %q, %v; want the first two blobs of the walk", visited, err)
	}
	if store.delivered != 2 {
		t.Errorf("the store delivered %d blobs; the stop of the chain must end its walk at 2", store.delivered)
	}
	if want := []string{"WalkStreamTxs " + streamTestPath}; !reflect.DeepEqual(store.calls, want) {
		t.Errorf("store calls = %q, want %q", store.calls, want)
	}
	if want := []chain.WalkOptions{{}}; !reflect.DeepEqual(store.walkOpts, want) {
		t.Errorf("walk options = %+v, want %+v (from the HEAD)", store.walkOpts, want)
	}
}

// TestStreamSourceWalkReturnsWhatTheWalkReturns checks that Load adds
// nothing to the answer of the store's walk: the store's error, bare or
// wrapped, domain.ErrDocNotFound included (the doc services classify it by
// identity), comes back as it is and the stream is not read again; the
// error of a blob the chain needed, which the store's walk returns as it
// is, likewise; chain.ErrWalkUnsupported, and nil from a walk that visits
// nothing, the walk of the doc tests' fakes, are followed by the read of
// the whole stream, here one without HEAD.
func TestStreamSourceWalkReturnsWhatTheWalkReturns(t *testing.T) {
	t.Parallel()
	wrapped := fmt.Errorf("walk %s: %w", streamTestPath, errBoom)
	garbage := chain.TxBlob{Path: streamTestPath + "/tx/1_put.txpb", Bytes: []byte{0xff, 0xff, 0xff}}
	walk := []string{"WalkStreamTxs " + streamTestPath}
	full := append(append([]string{}, walk...), "LoadStreamHead "+streamTestPath)
	for _, tc := range []struct {
		name       string
		store      fakeStreamStore
		want       error // the error of Load itself; nil with wantIs
		wantIs     error
		wantVisits int
		wantCalls  []string
	}{
		{"the store fails", fakeStreamStore{walk: []chain.TxBlob{garbage}, walkErr: errBoom}, errBoom, nil, 0, walk},
		{"the store fails, wrapped", fakeStreamStore{walkErr: wrapped}, wrapped, nil, 0, walk},
		{"the store cannot walk", fakeStreamStore{walkErr: chain.ErrWalkUnsupported}, chain.ErrStreamNotFound, nil, 0, full},
		{"the stream has no HEAD", fakeStreamStore{walkErr: domain.ErrDocNotFound}, domain.ErrDocNotFound, nil, 0, walk},
		{"the visitor fails", fakeStreamStore{walk: []chain.TxBlob{garbage, garbage}}, nil, chain.ErrDecode, 1, walk},
		{"the walk visits nothing", fakeStreamStore{}, chain.ErrStreamNotFound, nil, 0, full},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := tc.store
			_, err := chain.Load(context.Background(), &store, streamTestPath, dec, chain.LoadOptions{})
			if (tc.wantIs == nil && err != tc.want) || (tc.wantIs != nil && !errors.Is(err, tc.wantIs)) || store.delivered != tc.wantVisits {
				t.Fatalf("Load = %v after %d visits, want %v%v after %d", err, store.delivered, tc.want, tc.wantIs, tc.wantVisits)
			}
			if !reflect.DeepEqual(store.calls, tc.wantCalls) {
				t.Errorf("store calls = %q, want %q", store.calls, tc.wantCalls)
			}
		})
	}
}

// TestStreamSourceHead checks that the full read of Load asks the head with
// one LoadStreamHead of its stream and takes the answer as it is: the hash,
// which the chain then starts at, "" for a stream without HEAD, the store's
// error.
func TestStreamSourceHead(t *testing.T) {
	t.Parallel()
	s := newTestStream(t)
	put := s.put(`{"a":0}`)
	for _, tc := range []struct {
		name    string
		store   fakeStreamStore
		want    string
		wantErr error
	}{
		{"a head", fakeStreamStore{head: put.hash, all: txBlobsOf(s.blobs)}, put.hash, nil},
		{"no HEAD", fakeStreamStore{}, "", chain.ErrStreamNotFound},
		{"the store fails", fakeStreamStore{headErr: errBoom}, "", errBoom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := tc.store
			entries, err := chain.Load(context.Background(), &store, streamTestPath, dec, chain.LoadOptions{})
			head := ""
			if len(entries) > 0 {
				head = entries[0].Hash
			}
			if head != tc.want || err != tc.wantErr {
				t.Fatalf("Load from the head = %q, %v; want %q, %v", head, err, tc.want, tc.wantErr)
			}
			if want := []string{"WalkStreamTxs " + streamTestPath, "LoadStreamHead " + streamTestPath}; !reflect.DeepEqual(store.calls[:2], want) {
				t.Errorf("store calls = %q, want %q first", store.calls, want)
			}
		})
	}
}

// TestStreamSourceAll checks that the full read of Load is one
// LoadStreamTxs of its stream, whose blobs it takes in the store's order
// (the chain links them by hash, whatever their order); that it stops at
// the first blob that does not decode and returns its error; and that the
// store's error comes back as it is, before any blob is decoded.
func TestStreamSourceAll(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newTestStream(t)
	one := s.put(`{"a":0}`)
	two := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	three := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	// Not in chain order: the full read must link what the store returns.
	blobs := txBlobsOf([]testBlob{two, one, three})
	never := func([]chain.Entry) bool { return false }

	store := &fakeStreamStore{head: s.head, all: blobs}
	entries, err := chain.Load(ctx, store, streamTestPath, dec, chain.LoadOptions{Until: never})
	if want := []string{three.hash, two.hash, one.hash}; err != nil || !equalStrings(hashes(entries), want) {
		t.Fatalf("Load read %q, %v; want every blob of the store, linked", hashes(entries), err)
	}
	garbage := chain.TxBlob{Path: streamTestPath + "/tx/9_put.txpb", Bytes: []byte{0xff, 0xff, 0xff}}
	broken := &fakeStreamStore{head: s.head, all: []chain.TxBlob{blobs[0], garbage, blobs[1], garbage}}
	if _, err := chain.Load(ctx, broken, streamTestPath, dec, chain.LoadOptions{Until: never}); !errors.Is(err, chain.ErrDecode) || !strings.Contains(err.Error(), garbage.Path) {
		t.Fatalf("Load over a blob that does not decode = %v, want %v naming %s", err, chain.ErrDecode, garbage.Path)
	}
	if want := []string{"WalkStreamTxs " + streamTestPath, "LoadStreamHead " + streamTestPath, "LoadStreamTxs " + streamTestPath}; !reflect.DeepEqual(store.calls, want) || !reflect.DeepEqual(broken.calls, want) {
		t.Errorf("store calls = %q and %q, want %q", store.calls, broken.calls, want)
	}

	failing := &fakeStreamStore{head: s.head, all: blobs, allErr: errBoom}
	counting := &countingDecoder{inner: dec}
	if _, err := chain.Load(ctx, failing, streamTestPath, counting, chain.LoadOptions{}); err != errBoom || counting.calls != 0 {
		t.Fatalf("Load over a failing store = %v after %d decodes, want %v before any", err, counting.calls, errBoom)
	}
}

// countingDecoder wraps a decoder and counts its calls.
//
// Concurrency: calls is a plain int; one goroutine per decoder.
type countingDecoder struct {
	inner chain.Decoder
	calls int
}

// Decode counts the call and hands it to inner.
func (d *countingDecoder) Decode(data []byte) (domain.Transaction, error) {
	d.calls++
	return d.inner.Decode(data)
}

// TestStreamSourceFeedsLoad checks a store under Load, as the doc reads use
// it: over a store that walks, Load links the chain from the walk
// alone; over a store whose walk visits nothing, it reads the HEAD and every
// transaction file instead, and returns the same entries: the chain from the
// head down to the newest self-contained transaction.
func TestStreamSourceFeedsLoad(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newTestStream(t)
	s.put(`{"a":0}`)
	s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	snap := s.snapshot(`{"a":1}`)
	p1 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	p2 := s.patch(`[{"op":"replace","path":"/a","value":3}]`)
	want := []string{p2.hash, p1.hash, snap.hash}

	walking := &fakeStreamStore{walk: txBlobsOf(s.newestFirst()), head: s.head, all: txBlobsOf(s.blobs)}
	lazy, err := chain.Load(ctx, walking, streamTestPath, dec, chain.LoadOptions{})
	if err != nil || !equalStrings(hashes(lazy), want) {
		t.Fatalf("Load over a store that walks = %v, %v; want %v", hashes(lazy), err, want)
	}
	if calls := []string{"WalkStreamTxs " + streamTestPath}; !reflect.DeepEqual(walking.calls, calls) || walking.delivered != len(want) {
		t.Errorf("store calls = %q after %d blobs, want %q after %d", walking.calls, walking.delivered, calls, len(want))
	}

	silent := &fakeStreamStore{head: s.head, all: txBlobsOf(s.blobs)}
	full, err := chain.Load(ctx, silent, streamTestPath, dec, chain.LoadOptions{})
	if err != nil || !reflect.DeepEqual(full, lazy) {
		t.Fatalf("Load over a store whose walk visits nothing = %v, %v; want %v", hashes(full), err, want)
	}
	if calls := []string{"WalkStreamTxs " + streamTestPath, "LoadStreamHead " + streamTestPath, "LoadStreamTxs " + streamTestPath}; !reflect.DeepEqual(silent.calls, calls) {
		t.Errorf("store calls = %q, want %q", silent.calls, calls)
	}
}
