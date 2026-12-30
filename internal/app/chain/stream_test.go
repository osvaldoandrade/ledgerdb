package chain_test

// Tests of NewStreamSource, the chain.Source that the use cases which read a
// stream through Load (the doc reads, the snapshot run of maintenance) build
// over their store: each method of the source is one call of one method of
// the store, for the stream the source was built for, and every answer of
// the store or of the visitor comes back as it is.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// streamTestPath is the stream every source of these tests is built for.
const streamTestPath = "documents/users/DOC_x"

// fakeStreamStore is a chain.StreamStore that answers from its fields and
// logs every call as "<method> <stream path>", so a test sees which method
// of the store each method of the source called, and for which stream;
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
func (f *fakeStreamStore) LoadStreamHead(_ context.Context, streamPath string) (string, error) {
	f.calls = append(f.calls, "LoadStreamHead "+streamPath)
	return f.head, f.headErr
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

// TestStreamSourceWalkDelegatesFromTheHead checks that Walk is one walk of
// the store, for the source's stream and with no options, so that it starts
// at the transaction the HEAD names; that visit gets the path and the bytes
// of each blob the store delivers, in its order; and that the visitor's stop
// reaches the store, which then delivers nothing more.
func TestStreamSourceWalkDelegatesFromTheHead(t *testing.T) {
	t.Parallel()
	blobs := []chain.TxBlob{
		{Path: streamTestPath + "/tx/3_patch.txpb", Bytes: []byte("three")},
		{Path: streamTestPath + "/tx/2_patch.txpb", Bytes: []byte("two")},
		{Path: streamTestPath + "/tx/1_put.txpb", Bytes: []byte("one")},
	}
	store := &fakeStreamStore{walk: blobs, head: "head-hash", all: blobs}
	var visited []chain.TxBlob
	err := chain.NewStreamSource(store, streamTestPath).Walk(context.Background(), func(path string, data []byte) (bool, error) {
		visited = append(visited, chain.TxBlob{Path: path, Bytes: data})
		return len(visited) == 2, nil
	})
	if err != nil || !reflect.DeepEqual(visited, blobs[:2]) {
		t.Fatalf("Walk visited %q, %v; want the first two blobs of the walk", visited, err)
	}
	if store.delivered != 2 {
		t.Errorf("the store delivered %d blobs; the visitor's stop must end its walk at 2", store.delivered)
	}
	if want := []string{"WalkStreamTxs " + streamTestPath}; !reflect.DeepEqual(store.calls, want) {
		t.Errorf("store calls = %q, want %q", store.calls, want)
	}
	if want := []chain.WalkOptions{{}}; !reflect.DeepEqual(store.walkOpts, want) {
		t.Errorf("walk options = %+v, want %+v (from the HEAD)", store.walkOpts, want)
	}
}

// TestStreamSourceWalkReturnsWhatTheWalkReturns checks that Walk adds
// nothing to the answer of the store's walk: the store's error, bare or
// wrapped, chain.ErrWalkUnsupported and domain.ErrDocNotFound included
// (Load and the doc services classify those by identity); the visitor's
// error, which the store's walk returns as it is; and nil from a walk that
// visits nothing, the walk of the doc tests' fakes, after which Load reads
// the whole stream.
func TestStreamSourceWalkReturnsWhatTheWalkReturns(t *testing.T) {
	t.Parallel()
	errVisit := errors.New("visit failed")
	wrapped := fmt.Errorf("walk %s: %w", streamTestPath, errBoom)
	blob := chain.TxBlob{Path: streamTestPath + "/tx/1_put.txpb", Bytes: []byte("one")}
	for _, tc := range []struct {
		name       string
		store      fakeStreamStore
		visitErr   error
		want       error
		wantVisits int
	}{
		{"the store fails", fakeStreamStore{walk: []chain.TxBlob{blob}, walkErr: errBoom}, nil, errBoom, 0},
		{"the store fails, wrapped", fakeStreamStore{walkErr: wrapped}, nil, wrapped, 0},
		{"the store cannot walk", fakeStreamStore{walkErr: chain.ErrWalkUnsupported}, nil, chain.ErrWalkUnsupported, 0},
		{"the stream has no HEAD", fakeStreamStore{walkErr: domain.ErrDocNotFound}, nil, domain.ErrDocNotFound, 0},
		{"the visitor fails", fakeStreamStore{walk: []chain.TxBlob{blob, blob}}, errVisit, errVisit, 1},
		{"the walk visits nothing", fakeStreamStore{}, nil, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := tc.store
			visits := 0
			err := chain.NewStreamSource(&store, streamTestPath).Walk(context.Background(), func(string, []byte) (bool, error) {
				visits++
				return false, tc.visitErr
			})
			if err != tc.want || visits != tc.wantVisits {
				t.Fatalf("Walk = %v after %d visits, want %v after %d", err, visits, tc.want, tc.wantVisits)
			}
			if want := []string{"WalkStreamTxs " + streamTestPath}; !reflect.DeepEqual(store.calls, want) {
				t.Errorf("store calls = %q, want %q", store.calls, want)
			}
		})
	}
}

// TestStreamSourceHead checks that Head is one LoadStreamHead of the
// source's stream whose answer comes back as it is: the hash, "" for a
// stream without HEAD, the store's error.
func TestStreamSourceHead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		store   fakeStreamStore
		want    string
		wantErr error
	}{
		{"a head", fakeStreamStore{head: "head-hash"}, "head-hash", nil},
		{"no HEAD", fakeStreamStore{}, "", nil},
		{"the store fails", fakeStreamStore{headErr: errBoom}, "", errBoom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := tc.store
			head, err := chain.NewStreamSource(&store, streamTestPath).Head(context.Background())
			if head != tc.want || err != tc.wantErr {
				t.Fatalf("Head = %q, %v; want %q, %v", head, err, tc.want, tc.wantErr)
			}
			if want := []string{"LoadStreamHead " + streamTestPath}; !reflect.DeepEqual(store.calls, want) {
				t.Errorf("store calls = %q, want %q", store.calls, want)
			}
		})
	}
}

// TestStreamSourceAll checks that All is one LoadStreamTxs of the source's
// stream, whose blobs it hands to visit in the store's order (it neither
// sorts nor links them); that it stops at the visitor's first error and
// returns it as it is; and that the store's error comes back as it is,
// before any visit.
func TestStreamSourceAll(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// Not in chain order: the source must not reorder what the store returns.
	blobs := []chain.TxBlob{
		{Path: streamTestPath + "/tx/2_patch.txpb", Bytes: []byte("two")},
		{Path: streamTestPath + "/tx/1_put.txpb", Bytes: []byte("one")},
		{Path: streamTestPath + "/tx/3_patch.txpb", Bytes: []byte("three")},
	}

	store := &fakeStreamStore{all: blobs}
	source := chain.NewStreamSource(store, streamTestPath)
	var visited []chain.TxBlob
	if err := source.All(ctx, func(path string, data []byte) error {
		visited = append(visited, chain.TxBlob{Path: path, Bytes: data})
		return nil
	}); err != nil || !reflect.DeepEqual(visited, blobs) {
		t.Fatalf("All visited %q, %v; want every blob in the store's order", visited, err)
	}
	errVisit := errors.New("visit failed")
	visited = nil
	if err := source.All(ctx, func(path string, data []byte) error {
		visited = append(visited, chain.TxBlob{Path: path, Bytes: data})
		if len(visited) == 2 {
			return errVisit
		}
		return nil
	}); err != errVisit || len(visited) != 2 {
		t.Fatalf("All with a failing visitor = %v after %d visits, want %v after 2", err, len(visited), errVisit)
	}
	if want := []string{"LoadStreamTxs " + streamTestPath, "LoadStreamTxs " + streamTestPath}; !reflect.DeepEqual(store.calls, want) {
		t.Errorf("store calls = %q, want %q", store.calls, want)
	}

	failing := &fakeStreamStore{all: blobs, allErr: errBoom}
	visits := 0
	if err := chain.NewStreamSource(failing, streamTestPath).All(ctx, func(string, []byte) error {
		visits++
		return nil
	}); err != errBoom || visits != 0 {
		t.Fatalf("All over a failing store = %v after %d visits, want %v before any", err, visits, errBoom)
	}
}

// TestStreamSourceFeedsLoad checks NewStreamSource under Load, as the doc
// reads use it: over a store that walks, Load links the chain from the walk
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
	lazy, err := chain.Load(ctx, chain.NewStreamSource(walking, streamTestPath), dec, sha, chain.LoadOptions{})
	if err != nil || !equalStrings(hashes(lazy), want) {
		t.Fatalf("Load over a store that walks = %v, %v; want %v", hashes(lazy), err, want)
	}
	if calls := []string{"WalkStreamTxs " + streamTestPath}; !reflect.DeepEqual(walking.calls, calls) || walking.delivered != len(want) {
		t.Errorf("store calls = %q after %d blobs, want %q after %d", walking.calls, walking.delivered, calls, len(want))
	}

	silent := &fakeStreamStore{head: s.head, all: txBlobsOf(s.blobs)}
	full, err := chain.Load(ctx, chain.NewStreamSource(silent, streamTestPath), dec, sha, chain.LoadOptions{})
	if err != nil || !reflect.DeepEqual(full, lazy) {
		t.Fatalf("Load over a store whose walk visits nothing = %v, %v; want %v", hashes(full), err, want)
	}
	if calls := []string{"WalkStreamTxs " + streamTestPath, "LoadStreamHead " + streamTestPath, "LoadStreamTxs " + streamTestPath}; !reflect.DeepEqual(silent.calls, calls) {
		t.Errorf("store calls = %q, want %q", silent.calls, calls)
	}
}
