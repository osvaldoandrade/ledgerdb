package chain_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// Tests of the one rule a lazy walk ends with (Follow.Linked) and of the
// one assembly of an index from the files of a stream (IndexBlobs).

// TestFollowLinkedRulesWhatAWalkLeaves checks the three answers of
// Follow.Linked for every way a walk ends: a chain it linked is the answer;
// a walk that ended first, or whose store cannot walk and said so with
// ErrWalkUnsupported, bare or wrapped, is no error and leaves the caller to
// read the whole stream, even when the Follow had linked its chain before
// the store said so; any other error comes back as it is.
func TestFollowLinkedRulesWhatAWalkLeaves(t *testing.T) {
	s := newTestStream(t)
	root := s.put(`{"a":0}`)
	head := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	wrapped := fmt.Errorf("store: %w", chain.ErrWalkUnsupported)
	failed := fmt.Errorf("read pack: %w", errBoom)

	for _, tc := range []struct {
		name       string
		visit      []testBlob
		walkErr    error
		wantLinked bool
		wantErr    error
	}{
		{"the walk linked the chain", []testBlob{head, root}, nil, true, nil},
		{"the walk ended before the parent", []testBlob{head}, nil, false, nil},
		{"the walk delivered nothing", nil, nil, false, nil},
		{"the store cannot walk", nil, chain.ErrWalkUnsupported, false, nil},
		{"the store cannot walk, wrapped", nil, wrapped, false, nil},
		{"the store cannot walk, after a chain was linked", []testBlob{head, root}, chain.ErrWalkUnsupported, false, nil},
		{"the walk failed", []testBlob{head}, failed, false, failed},
		{"the walk failed after the chain was linked", []testBlob{head, root}, errBoom, false, errBoom},
	} {
		f := chain.NewFollow(dec, sha, chain.FollowOptions{})
		for _, b := range tc.visit {
			if _, err := f.Visit(b.path, b.data); err != nil {
				t.Fatalf("%s: Visit: %v", tc.name, err)
			}
		}
		linked, err := f.Linked(tc.walkErr)
		if linked != tc.wantLinked || err != tc.wantErr {
			t.Errorf("%s: Linked = %v, %v; want %v, %v", tc.name, linked, err, tc.wantLinked, tc.wantErr)
		}
	}
}

// TestLoadEndsItsWalkWithLinked checks that Load follows the rule: over a
// source that cannot walk, bare or wrapped, it returns what the full read
// returns, the entries a walking source gives; over a walk that fails it
// returns the failure and reads nothing more.
func TestLoadEndsItsWalkWithLinked(t *testing.T) {
	ctx := context.Background()
	s := newTestStream(t)
	s.put(`{"a":0}`)
	s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	never := func([]chain.Entry) bool { return false }

	walked, err := chain.Load(ctx, sourceFor(s), dec, sha, chain.LoadOptions{Until: never})
	if err != nil || len(walked) != 3 {
		t.Fatalf("Load over a walk = %d entries, %v", len(walked), err)
	}
	for name, walkErr := range map[string]error{"bare": chain.ErrWalkUnsupported, "wrapped": fmt.Errorf("store: %w", chain.ErrWalkUnsupported)} {
		src := &charSource{walk: func(func(string, []byte) (bool, error)) error { return walkErr }, head: s.head, all: s.blobs}
		full, err := chain.Load(ctx, src, dec, sha, chain.LoadOptions{Until: never})
		if err != nil || !reflect.DeepEqual(full, walked) || src.allCalls != 1 {
			t.Errorf("%s: Load over a source that cannot walk = %v, %v after %d full read(s); want the walk's entries after 1", name, hashes(full), err, src.allCalls)
		}
	}
	src := &charSource{walk: func(func(string, []byte) (bool, error)) error { return errBoom }, head: s.head, all: s.blobs}
	if entries, err := chain.Load(ctx, src, dec, sha, chain.LoadOptions{}); !errors.Is(err, errBoom) || entries != nil || src.allCalls != 0 {
		t.Fatalf("Load over a failing walk = %v, %v after %d full read(s)", hashes(entries), err, src.allCalls)
	}
}

// TestIndexBlobsIndexesEveryFileInOrder checks that IndexBlobs gives the
// index a loop of Index.Add gives: every blob, in the order given, each
// under its content hash and with its path, and a chain that links from the
// head; and that no blob is an empty index, not an error.
func TestIndexBlobsIndexesEveryFileInOrder(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	s.snapshot(`{"a":1}`)
	blobs := make([]chain.TxBlob, len(s.blobs))
	for i, b := range s.blobs {
		blobs[i] = chain.TxBlob{Path: b.path, Bytes: b.data}
	}

	index, err := chain.IndexBlobs(blobs, dec, sha, chain.IndexOptions{Validate: true})
	if err != nil {
		t.Fatalf("IndexBlobs: %v", err)
	}
	want := indexOf(t, s, chain.IndexOptions{Validate: true})
	if !reflect.DeepEqual(index.Entries(), want.Entries()) || index.Len() != len(blobs) {
		t.Fatalf("IndexBlobs indexed %+v, want %+v", index.Entries(), want.Entries())
	}
	linked, err := index.Chain(s.head)
	if err != nil || len(linked) != len(blobs) {
		t.Fatalf("Chain of the index = %d entries, %v", len(linked), err)
	}

	empty, err := chain.IndexBlobs(nil, dec, sha, chain.IndexOptions{})
	if err != nil || empty == nil || empty.Len() != 0 {
		t.Fatalf("IndexBlobs of no blob = %v, %v", empty, err)
	}
}

// TestIndexBlobsStopsAtTheFirstBlobItRefuses checks the errors of IndexBlobs,
// which are Index.Add's as they are, for the first blob that fails, with no
// index: a file that does not decode names itself, a second file with the
// content of an earlier one is ErrDuplicateHash, and a transaction that
// does not validate is refused only when opts asks for the check.
func TestIndexBlobsStopsAtTheFirstBlobItRefuses(t *testing.T) {
	s := newTestStream(t)
	root := s.put(`{"a":0}`)
	good := chain.TxBlob{Path: root.path, Bytes: root.data}
	garbage := chain.TxBlob{Path: "tx/garbage.txpb", Bytes: []byte{0xff, 0xff, 0xff}}
	copyOfRoot := chain.TxBlob{Path: "tx/copy.txpb", Bytes: root.data}

	index, err := chain.IndexBlobs([]chain.TxBlob{good, garbage, copyOfRoot}, dec, sha, chain.IndexOptions{})
	if !errors.Is(err, chain.ErrDecode) || index != nil {
		t.Fatalf("IndexBlobs over a file that does not decode = %v, %v; want ErrDecode and no index", index, err)
	}
	index, err = chain.IndexBlobs([]chain.TxBlob{good, copyOfRoot, garbage}, dec, sha, chain.IndexOptions{})
	if !errors.Is(err, chain.ErrDuplicateHash) || err.Error() != "duplicate tx hash "+root.hash || index != nil {
		t.Fatalf("IndexBlobs over two files of one content = %v, %v", index, err)
	}

	codec := charCycleCodec()
	noID := []chain.TxBlob{{Path: "tx/4.txpb", Bytes: []byte("noid")}}
	if _, err := chain.IndexBlobs(noID, codec, codec, chain.IndexOptions{Validate: true}); !errors.Is(err, chain.ErrInvalidTx) {
		t.Fatalf("IndexBlobs with Validate over a tx without id = %v, want ErrInvalidTx", err)
	}
	if index, err := chain.IndexBlobs(noID, codec, codec, chain.IndexOptions{}); err != nil || index.Len() != 1 {
		t.Fatalf("IndexBlobs without Validate over a tx without id = %v, %v", index, err)
	}
}
