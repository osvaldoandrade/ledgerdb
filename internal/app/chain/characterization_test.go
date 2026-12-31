package chain_test

// Characterization tests: they pin what package chain does today, error text
// by error text and result by result, so that a refactor of its structure and
// comments cannot change what the read path, maintenance, integrity
// verification and disaster recovery observe. New helpers carry the prefix
// "char"; everything else comes from helpers_test.go and chain_test.go.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// charSource is a chain.StreamStore of one stream whose three methods are
// scripted, so a test can make the head and the full read fail (memSource
// cannot) and count the calls. It names no stream: every path is its one
// stream.
//
// Concurrency: no lock; one goroutine per source.
type charSource struct {
	walk      func(visit func(string, []byte) (bool, error)) error
	head      string
	headErr   error
	all       []testBlob
	allErr    error
	headCalls int
	allCalls  int
}

// WalkStreamTxs runs the scripted walk, or answers chain.ErrWalkUnsupported
// when there is none.
func (c *charSource) WalkStreamTxs(_ context.Context, _ string, _ chain.WalkOptions, visit func(chain.TxBlob) (bool, error)) error {
	if c.walk == nil {
		return chain.ErrWalkUnsupported
	}
	return c.walk(func(path string, data []byte) (bool, error) {
		return visit(chain.TxBlob{Path: path, Bytes: data})
	})
}

// LoadStreamHead counts the call and returns the scripted head and error.
func (c *charSource) LoadStreamHead(context.Context, string) (string, int64, error) {
	c.headCalls++
	return c.head, 0, c.headErr
}

// LoadStreamTxs counts the call and returns all in order, with allErr: a
// store returns its blobs or its error.
//
// Time: O(n) | Space: O(n), where n is len(all).
func (c *charSource) LoadStreamTxs(context.Context, string) ([]chain.TxBlob, error) {
	c.allCalls++
	if c.allErr != nil {
		return nil, c.allErr
	}
	return txBlobsOf(c.all), nil
}

// charWalkOf returns a walk function that delivers blobs in the given order
// and stops when the visitor asks to, or with the visitor's error.
//
// Time: O(v·c) | Space: O(1) per walk, where v is the number of blobs
// delivered and c the cost of one call of the visitor.
func charWalkOf(blobs ...testBlob) func(func(string, []byte) (bool, error)) error {
	return func(visit func(string, []byte) (bool, error)) error {
		for _, b := range blobs {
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
}

// charEntryOf is the entry a blob of a testStream must become.
func charEntryOf(b testBlob) chain.Entry {
	return chain.Entry{Hash: b.hash, Path: b.path, Tx: b.tx}
}

// charCycleCodec decodes two patches that name each other as parent, which
// real sha256 links cannot produce, plus a blob that hashes but never decodes.
func charCycleCodec() mapCodec {
	return mapCodec{
		txs: map[string]domain.Transaction{
			"a":    {TxID: "a", Timestamp: 1, Collection: "c", DocID: "d", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "hb"},
			"b":    {TxID: "b", Timestamp: 2, Collection: "c", DocID: "d", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "ha"},
			"self": {TxID: "s", Timestamp: 3, Collection: "c", DocID: "d", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "hs"},
			// A patch without tx id: it decodes and fails domain validation.
			"noid": {Timestamp: 4, Collection: "c", DocID: "d", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "hx"},
			// A patch whose parent never decodes.
			"top": {TxID: "t", Timestamp: 5, Collection: "c", DocID: "d", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "hbad"},
		},
		hashes: map[string]string{"a": "ha", "b": "hb", "self": "hs", "noid": "hnoid", "top": "htop", "bad": "hbad"},
	}
}

// TestCharSentinelErrorTexts pins the text of every exported error of the
// package. The CLI and the SDK print these texts and issue messages embed
// them (integrity and maintenance issues, restore reports); a refactor that
// rewords one changes output callers can see.
func TestCharSentinelErrorTexts(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{chain.ErrDecode, "decode tx"},
		{chain.ErrInvalidTx, "invalid tx"},
		{chain.ErrDuplicateHash, "duplicate tx hash"},
		{chain.ErrCycle, "cycle detected"},
		{chain.ErrMissingTx, "missing tx"},
		{chain.ErrStreamNotFound, "stream not found"},
		{chain.ErrNoTxs, "no tx blobs found"},
		{chain.ErrWalkUnsupported, "lazy stream walk not supported"},
		{chain.ErrPatcherRequired, "patcher not configured"},
		{chain.ErrPatchWithoutBase, "patch without base document"},
		{chain.ErrMergeWithoutBase, "merge patch without base document"},
		{chain.ErrPatchAfterDelete, "patch applied to a deleted document"},
	}
	for i, tc := range cases {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("sentinel %d: text %q, want %q", i, got, tc.want)
		}
		for j, other := range cases {
			if i != j && errors.Is(tc.err, other.err) {
				t.Errorf("%q must not match %q", tc.want, other.want)
			}
		}
	}
}

// TestCharIsStructuralTruthTable pins which errors IsStructural accepts: a
// duplicate, a cycle and a dangling parent, bare or wrapped, and nothing
// else. IssueOf, with which integrity and maintenance classify a stream,
// uses it to tell "chain_invalid" from "tx_read"; a refactor that moves an
// error into or out of the set changes issue codes.
func TestCharIsStructuralTruthTable(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{chain.ErrDuplicateHash, true},
		{chain.ErrCycle, true},
		{chain.ErrMissingTx, true},
		{fmt.Errorf("stream x: %w", chain.ErrCycle), true},
		{chain.ErrDecode, false},
		{chain.ErrInvalidTx, false},
		{chain.ErrStreamNotFound, false},
		{chain.ErrNoTxs, false},
		{chain.ErrWalkUnsupported, false},
		{chain.ErrPatcherRequired, false},
		{chain.ErrPatchWithoutBase, false},
		{chain.ErrMergeWithoutBase, false},
		{chain.ErrPatchAfterDelete, false},
		{errors.New("missing tx"), false},
		{nil, false},
	}
	for _, tc := range cases {
		if got := chain.IsStructural(tc.err); got != tc.want {
			t.Errorf("IsStructural(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// TestCharIndexResultsOnAFixedChain pins everything an Index returns for a
// put followed by two patches: the entry of each Add, Len, Get for a known
// and an unknown hash, Entries in the order of the adds, and Chain from the
// head back to the root. It also pins that Chain("") is an empty chain
// without an error. A refactor of the index (other containers, another
// iteration order) must keep these values.
func TestCharIndexResultsOnAFixedChain(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":1}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":3}]`)

	index := chain.NewIndex(dec, chain.IndexOptions{Validate: true})
	if index.Len() != 0 || len(index.Entries()) != 0 {
		t.Fatalf("a new index must be empty, got Len=%d Entries=%v", index.Len(), index.Entries())
	}
	// Added out of chain order on purpose: Entries keeps the add order.
	for _, b := range []testBlob{b2, b3, b1} {
		got, err := index.Add(b.path, b.data)
		if err != nil {
			t.Fatalf("Add %s: %v", b.path, err)
		}
		if want := charEntryOf(b); !reflect.DeepEqual(got, want) {
			t.Fatalf("Add returned %+v, want %+v", got, want)
		}
	}
	if index.Len() != 3 {
		t.Fatalf("Len = %d, want 3", index.Len())
	}
	if got, want := index.Entries(), []chain.Entry{charEntryOf(b2), charEntryOf(b3), charEntryOf(b1)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Entries = %+v, want the add order %+v", got, want)
	}
	if got, ok := index.Get(b2.hash); !ok || !reflect.DeepEqual(got, charEntryOf(b2)) {
		t.Fatalf("Get(known) = %+v, %v", got, ok)
	}
	if got, ok := index.Get("0000"); ok || !reflect.DeepEqual(got, chain.Entry{}) {
		t.Fatalf("Get(unknown) = %+v, %v, want the zero entry and false", got, ok)
	}

	full, err := index.Chain(b3.hash)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	if want := []chain.Entry{charEntryOf(b3), charEntryOf(b2), charEntryOf(b1)}; !reflect.DeepEqual(full, want) {
		t.Fatalf("Chain = %+v, want %+v", full, want)
	}
	// A chain can start at any indexed tx, not only at the stream head.
	middle, err := index.Chain(b2.hash)
	if err != nil || !reflect.DeepEqual(middle, []chain.Entry{charEntryOf(b2), charEntryOf(b1)}) {
		t.Fatalf("Chain(middle) = %+v, %v", middle, err)
	}
	empty, err := index.Chain("")
	if err != nil || empty != nil {
		t.Fatalf("Chain(\"\") = %+v, %v, want a nil chain and no error", empty, err)
	}
}

// TestCharIndexAddErrors pins the exact error of every way Add can fail and
// that a failed Add records nothing: the text with and without a path, the
// two errors each failure matches with errors.Is (the kind and its cause),
// the zero entry returned, and that the first of two files with the same
// content keeps its place. Verify and snapshot print these texts as issue
// messages.
func TestCharIndexAddErrors(t *testing.T) {
	codec := charCycleCodec()

	t.Run("decode", func(t *testing.T) {
		index := chain.NewIndex(codec, chain.IndexOptions{Validate: true})
		for _, tc := range []struct{ path, want string }{
			{"tx/garbage.txpb", "decode tx tx/garbage.txpb: undecodable"},
			{"", "decode tx: undecodable"},
		} {
			entry, err := index.Add(tc.path, []byte("bad"))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("path %q: error %q, want %q", tc.path, err, tc.want)
			}
			if !errors.Is(err, chain.ErrDecode) || errors.Is(err, chain.ErrInvalidTx) || chain.IsStructural(err) {
				t.Fatalf("path %q: %v must match ErrDecode only", tc.path, err)
			}
			if !reflect.DeepEqual(entry, chain.Entry{}) || index.Len() != 0 {
				t.Fatalf("path %q: a failed Add returned %+v and left Len=%d", tc.path, entry, index.Len())
			}
		}
	})

	t.Run("the cause of a decode error stays in the chain", func(t *testing.T) {
		index := chain.NewIndex(dec, chain.IndexOptions{})
		_, cause := dec.Decode([]byte{0xff, 0xff, 0xff})
		if cause == nil {
			t.Fatal("the fixture must not decode")
		}
		_, err := index.Add("tx/garbage.txpb", []byte{0xff, 0xff, 0xff})
		// protobuf-go varies the spelling of its own messages on purpose, so
		// the expected text is built from the decoder's error of this run.
		if want := "decode tx tx/garbage.txpb: " + cause.Error(); err == nil || err.Error() != want {
			t.Fatalf("error %q, want %q", err, want)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct{ path, want string }{
			{"tx/4_patch.txpb", "invalid tx tx/4_patch.txpb: tx id is required"},
			{"", "invalid tx: tx id is required"},
		} {
			index := chain.NewIndex(codec, chain.IndexOptions{Validate: true})
			entry, err := index.Add(tc.path, []byte("noid"))
			if err == nil || err.Error() != tc.want {
				t.Fatalf("path %q: error %q, want %q", tc.path, err, tc.want)
			}
			if !errors.Is(err, chain.ErrInvalidTx) || !errors.Is(err, domain.ErrTxIDRequired) || errors.Is(err, chain.ErrDecode) {
				t.Fatalf("path %q: %v must match ErrInvalidTx and the validation error", tc.path, err)
			}
			if !reflect.DeepEqual(entry, chain.Entry{}) || index.Len() != 0 {
				t.Fatalf("path %q: a failed Add returned %+v and left Len=%d", tc.path, entry, index.Len())
			}
		}
		// Without Validate the same tx is indexed: readers keep a document
		// readable as long as its chain links.
		index := chain.NewIndex(codec, chain.IndexOptions{})
		entry, err := index.Add("tx/4_patch.txpb", []byte("noid"))
		if err != nil || entry.Hash != codec.real("hnoid") || index.Len() != 1 {
			t.Fatalf("Validate off: entry %+v, err %v, Len %d", entry, err, index.Len())
		}
	})

	t.Run("duplicate", func(t *testing.T) {
		index := chain.NewIndex(codec, chain.IndexOptions{Validate: true})
		if _, err := index.Add("tx/1.txpb", []byte("a")); err != nil {
			t.Fatalf("Add: %v", err)
		}
		entry, err := index.Add("tx/copy.txpb", []byte("a"))
		if want := "duplicate tx hash " + codec.real("ha"); err == nil || err.Error() != want {
			t.Fatalf("error %q, want %q", err, want)
		}
		if !errors.Is(err, chain.ErrDuplicateHash) || !chain.IsStructural(err) {
			t.Fatalf("%v must match ErrDuplicateHash", err)
		}
		if !reflect.DeepEqual(entry, chain.Entry{}) || index.Len() != 1 {
			t.Fatalf("a rejected duplicate returned %+v and left Len=%d", entry, index.Len())
		}
		// The first file keeps its place.
		if got, _ := index.Get(codec.real("ha")); got.Path != "tx/1.txpb" {
			t.Fatalf("the duplicate replaced the first entry: %+v", got)
		}
	})
}

// TestCharIndexChainErrors pins the text of the two ways Chain can fail, the
// hash each one names, and the nil chain returned with the error: a dangling
// parent names the missing parent, a head that is not indexed names the head,
// and a cycle names the hash at which the walk came back. Verify reports
// these texts under the code "chain_invalid".
func TestCharIndexChainErrors(t *testing.T) {
	codec := charCycleCodec()
	index := chain.NewIndex(codec, chain.IndexOptions{})
	for _, raw := range []string{"a", "b", "self", "top"} {
		if _, err := index.Add("tx/"+raw, []byte(raw)); err != nil {
			t.Fatalf("Add %s: %v", raw, err)
		}
	}
	cases := []struct {
		name, head, want string
		is               error
	}{
		{"cycle of two", codec.real("ha"), "cycle detected at " + codec.real("ha"), chain.ErrCycle},
		{"cycle entered from the other side", codec.real("hb"), "cycle detected at " + codec.real("hb"), chain.ErrCycle},
		{"tx that is its own parent", codec.real("hs"), "cycle detected at " + codec.real("hs"), chain.ErrCycle},
		{"dangling parent", codec.real("htop"), "missing tx " + codec.real("hbad"), chain.ErrMissingTx},
		{"head not indexed", "hnone", "missing tx hnone", chain.ErrMissingTx},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entries, err := index.Chain(tc.head)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("error %q, want %q", err, tc.want)
			}
			if !errors.Is(err, tc.is) || !chain.IsStructural(err) {
				t.Fatalf("%v must match %v and be structural", err, tc.is)
			}
			if entries != nil {
				t.Fatalf("a failed Chain returned entries %+v", entries)
			}
		})
	}
}

// TestCharFollowResultsOnAFixedChain pins the life of a Follow fed newest
// first with default options (nil Until, no expected head): what each Visit
// returns, and Entries, Complete and Visited after each step. It stops at the
// newest self-contained tx, and once resolved it answers stop without
// counting further blobs. Every rebuild of a document from its stream (a get
// or a patch without a usable state entry, a snapshot) goes through this.
func TestCharFollowResultsOnAFixedChain(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	snap := s.snapshot(`{"a":1}`)
	p1 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	p2 := s.patch(`[{"op":"replace","path":"/a","value":3}]`)

	follow := chain.NewFollow(dec, chain.FollowOptions{})
	if follow.Complete() || follow.Visited() != 0 || follow.Entries() != nil {
		t.Fatalf("a new Follow must be empty: complete=%v visited=%d entries=%+v", follow.Complete(), follow.Visited(), follow.Entries())
	}
	steps := []struct {
		blob     testBlob
		stop     bool
		entries  int
		complete bool
	}{
		{p2, false, 1, false},
		{p1, false, 2, false},
		{snap, true, 3, true},
	}
	for i, step := range steps {
		stop, err := follow.Visit(step.blob.path, step.blob.data)
		if err != nil || stop != step.stop {
			t.Fatalf("visit %d: stop=%v err=%v, want stop=%v", i, stop, err, step.stop)
		}
		if len(follow.Entries()) != step.entries || follow.Complete() != step.complete || follow.Visited() != i+1 {
			t.Fatalf("visit %d: entries=%d complete=%v visited=%d", i, len(follow.Entries()), follow.Complete(), follow.Visited())
		}
	}
	want := []chain.Entry{charEntryOf(p2), charEntryOf(p1), charEntryOf(snap)}
	if got := follow.Entries(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Entries = %+v, want %+v", got, want)
	}

	// A resolved Follow ignores what comes next: it answers stop, keeps its
	// entries and does not count the blob.
	stop, err := follow.Visit(s.blobs[0].path, s.blobs[0].data)
	if !stop || err != nil || follow.Visited() != 3 || !reflect.DeepEqual(follow.Entries(), want) {
		t.Fatalf("visit after completion: stop=%v err=%v visited=%d entries=%d", stop, err, follow.Visited(), len(follow.Entries()))
	}

	// A chain without self-contained tx above the root ends at the root.
	plain := newTestStream(t)
	root := plain.put(`{"a":0}`)
	rootOnly := chain.NewFollow(dec, chain.FollowOptions{})
	if stop, err := rootOnly.Visit(root.path, root.data); !stop || err != nil || !rootOnly.Complete() {
		t.Fatalf("root: stop=%v err=%v complete=%v", stop, err, rootOnly.Complete())
	}
}

// TestCharFollowKeepsUnlinkedBlobsAside pins how a Follow treats blobs that
// are not the link it needs next: they wait, they never enter Entries unless
// the chain reaches them, a second copy of the same content does not replace
// the first one (the entry keeps the path seen first), and every delivered
// blob counts in Visited. Lazy reads depend on this when file names are out
// of chain order (clock skew between writers).
func TestCharFollowKeepsUnlinkedBlobsAside(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	orphan := newTestStream(t).put(`{"orphan":true}`)

	follow := chain.NewFollow(dec, chain.FollowOptions{})
	visits := []struct {
		path    string
		data    []byte
		stop    bool
		entries int
	}{
		{b3.path, b3.data, false, 1},              // the head: linked
		{orphan.path, orphan.data, false, 1},      // never linked
		{"tx/first-copy.txpb", b1.data, false, 1}, // the root, two links early
		{"tx/second-copy.txpb", b1.data, false, 1},
		{b2.path, b2.data, true, 3}, // links b2, then the waiting root
	}
	for i, v := range visits {
		stop, err := follow.Visit(v.path, v.data)
		if err != nil || stop != v.stop || len(follow.Entries()) != v.entries {
			t.Fatalf("visit %d: stop=%v err=%v entries=%d, want stop=%v entries=%d", i, stop, err, len(follow.Entries()), v.stop, v.entries)
		}
	}
	rootEntry := charEntryOf(b1)
	rootEntry.Path = "tx/first-copy.txpb"
	want := []chain.Entry{charEntryOf(b3), charEntryOf(b2), rootEntry}
	if got := follow.Entries(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Entries = %+v, want %+v", got, want)
	}
	if follow.Visited() != 5 || !follow.Complete() {
		t.Fatalf("visited=%d complete=%v, want 5 and true", follow.Visited(), follow.Complete())
	}
}

// TestCharFollowExpectedHead pins the Head option: the chain starts at the tx
// with that hash wherever the walk delivers it, newer blobs are left out, and
// a walk that never delivers it leaves the Follow unresolved with no entries
// (the caller then falls back to a full load). Writers use it to read the
// chain of the head they are about to replace.
func TestCharFollowExpectedHead(t *testing.T) {
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)

	follow := chain.NewFollow(dec, chain.FollowOptions{Head: b2.hash})
	if stop, err := follow.Visit(b3.path, b3.data); stop || err != nil || len(follow.Entries()) != 0 {
		t.Fatalf("a blob newer than the expected head must wait: stop=%v err=%v entries=%d", stop, err, len(follow.Entries()))
	}
	if stop, err := follow.Visit(b2.path, b2.data); stop || err != nil {
		t.Fatalf("expected head: stop=%v err=%v", stop, err)
	}
	if stop, err := follow.Visit(b1.path, b1.data); !stop || err != nil {
		t.Fatalf("root: stop=%v err=%v", stop, err)
	}
	if got, want := follow.Entries(), []chain.Entry{charEntryOf(b2), charEntryOf(b1)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Entries = %+v, want %+v", got, want)
	}

	missing := chain.NewFollow(dec, chain.FollowOptions{Head: "not-in-the-stream"})
	for _, b := range []testBlob{b3, b2, b1} {
		if stop, err := missing.Visit(b.path, b.data); stop || err != nil {
			t.Fatalf("unknown head: stop=%v err=%v", stop, err)
		}
	}
	if missing.Complete() || missing.Entries() != nil || missing.Visited() != 3 {
		t.Fatalf("unknown head: complete=%v entries=%+v visited=%d", missing.Complete(), missing.Entries(), missing.Visited())
	}
}

// TestCharFollowUntilSeesNewestFirstPrefixes pins the contract of a custom
// Until: it is asked after each linked entry with the entries linked so far,
// newest first, and the walk ends at the first true. `doc log` and revert
// pass their own limit here.
func TestCharFollowUntilSeesNewestFirstPrefixes(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	b3 := s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	b4 := s.patch(`[{"op":"replace","path":"/a","value":3}]`)

	var seen [][]string
	follow := chain.NewFollow(dec, chain.FollowOptions{Until: func(entries []chain.Entry) bool {
		seen = append(seen, hashes(entries))
		return len(entries) == 3
	}})
	for i, b := range s.newestFirst() {
		stop, err := follow.Visit(b.path, b.data)
		if err != nil {
			t.Fatalf("visit %d: %v", i, err)
		}
		if stop != (i >= 2) {
			t.Fatalf("visit %d: stop=%v", i, stop)
		}
	}
	wantSeen := [][]string{{b4.hash}, {b4.hash, b3.hash}, {b4.hash, b3.hash, b2.hash}}
	if !reflect.DeepEqual(seen, wantSeen) {
		t.Fatalf("Until saw %v, want %v", seen, wantSeen)
	}
	if got := hashes(follow.Entries()); !equalStrings(got, wantSeen[2]) || !follow.Complete() {
		t.Fatalf("entries %v complete=%v", got, follow.Complete())
	}
	// The blob delivered after Until fired was not counted.
	if follow.Visited() != 3 {
		t.Fatalf("visited = %d, want 3", follow.Visited())
	}
}

// TestCharFollowErrors pins the error and the stop flag of every failing
// Visit: a head that does not decode, a waiting blob that does not decode
// (reported when the chain reaches it, under its own path), a tx that fails
// validation, and a cycle. A lazy read returns these errors as they are, so
// their text reaches the caller.
func TestCharFollowErrors(t *testing.T) {
	codec := charCycleCodec()

	t.Run("head does not decode", func(t *testing.T) {
		follow := chain.NewFollow(codec, chain.FollowOptions{})
		stop, err := follow.Visit("tx/9.txpb", []byte("bad"))
		if !stop || err == nil || err.Error() != "decode tx tx/9.txpb: undecodable" || !errors.Is(err, chain.ErrDecode) {
			t.Fatalf("stop=%v err=%q", stop, err)
		}
		if follow.Complete() || len(follow.Entries()) != 0 {
			t.Fatalf("a failed Follow must stay unresolved: complete=%v entries=%+v", follow.Complete(), follow.Entries())
		}
	})

	t.Run("waiting parent does not decode", func(t *testing.T) {
		follow := chain.NewFollow(codec, chain.FollowOptions{Head: codec.real("htop")})
		if stop, err := follow.Visit("tx/parent.txpb", []byte("bad")); stop || err != nil {
			t.Fatalf("a blob that is not needed yet must not be decoded: stop=%v err=%v", stop, err)
		}
		stop, err := follow.Visit("tx/top.txpb", []byte("top"))
		if !stop || err == nil || err.Error() != "decode tx tx/parent.txpb: undecodable" {
			t.Fatalf("stop=%v err=%q", stop, err)
		}
		if got := follow.Entries(); len(got) != 1 || got[0].Hash != codec.real("htop") {
			t.Fatalf("entries linked before the failure: %+v", got)
		}
	})

	t.Run("validation", func(t *testing.T) {
		follow := chain.NewFollow(codec, chain.FollowOptions{Validate: true})
		stop, err := follow.Visit("tx/4.txpb", []byte("noid"))
		if !stop || err == nil || err.Error() != "invalid tx tx/4.txpb: tx id is required" {
			t.Fatalf("stop=%v err=%q", stop, err)
		}
		if !errors.Is(err, chain.ErrInvalidTx) || !errors.Is(err, domain.ErrTxIDRequired) {
			t.Fatalf("%v must match ErrInvalidTx and its cause", err)
		}
		// Validate off: the same tx links.
		lenient := chain.NewFollow(codec, chain.FollowOptions{})
		if stop, err := lenient.Visit("tx/4.txpb", []byte("noid")); stop || err != nil || len(lenient.Entries()) != 1 {
			t.Fatalf("Validate off: stop=%v err=%v entries=%d", stop, err, len(lenient.Entries()))
		}
	})

	t.Run("cycle", func(t *testing.T) {
		follow := chain.NewFollow(codec, chain.FollowOptions{})
		for _, raw := range []string{"a", "b"} {
			if stop, err := follow.Visit("tx/"+raw, []byte(raw)); stop || err != nil {
				t.Fatalf("visit %s: stop=%v err=%v", raw, stop, err)
			}
		}
		stop, err := follow.Visit("tx/a-again", []byte("a"))
		if !stop || err == nil || err.Error() != "cycle detected at "+codec.real("ha") || !errors.Is(err, chain.ErrCycle) {
			t.Fatalf("stop=%v err=%q", stop, err)
		}
	})
}

// TestCharLoadFallbackErrors pins what Load returns when the full read (the
// path taken when the store cannot walk, or the walk does not resolve the
// chain) fails: the source's own errors unchanged, ErrStreamNotFound for a
// stream without HEAD, ErrNoTxs for a HEAD without tx files, and the index
// errors with their text. It also pins that an expected head spares the HEAD
// read. The doc services map these errors to "document not found" and to CLI
// exit codes by identity.
func TestCharLoadFallbackErrors(t *testing.T) {
	ctx := context.Background()
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	headBoom := errors.New("read HEAD: boom")
	allBoom := errors.New("read tx tree: boom")

	t.Run("head read fails", func(t *testing.T) {
		src := &charSource{headErr: headBoom, all: s.blobs}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != headBoom || entries != nil || src.allCalls != 0 {
			t.Fatalf("entries=%+v err=%v allCalls=%d", entries, err, src.allCalls)
		}
	})
	t.Run("no HEAD", func(t *testing.T) {
		src := &charSource{all: s.blobs}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != chain.ErrStreamNotFound || entries != nil || src.allCalls != 0 {
			t.Fatalf("entries=%+v err=%v allCalls=%d", entries, err, src.allCalls)
		}
	})
	t.Run("tx read fails", func(t *testing.T) {
		src := &charSource{head: s.head, all: s.blobs, allErr: allBoom}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != allBoom || entries != nil {
			t.Fatalf("entries=%+v err=%v", entries, err)
		}
	})
	t.Run("HEAD without tx files", func(t *testing.T) {
		src := &charSource{head: s.head}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != chain.ErrNoTxs || entries != nil {
			t.Fatalf("entries=%+v err=%v", entries, err)
		}
	})
	t.Run("parent missing", func(t *testing.T) {
		src := &charSource{head: s.head, all: []testBlob{b2}}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err == nil || err.Error() != "missing tx "+b1.hash || !errors.Is(err, chain.ErrMissingTx) || entries != nil {
			t.Fatalf("entries=%+v err=%q", entries, err)
		}
	})
	t.Run("two files with the same content", func(t *testing.T) {
		src := &charSource{head: s.head, all: []testBlob{b1, b2, {path: "tx/copy.txpb", data: b1.data}}}
		_, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err == nil || err.Error() != "duplicate tx hash "+b1.hash || !errors.Is(err, chain.ErrDuplicateHash) {
			t.Fatalf("err=%q", err)
		}
	})
	t.Run("expected head is not read from the source", func(t *testing.T) {
		src := &charSource{headErr: headBoom, all: s.blobs}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{Head: b2.hash})
		if err != nil || !equalStrings(hashes(entries), []string{b2.hash, b1.hash}) || src.headCalls != 0 {
			t.Fatalf("entries=%v err=%v headCalls=%d", hashes(entries), err, src.headCalls)
		}
		_, err = chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{Head: "feed"})
		if err == nil || err.Error() != "missing tx feed" {
			t.Fatalf("unknown expected head: err=%q", err)
		}
	})
	t.Run("invalid tx with Validate", func(t *testing.T) {
		codec := charCycleCodec()
		src := &charSource{head: codec.real("hnoid"), all: []testBlob{{path: "tx/4.txpb", data: []byte("noid")}}}
		_, err := chain.Load(ctx, src, streamTestPath, codec, chain.LoadOptions{Validate: true})
		if err == nil || err.Error() != "invalid tx tx/4.txpb: tx id is required" {
			t.Fatalf("err=%q", err)
		}
		// Without Validate the chain loads and then misses its parent.
		_, err = chain.Load(ctx, src, streamTestPath, codec, chain.LoadOptions{})
		if err == nil || err.Error() != "missing tx hx" {
			t.Fatalf("Validate off: err=%q", err)
		}
	})
}

// TestCharLoadLazyWalkErrors pins how Load reacts to what the lazy walk
// returns: an error of the walk or of a linked blob is returned as it is and
// the stream is NOT read again in full; only ErrWalkUnsupported (bare or
// wrapped) and a walk that ends unresolved fall back to the full read. A
// refactor that retried on every error would hide corruption behind a slower
// path, and one that stopped retrying would break stores that cannot walk.
func TestCharLoadLazyWalkErrors(t *testing.T) {
	ctx := context.Background()
	s := newTestStream(t)
	b1 := s.put(`{"a":0}`)
	b2 := s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	walkBoom := errors.New("walk: boom")

	t.Run("walk error", func(t *testing.T) {
		src := &charSource{walk: func(func(string, []byte) (bool, error)) error { return walkBoom }, head: s.head, all: s.blobs}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != walkBoom || entries != nil || src.allCalls != 0 || src.headCalls != 0 {
			t.Fatalf("entries=%+v err=%v all=%d head=%d", entries, err, src.allCalls, src.headCalls)
		}
	})
	t.Run("linked blob does not decode", func(t *testing.T) {
		codec := charCycleCodec()
		src := &charSource{walk: charWalkOf(testBlob{path: "tx/9.txpb", data: []byte("bad")}), head: codec.real("hbad")}
		entries, err := chain.Load(ctx, src, streamTestPath, codec, chain.LoadOptions{})
		if err == nil || err.Error() != "decode tx tx/9.txpb: undecodable" || entries != nil || src.allCalls != 0 {
			t.Fatalf("entries=%+v err=%q all=%d", entries, err, src.allCalls)
		}
	})
	t.Run("cycle", func(t *testing.T) {
		codec := charCycleCodec()
		a, b := testBlob{path: "tx/a", data: []byte("a")}, testBlob{path: "tx/b", data: []byte("b")}
		src := &charSource{walk: charWalkOf(a, b, a), head: codec.real("ha")}
		_, err := chain.Load(ctx, src, streamTestPath, codec, chain.LoadOptions{})
		if err == nil || err.Error() != "cycle detected at "+codec.real("ha") || src.allCalls != 0 {
			t.Fatalf("err=%q all=%d", err, src.allCalls)
		}
	})
	t.Run("wrapped ErrWalkUnsupported falls back", func(t *testing.T) {
		src := &charSource{
			walk: func(func(string, []byte) (bool, error)) error {
				return fmt.Errorf("store: %w", chain.ErrWalkUnsupported)
			},
			head: s.head, all: s.blobs,
		}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != nil || !equalStrings(hashes(entries), []string{b2.hash, b1.hash}) || src.allCalls != 1 || src.headCalls != 1 {
			t.Fatalf("entries=%v err=%v all=%d head=%d", hashes(entries), err, src.allCalls, src.headCalls)
		}
	})
	t.Run("unresolved walk falls back", func(t *testing.T) {
		src := &charSource{walk: charWalkOf(b2), head: s.head, all: s.blobs}
		entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
		if err != nil || !reflect.DeepEqual(entries, []chain.Entry{charEntryOf(b2), charEntryOf(b1)}) || src.allCalls != 1 {
			t.Fatalf("entries=%+v err=%v all=%d", entries, err, src.allCalls)
		}
	})
	t.Run("empty walk of a stream without HEAD", func(t *testing.T) {
		src := &charSource{walk: charWalkOf()}
		if _, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{}); err != chain.ErrStreamNotFound {
			t.Fatalf("err=%v, want ErrStreamNotFound", err)
		}
	})
}

// TestCharTrim pins where Trim cuts a newest-first chain: right after the
// first entry for which the limit fires, the whole chain when it never fires,
// and nothing for an empty chain. The full read uses it to return exactly
// what the lazy walk would have returned.
func TestCharTrim(t *testing.T) {
	s := newTestStream(t)
	s.put(`{"a":0}`)
	s.patch(`[{"op":"replace","path":"/a","value":1}]`)
	s.snapshot(`{"a":1}`)
	s.patch(`[{"op":"replace","path":"/a","value":2}]`)
	full := mustChain(t, s) // patch, snapshot, patch, put

	never := func([]chain.Entry) bool { return false }
	always := func([]chain.Entry) bool { return true }
	atTwo := func(entries []chain.Entry) bool { return len(entries) == 2 }
	cases := []struct {
		name  string
		chain []chain.Entry
		until func([]chain.Entry) bool
		want  int
	}{
		{"default limit stops at the snapshot", full, chain.StopAtSelfContained, 2},
		{"never", full, never, 4},
		{"always", full, always, 1},
		{"count", full, atTwo, 2},
		{"empty chain", nil, always, 0},
	}
	for _, tc := range cases {
		got := chain.Trim(tc.chain, tc.until)
		if len(got) != tc.want || !reflect.DeepEqual(got, tc.chain[:tc.want]) {
			t.Errorf("%s: Trim kept %d entries (%v), want the first %d", tc.name, len(got), hashes(got), tc.want)
		}
	}
}

// TestCharRehydrateAndReplayStates pins the State both replays return for
// fixed chains: the document bytes, the tombstone flag and the head entry.
// Rehydrate starts at the newest self-contained tx, Replay at the root; a
// MERGE that carries a snapshot replaces the document and one that carries a
// patch is applied like a patch. Every read, snapshot and deep verify returns
// what is pinned here.
func TestCharRehydrateAndReplayStates(t *testing.T) {
	ctx := context.Background()
	entry := func(hash string, tx domain.Transaction) chain.Entry {
		return chain.Entry{Hash: hash, Path: "tx/" + hash, Tx: tx}
	}
	put := func(doc string) domain.Transaction {
		return domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte(doc)}
	}
	patch := func(ops string) domain.Transaction {
		return domain.Transaction{Op: domain.TxOpPatch, Patch: []byte(ops)}
	}
	del := domain.Transaction{Op: domain.TxOpDelete}

	cases := []struct {
		name          string
		chain         []chain.Entry // newest first
		rehydrate     chain.State
		rehydrateCall int
		replayCall    int
	}{
		{
			name:      "put",
			chain:     []chain.Entry{entry("h1", put("A"))},
			rehydrate: chain.State{Doc: []byte("A")},
		},
		{
			name:          "patches apply oldest first",
			chain:         []chain.Entry{entry("h3", patch("c")), entry("h2", patch("b")), entry("h1", put("A"))},
			rehydrate:     chain.State{Doc: []byte("Abc")},
			rehydrateCall: 2,
			replayCall:    2,
		},
		{
			name:          "history older than the newest put is not replayed by Rehydrate",
			chain:         []chain.Entry{entry("h4", patch("d")), entry("h3", put("C")), entry("h2", patch("b")), entry("h1", put("A"))},
			rehydrate:     chain.State{Doc: []byte("Cd")},
			rehydrateCall: 1,
			replayCall:    2,
		},
		{
			name:      "delete at the head",
			chain:     []chain.Entry{entry("h2", del), entry("h1", put("A"))},
			rehydrate: chain.State{Deleted: true},
		},
		{
			name:      "put after a delete",
			chain:     []chain.Entry{entry("h3", put("B")), entry("h2", del), entry("h1", put("A"))},
			rehydrate: chain.State{Doc: []byte("B")},
		},
		{
			name:      "merge with a snapshot replaces the document",
			chain:     []chain.Entry{entry("h2", domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte("S")}), entry("h1", put("A"))},
			rehydrate: chain.State{Doc: []byte("S")},
		},
		{
			name:          "merge with a patch is applied to the base",
			chain:         []chain.Entry{entry("h2", domain.Transaction{Op: domain.TxOpMerge, Patch: []byte("m")}), entry("h1", put("A"))},
			rehydrate:     chain.State{Doc: []byte("Am")},
			rehydrateCall: 1,
			replayCall:    1,
		},
		{
			name:      "merge with both payloads uses the snapshot",
			chain:     []chain.Entry{entry("h2", domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte("S"), Patch: []byte("m")}), entry("h1", put("A"))},
			rehydrate: chain.State{Doc: []byte("S")},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.rehydrate
			want.Head = tc.chain[0]

			patcher := &countingPatcher{inner: appendPatcher{}}
			got, err := chain.Rehydrate(ctx, tc.chain, patcher)
			if err != nil || !reflect.DeepEqual(got, want) || patcher.calls != tc.rehydrateCall {
				t.Fatalf("Rehydrate = %+v, %v after %d patch call(s); want %+v after %d", got, err, patcher.calls, want, tc.rehydrateCall)
			}

			patcher = &countingPatcher{inner: appendPatcher{}}
			got, err = chain.Replay(ctx, tc.chain, patcher)
			if err != nil || !reflect.DeepEqual(got, want) || patcher.calls != tc.replayCall {
				t.Fatalf("Replay = %+v, %v after %d patch call(s); want %+v after %d", got, err, patcher.calls, want, tc.replayCall)
			}
		})
	}
}

// TestCharReplayErrors pins the error of every chain that cannot be turned
// into a document: its exact text (the offending tx hash in parentheses when
// the entry has one, the bare sentinel when it has none), what errors.Is
// matches, and the zero State returned. "patcher not configured" and a
// patcher's own error come back unwrapped. The doc services translate these
// by identity into the errors the CLI maps to exit codes.
func TestCharReplayErrors(t *testing.T) {
	ctx := context.Background()
	entry := func(hash string, tx domain.Transaction) chain.Entry { return chain.Entry{Hash: hash, Tx: tx} }
	put := domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte("A")}
	emptyPut := domain.Transaction{Op: domain.TxOpPut}
	patch := domain.Transaction{Op: domain.TxOpPatch, Patch: []byte("p")}
	mergePatch := domain.Transaction{Op: domain.TxOpMerge, Patch: []byte("p")}
	emptyMerge := domain.Transaction{Op: domain.TxOpMerge}
	del := domain.Transaction{Op: domain.TxOpDelete}
	unknown := domain.Transaction{Op: domain.TxOpUnknown}

	cases := []struct {
		name    string
		chain   []chain.Entry
		patcher chain.Patcher
		text    string
		is      error
		same    bool // the sentinel itself is returned, not a wrapper
	}{
		{"patch at the root", []chain.Entry{entry("h1", patch)}, appendPatcher{}, "patch without base document (tx h1)", chain.ErrPatchWithoutBase, false},
		{"patch at the root, hash unknown", []chain.Entry{entry("", patch)}, appendPatcher{}, "patch without base document", chain.ErrPatchWithoutBase, true},
		{"patch on a put without payload", []chain.Entry{entry("h2", patch), entry("h1", emptyPut)}, appendPatcher{}, "patch without base document (tx h2)", chain.ErrPatchWithoutBase, false},
		{"merge patch at the root", []chain.Entry{entry("h1", mergePatch)}, appendPatcher{}, "merge patch without base document (tx h1)", chain.ErrMergeWithoutBase, false},
		{"merge patch at the root, hash unknown", []chain.Entry{entry("", mergePatch)}, appendPatcher{}, "merge patch without base document", chain.ErrMergeWithoutBase, true},
		{"patch after a delete", []chain.Entry{entry("h3", patch), entry("h2", del), entry("h1", put)}, appendPatcher{}, "patch applied to a deleted document (tx h3)", chain.ErrPatchAfterDelete, false},
		{"merge patch after a delete", []chain.Entry{entry("h3", mergePatch), entry("h2", del), entry("h1", put)}, appendPatcher{}, "patch applied to a deleted document (tx h3)", chain.ErrPatchAfterDelete, false},
		{"merge without payload", []chain.Entry{entry("h2", emptyMerge), entry("h1", put)}, appendPatcher{}, "payload is required (tx h2)", domain.ErrMissingPayload, false},
		{"merge without payload, hash unknown", []chain.Entry{entry("", emptyMerge), entry("h1", put)}, appendPatcher{}, "payload is required", domain.ErrMissingPayload, true},
		{"unknown op", []chain.Entry{entry("h2", unknown), entry("h1", put)}, appendPatcher{}, "invalid tx op (tx h2)", domain.ErrInvalidOp, false},
		{"unknown op, hash unknown", []chain.Entry{entry("", unknown), entry("h1", put)}, appendPatcher{}, "invalid tx op", domain.ErrInvalidOp, true},
		{"no patcher", []chain.Entry{entry("h2", patch), entry("h1", put)}, nil, "patcher not configured", chain.ErrPatcherRequired, true},
		{"no patcher is reported before a missing base", []chain.Entry{entry("h1", patch)}, nil, "patcher not configured", chain.ErrPatcherRequired, true},
		{"patcher fails", []chain.Entry{entry("h2", patch), entry("h1", put)}, fakes.Patcher{Err: errBoom}, "boom", errBoom, true},
		{"empty chain", nil, appendPatcher{}, "no tx blobs found", chain.ErrNoTxs, true},
	}
	replays := []struct {
		name string
		run  func(context.Context, []chain.Entry, chain.Patcher) (chain.State, error)
	}{{"Rehydrate", chain.Rehydrate}, {"Replay", chain.Replay}}
	for _, tc := range cases {
		for _, replay := range replays {
			t.Run(tc.name+"/"+replay.name, func(t *testing.T) {
				state, err := replay.run(ctx, tc.chain, tc.patcher)
				if err == nil || err.Error() != tc.text {
					t.Fatalf("error %q, want %q", err, tc.text)
				}
				if !errors.Is(err, tc.is) {
					t.Fatalf("%v must match %v", err, tc.is)
				}
				if tc.same != (err == tc.is) {
					t.Fatalf("error %#v: returned as the sentinel itself = %v, want %v", err, err == tc.is, tc.same)
				}
				if !reflect.DeepEqual(state, chain.State{}) {
					t.Fatalf("a failed replay returned state %+v", state)
				}
			})
		}
	}

	// A patch that only fails in history hidden by a later put is an error
	// for Replay alone.
	hidden := []chain.Entry{entry("h3", put), entry("h2", patch), entry("h1", del)}
	if state, err := chain.Rehydrate(ctx, hidden, appendPatcher{}); err != nil || string(state.Doc) != "A" {
		t.Fatalf("Rehydrate over hidden history: %+v, %v", state, err)
	}
	if _, err := chain.Replay(ctx, hidden, appendPatcher{}); err == nil || err.Error() != "patch applied to a deleted document (tx h2)" {
		t.Fatalf("Replay over hidden history: %v", err)
	}
}

// TestCharReplayHonoursCancellation pins that both replays return the
// context's own error and a zero State when the context is already done.
// Verify and snapshot rely on it to stop between streams; a refactor that
// dropped the check would keep replaying long chains after a cancel.
func TestCharReplayHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	entries := []chain.Entry{{Hash: "h1", Tx: domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte("A")}}}
	for name, run := range map[string]func(context.Context, []chain.Entry, chain.Patcher) (chain.State, error){
		"Rehydrate": chain.Rehydrate, "Replay": chain.Replay,
	} {
		state, err := run(ctx, entries, appendPatcher{})
		if err != context.Canceled || !reflect.DeepEqual(state, chain.State{}) {
			t.Fatalf("%s: state=%+v err=%v, want context.Canceled", name, state, err)
		}
	}
}

// TestCharSelfContainedRules pins the predicates that decide where a replay
// starts: a PUT counts as a snapshot even without payload, a MERGE only with
// a snapshot, a DELETE is self-contained without being a snapshot, an unknown
// op is neither; StopAtSelfContained looks at the last (oldest) entry only;
// BaseIndex is the newest self-contained position, the root when there is
// none and -1 for an empty chain. They bound the cost of every read.
func TestCharSelfContainedRules(t *testing.T) {
	put := domain.Transaction{Op: domain.TxOpPut, Snapshot: []byte("{}")}
	emptyPut := domain.Transaction{Op: domain.TxOpPut}
	patch := domain.Transaction{Op: domain.TxOpPatch, Patch: []byte("[]")}
	mergeSnap := domain.Transaction{Op: domain.TxOpMerge, Snapshot: []byte("{}")}
	mergePatch := domain.Transaction{Op: domain.TxOpMerge, Patch: []byte("[]")}
	del := domain.Transaction{Op: domain.TxOpDelete}
	unknown := domain.Transaction{Op: domain.TxOpUnknown}

	for _, tc := range []struct {
		name          string
		tx            domain.Transaction
		snapshot      bool
		selfContained bool
	}{
		{"put", put, true, true},
		{"put without payload", emptyPut, true, true},
		{"patch", patch, false, false},
		{"merge snapshot", mergeSnap, true, true},
		{"merge patch", mergePatch, false, false},
		{"delete", del, false, true},
		{"unknown", unknown, false, false},
	} {
		if got := chain.IsSnapshot(tc.tx); got != tc.snapshot {
			t.Errorf("IsSnapshot(%s) = %v, want %v", tc.name, got, tc.snapshot)
		}
		if got := chain.IsSelfContained(tc.tx); got != tc.selfContained {
			t.Errorf("IsSelfContained(%s) = %v, want %v", tc.name, got, tc.selfContained)
		}
	}

	entries := func(txs ...domain.Transaction) []chain.Entry {
		out := make([]chain.Entry, 0, len(txs))
		for _, tx := range txs {
			out = append(out, chain.Entry{Tx: tx})
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		chain []chain.Entry
		stop  bool
		base  int
	}{
		{"empty", nil, false, -1},
		{"put", entries(put), true, 0},
		{"patch over put", entries(patch, put), true, 1},
		{"put over patch: only the last entry is tested", entries(put, patch), false, 0},
		{"patches only", entries(patch, patch, patch), false, 2},
		{"delete in the middle", entries(patch, del, put), true, 1},
		{"merge patch over merge snapshot over put", entries(mergePatch, mergeSnap, put), true, 1},
	} {
		if got := chain.StopAtSelfContained(tc.chain); got != tc.stop {
			t.Errorf("StopAtSelfContained(%s) = %v, want %v", tc.name, got, tc.stop)
		}
		if got := chain.BaseIndex(tc.chain); got != tc.base {
			t.Errorf("BaseIndex(%s) = %d, want %d", tc.name, got, tc.base)
		}
	}
}
