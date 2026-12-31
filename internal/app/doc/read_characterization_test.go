package doc

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// Characterization tests of the read use cases (get, log) and of the chain
// helpers they share with the writers. They pin what a read returns for
// every shape of stored data, which parts of the store it touches, and the
// error of every failure.

// TestCharGetReadsTheStateEntryFirst pins where `doc get` takes the
// document from and what it reports about it. A state entry with a snapshot
// answers alone: payload, tx id and operation of the state tx, and the hash
// of the state tx bytes; the stream is not read. A state tombstone is
// ErrDocDeleted. A state entry that does not decode is an error (a patch
// would fall back to the stream here; get does not). Only a missing, empty
// or snapshot-less state entry falls back to replaying the stream, and then
// hash, id and operation are those of the stream head.
func TestCharGetReadsTheStateEntryFirst(t *testing.T) {
	seedBytes := charEncode(t, charSeedTx())
	second := domain.Transaction{TxID: "01HSECOND", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpPatch,
		Patch: []byte(`[{"op":"add","path":"/from","value":"stream"}]`), ParentHash: charSeedHash}
	secondBytes := charEncode(t, second)
	secondHash := domain.TxHash(secondBytes)
	stream := []chain.TxBlob{{Path: "tx/1_put.txpb", Bytes: seedBytes}, {Path: "tx/2_patch.txpb", Bytes: secondBytes}}
	stateWith := func(tx domain.Transaction) chain.TxBlob { return chain.TxBlob{Bytes: charEncode(t, tx)} }
	statePut := stateWith(domain.Transaction{TxID: "01HSTATE", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{"from":"state"}`)})
	stateMerge := stateWith(domain.Transaction{TxID: "01HSTATE", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Snapshot: []byte(`{"from":"merge"}`)})
	fromStream := GetResult{Payload: []byte(`{"a":1,"from":"stream"}`), TxHash: secondHash, TxID: "01HSECOND", Op: domain.TxOpPatch}
	boom := errors.New("boom")
	replay := []string{"LoadHeadTx " + charStateU1, "LoadStreamHead " + charStreamU1, "LoadStreamTxs " + charStreamU1}

	for _, tc := range []struct {
		name      string
		state     chain.TxBlob
		stateErr  error
		want      GetResult
		wantErr   error
		wantCalls []string
	}{
		{name: "state PUT", state: statePut,
			want:      GetResult{Payload: []byte(`{"from":"state"}`), TxHash: domain.TxHash(statePut.Bytes), TxID: "01HSTATE", Op: domain.TxOpPut},
			wantCalls: replay[:1]},
		{name: "state MERGE with a snapshot", state: stateMerge,
			want:      GetResult{Payload: []byte(`{"from":"merge"}`), TxHash: domain.TxHash(stateMerge.Bytes), TxID: "01HSTATE", Op: domain.TxOpMerge},
			wantCalls: replay[:1]},
		{name: "state DELETE", state: stateWith(domain.Transaction{TxID: "01HSTATE", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpDelete}),
			wantErr: ErrDocDeleted, wantCalls: replay[:1]},
		{name: "state read failure", stateErr: boom, wantErr: boom, wantCalls: replay[:1]},
		{name: "no state entry", stateErr: domain.ErrDocNotFound, want: fromStream, wantCalls: replay},
		{name: "wrapped not found", stateErr: fmt.Errorf("state: %w", domain.ErrDocNotFound), want: fromStream, wantCalls: replay},
		{name: "empty state entry", want: fromStream, wantCalls: replay},
		{name: "state MERGE without snapshot", state: stateWith(domain.Transaction{TxID: "01HSTATE", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Patch: []byte(`[]`)}),
			want: fromStream, wantCalls: replay},
		{name: "state PATCH", state: stateWith(domain.Transaction{TxID: "01HSTATE", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`)}),
			want: fromStream, wantCalls: replay},
	} {
		store := &charStore{head: secondHash, state: tc.state, stateErr: tc.stateErr, txs: stream}
		got, err := NewGetService("repo", GetPorts{Read: store, Decoder: realDecoder, Patcher: realPatcher}, "").Get(context.Background(), " users ", " u1 ")
		if err != tc.wantErr || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: Get = %+v (payload %s), %v; want %+v, %v", tc.name, got, got.Payload, err, tc.want, tc.wantErr)
		}
		if !reflect.DeepEqual(store.calls, tc.wantCalls) {
			t.Errorf("%s: store calls = %q, want %q", tc.name, store.calls, tc.wantCalls)
		}
	}

	// A state entry that is there but does not decode is the decoder's error.
	errDecode := errors.New("decode failed")
	store := &charStore{head: secondHash, state: statePut, txs: stream}
	got, err := NewGetService("repo", GetPorts{Read: store, Decoder: fakes.Decoder{Err: errDecode}, Patcher: realPatcher}, "").Get(context.Background(), "users", "u1")
	if err != errDecode || !reflect.DeepEqual(got, GetResult{}) || !reflect.DeepEqual(store.calls, replay[:1]) {
		t.Fatalf("Get with an undecodable state entry = %+v, %v (calls %q)", got, err, store.calls)
	}
}

// TestCharGetStreamFallbackErrors pins the error of a get that has to
// replay the stream and cannot: no stream at all, a head that is a
// tombstone, a chain without a base document, a head tx that is missing, a
// stream without tx files, and the store's own failures, which come back as
// they are. A chain that cannot be replayed is reported as
// ErrPatchUnsupported with the cause in the text only.
func TestCharGetStreamFallbackErrors(t *testing.T) {
	seedBytes := charEncode(t, charSeedTx())
	tombstone := charEncode(t, domain.Transaction{TxID: "01HDEL", Timestamp: 3, Collection: "users", DocID: "u1", Op: domain.TxOpDelete, ParentHash: charSeedHash})
	baseless := charEncode(t, domain.Transaction{TxID: "01HBASE", Timestamp: 1, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`)})
	emptyMerge := charEncode(t, domain.Transaction{TxID: "01HMERGE", Timestamp: 1, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Patch: []byte(`[]`)})
	errHead, errTxs := errors.New("head failed"), errors.New("txs failed")
	seed := chain.TxBlob{Path: "tx/1_put.txpb", Bytes: seedBytes}

	for _, tc := range []struct {
		name     string
		store    charStore
		want     error
		wantText string
	}{
		{"no stream", charStore{}, domain.ErrDocNotFound, "document not found"},
		{"head read fails", charStore{headErr: errHead}, errHead, "head failed"},
		{"stream read fails", charStore{head: charSeedHash, txsErr: errTxs}, errTxs, "txs failed"},
		{"deleted head", charStore{head: domain.TxHash(tombstone), txs: []chain.TxBlob{seed, {Path: "tx/3_delete.txpb", Bytes: tombstone}}}, ErrDocDeleted, "document deleted"},
		{"patch without a base", charStore{head: domain.TxHash(baseless), txs: []chain.TxBlob{{Path: "tx/1_patch.txpb", Bytes: baseless}}}, ErrPatchUnsupported,
			"patch operations not supported: patch without base document (tx " + domain.TxHash(baseless) + ")"},
		{"merge patch without a base", charStore{head: domain.TxHash(emptyMerge), txs: []chain.TxBlob{{Path: "tx/1_merge.txpb", Bytes: emptyMerge}}}, ErrPatchUnsupported,
			"patch operations not supported: merge patch without base document (tx " + domain.TxHash(emptyMerge) + ")"},
		{"head not in the stream", charStore{head: "0000", txs: []chain.TxBlob{seed}}, chain.ErrMissingTx, "missing tx 0000"},
		{"stream without txs", charStore{head: charSeedHash}, chain.ErrNoTxs, "no tx blobs found"},
		{"two files with the same tx", charStore{head: charSeedHash, txs: []chain.TxBlob{seed, {Path: "tx/copy.txpb", Bytes: seedBytes}}}, chain.ErrDuplicateHash, "duplicate tx hash " + charSeedHash},
	} {
		store := tc.store
		store.stateErr = domain.ErrDocNotFound
		got, err := NewGetService("repo", GetPorts{Read: &store, Decoder: realDecoder, Patcher: realPatcher}, "").Get(context.Background(), "users", "u1")
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText || !reflect.DeepEqual(got, GetResult{}) {
			t.Errorf("%s: Get = %+v, %v; want %q", tc.name, got, err, tc.wantText)
		}
	}

	// Without a patcher a snapshot still reads; a patch on top of it does not.
	second := charEncode(t, domain.Transaction{TxID: "01HSECOND", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: charSeedHash})
	plain := &charStore{stateErr: domain.ErrDocNotFound, head: charSeedHash, txs: []chain.TxBlob{seed}}
	if got, err := NewGetService("repo", GetPorts{Read: plain, Decoder: realDecoder}, "").Get(context.Background(), "users", "u1"); err != nil || string(got.Payload) != `{"a":1}` {
		t.Fatalf("Get of a snapshot without a patcher = %s, %v", got.Payload, err)
	}
	patched := &charStore{stateErr: domain.ErrDocNotFound, head: domain.TxHash(second), txs: []chain.TxBlob{seed, {Path: "tx/2_patch.txpb", Bytes: second}}}
	_, err := NewGetService("repo", GetPorts{Read: patched, Decoder: realDecoder}, "").Get(context.Background(), "users", "u1")
	if !errors.Is(err, ErrPatchUnsupported) || err.Error() != "patch operations not supported: patcher not configured" {
		t.Fatalf("Get of a patched document without a patcher = %v", err)
	}
}

// TestCharGetAfterEachWrite pins what a get reports after each kind of
// write, through the production codecs and a store that keeps stream and
// state like the git store does. After a put the hash is the one the put
// returned. After a patch the document is read from the state entry, so the
// operation is "merge" and the hash is that of the state tx, not the hash
// the patch returned; the tx id is the same. After a delete the document is
// ErrDocDeleted, and a new put brings it back. Clients compare these hashes
// with what their writes returned.
func TestCharGetAfterEachWrite(t *testing.T) {
	ctx := context.Background()
	store := memstore.New()
	clock, ids := newTickClock(), newSeqIDs()
	put := NewPutService("repo", PutPorts{Write: store, Canonicalizer: realCanon, Encoder: realEncoder, Clock: clock, IDs: ids}, domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
	patch := NewPatchService("repo", PatchPorts{Read: store, Write: store, Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Clock: clock, IDs: ids}, domain.StreamLayoutSharded, domain.HistoryModeAppend, Options{})
	del := NewDeleteService("repo", DeletePorts{Read: store, Write: store, Decoder: realDecoder, Encoder: realEncoder, Clock: clock, IDs: ids}, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	get := newGet(store)

	created, err := put.Put(ctx, "users", "u1", []byte(`{"b":2,"a":1}`))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := get.Get(ctx, "users", "u1")
	want := GetResult{Payload: []byte(`{"a":1,"b":2}`), TxHash: created.TxHash, TxID: "01NEW000000000000000000001", Op: domain.TxOpPut}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after put = %+v (payload %s), %v; want %+v", got, got.Payload, err, want)
	}

	patched, err := patch.Patch(ctx, "users", "u1", []byte(`[{"op":"replace","path":"/a","value":7}]`))
	if err != nil {
		t.Fatalf("Patch: %v", err)
	}
	got, err = get.Get(ctx, "users", "u1")
	stateTx := domain.Transaction{TxID: "01NEW000000000000000000002", Timestamp: 1_800_000_000_000_002_000, Collection: "users", DocID: "u1",
		Op: domain.TxOpMerge, Snapshot: []byte(`{"a":7,"b":2}`)}
	want = GetResult{Payload: []byte(`{"a":7,"b":2}`), TxHash: domain.TxHash(charEncode(t, stateTx)), TxID: patched.TxID, Op: domain.TxOpMerge}
	if err != nil || !reflect.DeepEqual(got, want) || got.TxHash == patched.TxHash || patched.TxID != "01NEW000000000000000000002" {
		t.Fatalf("Get after patch = %+v (payload %s), %v; want %+v (the patch returned %+v)", got, got.Payload, err, want, patched)
	}

	// The stream alone gives the patch tx: its hash is what the patch returned.
	fromStream, err := newGet(streamOnly{store}).Get(ctx, "users", "u1")
	want = GetResult{Payload: []byte(`{"a":7,"b":2}`), TxHash: patched.TxHash, TxID: patched.TxID, Op: domain.TxOpPatch}
	if err != nil || !reflect.DeepEqual(fromStream, want) {
		t.Fatalf("Get from the stream after patch = %+v (payload %s), %v; want %+v", fromStream, fromStream.Payload, err, want)
	}

	if _, err := del.Delete(ctx, "users", "u1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got, err := get.Get(ctx, "users", "u1"); err != ErrDocDeleted || !reflect.DeepEqual(got, GetResult{}) {
		t.Fatalf("Get after delete = %+v, %v", got, err)
	}
	if _, err := patch.Patch(ctx, "users", "u1", []byte(`[]`)); err != ErrDocDeleted {
		t.Fatalf("Patch after delete = %v", err)
	}
	if _, err := del.Delete(ctx, "users", "u1"); err != ErrDocDeleted {
		t.Fatalf("Delete after delete = %v", err)
	}

	recreated, err := put.Put(ctx, "users", "u1", []byte(`{"again":true}`))
	if err != nil {
		t.Fatalf("Put after delete: %v", err)
	}
	got, err = get.Get(ctx, "users", "u1")
	want = GetResult{Payload: []byte(`{"again":true}`), TxHash: recreated.TxHash, TxID: "01NEW000000000000000000004", Op: domain.TxOpPut}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after the second put = %+v (payload %s), %v; want %+v", got, got.Payload, err, want)
	}
}

// streamOnly hides the state entries of a memstore.Store, like a repository
// written before state trees existed.
type streamOnly struct{ *memstore.Store }

// LoadHeadTx answers domain.ErrDocNotFound for every path under state/ and
// reads any other from the memstore.Store.
func (s streamOnly) LoadHeadTx(ctx context.Context, streamPath string) (chain.TxBlob, error) {
	if strings.HasPrefix(streamPath, domain.StateRoot+"/") {
		return chain.TxBlob{}, domain.ErrDocNotFound
	}
	return s.Store.LoadHeadTx(ctx, streamPath)
}

// charLogStream writes PUT, PATCH, MERGE snapshot, DELETE and PUT again,
// and returns the store and the entries a log must list, newest first. It
// fails the test t when a transaction does not encode.
func charLogStream(t *testing.T) (*memstore.Store, []LogEntry) {
	t.Helper()
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	_, h1 := w.Put(`{"n":0}`)
	_, h2 := w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	_, h3 := w.Snapshot(`{"n":1}`)
	_, h4 := w.Del()
	_, h5 := w.Put(`{"n":2}`)
	const base = 1_700_000_000_000_000_000
	return store, []LogEntry{
		{TxID: "01TX0000000000000000000005", TxHash: h5, ParentHash: h4, Timestamp: base + 5000, Op: domain.TxOpPut},
		{TxID: "01TX0000000000000000000004", TxHash: h4, ParentHash: h3, Timestamp: base + 4000, Op: domain.TxOpDelete},
		{TxID: "01TX0000000000000000000003", TxHash: h3, ParentHash: h2, Timestamp: base + 3000, Op: domain.TxOpMerge},
		{TxID: "01TX0000000000000000000002", TxHash: h2, ParentHash: h1, Timestamp: base + 2000, Op: domain.TxOpPatch},
		{TxID: "01TX0000000000000000000001", TxHash: h1, ParentHash: "", Timestamp: base + 1000, Op: domain.TxOpPut},
	}
}

// TestCharLogListsTheWholeChain pins what `doc log` returns: one entry per
// tx on the head chain, newest first, down to the root, with tx id, content
// hash, parent hash, timestamp and operation. Snapshots and tombstones do
// not cut the log the way they cut a read. A store that walks and one whose
// walk visits nothing (plainStore) give the same entries, and a missing
// document is domain.ErrDocNotFound.
func TestCharLogListsTheWholeChain(t *testing.T) {
	store, want := charLogStream(t)
	for name, reader := range map[string]ReadStore{"lazy": store, "full": plainStore{store}} {
		got, err := newLog(reader).Log(context.Background(), " users ", " doc ")
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Log = %+v, %v; want %+v", name, got, err, want)
		}
	}
	empty := memstore.New()
	for name, reader := range map[string]ReadStore{"lazy": empty, "full": plainStore{empty}} {
		if got, err := newLog(reader).Log(context.Background(), "users", "doc"); err != domain.ErrDocNotFound || got != nil {
			t.Errorf("%s: Log of a missing document = %+v, %v", name, got, err)
		}
		if got, err := newLog(reader).LogPaginated(context.Background(), "users", "doc", LogOptions{}); err != domain.ErrDocNotFound || !reflect.DeepEqual(got, LogPage{}) {
			t.Errorf("%s: LogPaginated of a missing document = %+v, %v", name, got, err)
		}
	}
}

// TestCharLogPages pins how a log is cut into pages: at most Limit entries,
// newest first, and a next cursor only when the page is full and its last
// entry has a parent. The cursor names that last entry: version 2, its
// timestamp, its hash and its tx file name. A page asked with the cursor of
// the root is empty, without error. A store that walks and one whose walk
// visits nothing (plainStore) return the same pages and the same cursors.
func TestCharLogPages(t *testing.T) {
	store, all := charLogStream(t)
	const base = 1_700_000_000_000_000_000
	cursorOf := func(entry LogEntry) string {
		raw := fmt.Sprintf(`{"v":2,"ts":%d,"h":%q,"n":"%d_%s.txpb"}`, entry.Timestamp, entry.TxHash, entry.Timestamp, entry.Op)
		return base64.RawURLEncoding.EncodeToString([]byte(raw))
	}
	if cursorOf(all[1]) == "" || all[1].Timestamp != base+4000 {
		t.Fatal("unexpected fixture")
	}

	for name, reader := range map[string]ReadStore{"lazy": store, "full": plainStore{store}} {
		service := newLog(reader)
		page := func(limit int, cursor string) LogPage {
			t.Helper()
			got, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: limit, Cursor: cursor})
			if err != nil {
				t.Fatalf("%s: page (limit %d, cursor %q): %v", name, limit, cursor, err)
			}
			return got
		}
		for _, tc := range []struct {
			what   string
			limit  int
			cursor string
			want   LogPage
		}{
			{"first two", 2, "", LogPage{Entries: all[:2], NextCursor: cursorOf(all[1])}},
			{"next two", 2, cursorOf(all[1]), LogPage{Entries: all[2:4], NextCursor: cursorOf(all[3])}},
			{"the last one", 2, cursorOf(all[3]), LogPage{Entries: all[4:]}},
			{"a page that ends at the root has no cursor", 5, "", LogPage{Entries: all}},
			{"a limit beyond the log", 50, "", LogPage{Entries: all}},
			{"four of five", 4, "", LogPage{Entries: all[:4], NextCursor: cursorOf(all[3])}},
			{"after the root", 2, cursorOf(all[4]), LogPage{Entries: []LogEntry{}}},
		} {
			if got := page(tc.limit, tc.cursor); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("%s: %s = %+v, want %+v", name, tc.what, got, tc.want)
			}
		}
	}
}

// TestCharLogPageDefaultLimit pins the page size when the caller gives
// none: 100 entries, for zero and for negative limits alike.
func TestCharLogPageDefaultLimit(t *testing.T) {
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	w.Put(`{"n":0}`)
	for i := 1; i <= 100; i++ {
		w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}
	for name, reader := range map[string]ReadStore{"lazy": store, "full": plainStore{store}} {
		for _, limit := range []int{0, -1, -100} {
			first, err := newLog(reader).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: limit})
			if err != nil || len(first.Entries) != 100 || first.NextCursor == "" {
				t.Fatalf("%s, limit %d: %d entries, cursor %q, %v", name, limit, len(first.Entries), first.NextCursor, err)
			}
			rest, err := newLog(reader).LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: limit, Cursor: first.NextCursor})
			if err != nil || len(rest.Entries) != 1 || rest.NextCursor != "" || rest.Entries[0].TxID != "01TX0000000000000000000001" {
				t.Fatalf("%s, limit %d: second page = %+v, %v", name, limit, rest, err)
			}
		}
	}
}

// TestCharLogCursorResolution pins how a page finds the entry its cursor
// names. The hash decides: a version 1 cursor, a version 2 cursor without
// file name and one whose file name no longer exists all resume by hash
// through the full chain, and return the same page as the cursor the service
// emitted. A hash that is not on the head chain is ErrInvalidCursor, bare,
// whatever the file name says. A malformed cursor is reported after the
// store's own failure and after a missing document.
func TestCharLogCursorResolution(t *testing.T) {
	store, all := charLogStream(t)
	encode := func(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }
	anchor := all[1]
	name := fmt.Sprintf("%d_%s.txpb", anchor.Timestamp, anchor.Op)
	want := LogPage{Entries: all[2:4], NextCursor: encode(fmt.Sprintf(`{"v":2,"ts":%d,"h":%q,"n":"%d_%s.txpb"}`, all[3].Timestamp, all[3].TxHash, all[3].Timestamp, all[3].Op))}

	for readerName, reader := range map[string]ReadStore{"lazy": store, "full": plainStore{store}} {
		service := newLog(reader)
		for what, cursor := range map[string]string{
			"emitted v2":                  encode(fmt.Sprintf(`{"v":2,"ts":%d,"h":%q,"n":%q}`, anchor.Timestamp, anchor.TxHash, name)),
			"v1":                          encode(fmt.Sprintf(`{"v":1,"ts":%d,"h":%q}`, anchor.Timestamp, anchor.TxHash)),
			"v2 without a file name":      encode(fmt.Sprintf(`{"v":2,"ts":%d,"h":%q}`, anchor.Timestamp, anchor.TxHash)),
			"v2 with a file that is gone": encode(fmt.Sprintf(`{"v":2,"ts":%d,"h":%q,"n":"1_put.txpb"}`, anchor.Timestamp, anchor.TxHash)),
			"wrong timestamp":             encode(fmt.Sprintf(`{"v":2,"ts":1,"h":%q,"n":%q}`, anchor.TxHash, name)),
		} {
			got, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 2, Cursor: cursor})
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s, %s cursor: page = %+v, %v; want %+v", readerName, what, got, err, want)
			}
		}
		for what, cursor := range map[string]string{
			"v1 with an unknown hash":          encode(`{"v":1,"ts":1,"h":"0000"}`),
			"v2 with an unknown hash":          encode(`{"v":2,"ts":1,"h":"0000"}`),
			"v2 naming a file of another hash": encode(fmt.Sprintf(`{"v":2,"ts":1,"h":"0000","n":%q}`, name)),
		} {
			got, err := service.LogPaginated(context.Background(), "users", "doc", LogOptions{Limit: 2, Cursor: cursor})
			if err != ErrInvalidCursor || !reflect.DeepEqual(got, LogPage{}) {
				t.Errorf("%s, %s: page = %+v, %v; want the bare ErrInvalidCursor", readerName, what, got, err)
			}
		}
	}

	errHead := errors.New("head failed")
	for _, tc := range []struct {
		store    charStore
		want     error
		wantText string
	}{
		{charStore{headErr: errHead}, errHead, "head failed"},
		{charStore{}, domain.ErrDocNotFound, "document not found"},
		{charStore{head: "abc"}, ErrInvalidCursor, "invalid cursor: illegal base64 data at input byte 0"},
	} {
		store := tc.store
		_, err := NewLogService("repo", LogPorts{Read: &store, Decoder: realDecoder}, "").LogPaginated(context.Background(), "users", "u1", LogOptions{Cursor: "!!!"})
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText {
			t.Errorf("malformed cursor on %+v = %v, want %q", tc.store, err, tc.wantText)
		}
		if want := []string{"LoadStreamHead " + charStreamU1}; !reflect.DeepEqual(store.calls, want) {
			t.Errorf("malformed cursor: store calls = %q, want %q", store.calls, want)
		}
	}
}

// TestCharLogFullChainErrors pins what a log returns when the store's walk
// visits nothing and the stream cannot be linked: the store's own failures
// and the structural errors of the chain come back as they are, for the
// whole log and for a page alike. `doc log` on a damaged stream reports
// these, and verify and snapshot sort the same sentinels into their issue
// codes.
func TestCharLogFullChainErrors(t *testing.T) {
	seedBytes := charEncode(t, charSeedTx())
	seed := chain.TxBlob{Path: "tx/1_put.txpb", Bytes: seedBytes}
	child := charEncode(t, domain.Transaction{TxID: "01HCHILD", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: charSeedHash})
	errHead, errTxs := errors.New("head failed"), errors.New("txs failed")
	for _, tc := range []struct {
		name     string
		store    charStore
		want     error
		wantText string
	}{
		{"head read fails", charStore{headErr: errHead}, errHead, "head failed"},
		{"no stream", charStore{}, domain.ErrDocNotFound, "document not found"},
		{"stream read fails", charStore{head: charSeedHash, txsErr: errTxs}, errTxs, "txs failed"},
		{"two files with the same tx", charStore{head: charSeedHash, txs: []chain.TxBlob{seed, {Path: "tx/copy.txpb", Bytes: seedBytes}}}, chain.ErrDuplicateHash, "duplicate tx hash " + charSeedHash},
		{"parent missing", charStore{head: domain.TxHash(child), txs: []chain.TxBlob{{Path: "tx/2_patch.txpb", Bytes: child}}}, chain.ErrMissingTx, "missing tx " + charSeedHash},
		{"head not in the stream", charStore{head: "0000", txs: []chain.TxBlob{seed}}, chain.ErrMissingTx, "missing tx 0000"},
	} {
		whole := tc.store
		entries, err := NewLogService("repo", LogPorts{Read: &whole, Decoder: realDecoder}, "").Log(context.Background(), "users", "u1")
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText || entries != nil {
			t.Errorf("%s: Log = %+v, %v; want %q", tc.name, entries, err, tc.wantText)
		}
		paged := tc.store
		page, err := NewLogService("repo", LogPorts{Read: &paged, Decoder: realDecoder}, "").LogPaginated(context.Background(), "users", "u1", LogOptions{Limit: 10})
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText || !reflect.DeepEqual(page, LogPage{}) {
			t.Errorf("%s: LogPaginated = %+v, %v; want %q", tc.name, page, err, tc.wantText)
		}
	}

	// A tx file that does not decode names the file and keeps the decoder's
	// error in the chain.
	errDecode := errors.New("not a tx")
	broken := &charStore{head: charSeedHash, txs: []chain.TxBlob{seed}}
	_, err := NewLogService("repo", LogPorts{Read: broken, Decoder: fakes.Decoder{Err: errDecode}}, "").LogPaginated(context.Background(), "users", "u1", LogOptions{})
	if !errors.Is(err, chain.ErrDecode) || !errors.Is(err, errDecode) || err.Error() != "decode tx tx/1_put.txpb: not a tx" {
		t.Fatalf("LogPaginated over an undecodable tx = %v", err)
	}
}

// TestCharGetOfAPutWithoutSnapshot pins an edge of the replay: a head PUT
// that carries no document (which only a damaged or hand-made tx can be)
// reads as domain.ErrDocNotFound, not as an empty document and not as an
// error of its own. The state entry of such a tx is skipped the same way.
func TestCharGetOfAPutWithoutSnapshot(t *testing.T) {
	hollow := fakes.Decoder{Tx: domain.Transaction{TxID: "01HHOLLOW", Timestamp: 1, Collection: "users", DocID: "u1", Op: domain.TxOpPut}}
	blob := chain.TxBlob{Path: "tx/1_put.txpb", Bytes: []byte("hollow")}
	store := &charStore{head: domain.TxHash(blob.Bytes), state: blob, txs: []chain.TxBlob{blob}}
	got, err := NewGetService("repo", GetPorts{Read: store, Decoder: hollow, Patcher: realPatcher}, "").Get(context.Background(), "users", "u1")
	if err != domain.ErrDocNotFound || !reflect.DeepEqual(got, GetResult{}) {
		t.Fatalf("Get = %+v, %v; want ErrDocNotFound", got, err)
	}
	if want := []string{"LoadHeadTx " + charStateU1, "LoadStreamHead " + charStreamU1, "LoadStreamTxs " + charStreamU1}; !reflect.DeepEqual(store.calls, want) {
		t.Fatalf("store calls = %q, want %q", store.calls, want)
	}
}

// charBrokenWalker is a memstore.Store whose walk fails.
type charBrokenWalker struct {
	*memstore.Store
	err error
}

// WalkStreamTxs fails with err before visiting anything.
func (w charBrokenWalker) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return w.err
}

// TestCharWalkFailuresAreNotRetriedThroughTheFullStream pins the difference
// between a walk that cannot prove the chain, which falls back to reading
// the whole stream, and a walk that fails, which does not: the walker's
// error ends the use case as it is and the stream is not read a second
// time. It holds for every use case that walks. A refactor that treats any
// walk error as "fall back" would hide I/O errors behind a slower read.
func TestCharWalkFailuresAreNotRetriedThroughTheFullStream(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("pack file unreadable")
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	_, root := w.Put(`{"n":0}`)
	w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	broken := charBrokenWalker{Store: store, err: boom}
	cursor := base64.RawURLEncoding.EncodeToString([]byte(`{"v":2,"ts":1,"h":"abc","n":"1_put.txpb"}`))

	for name, call := range map[string]func() error{
		"get": func() error {
			_, err := newGet(broken).Get(ctx, "users", "doc")
			return err
		},
		"log": func() error {
			_, err := newLog(broken).Log(ctx, "users", "doc")
			return err
		},
		"log page": func() error {
			_, err := newLog(broken).LogPaginated(ctx, "users", "doc", LogOptions{})
			return err
		},
		"log page with a cursor": func() error {
			_, err := newLog(broken).LogPaginated(ctx, "users", "doc", LogOptions{Cursor: cursor})
			return err
		},
		"patch": func() error {
			_, err := NewPatchService("repo", PatchPorts{Read: broken, Write: broken, Canonicalizer: realCanon, Encoder: realEncoder, Decoder: realDecoder, Patcher: realPatcher, Clock: newTickClock(), IDs: newSeqIDs()}, "", "", Options{}).
				Patch(ctx, "users", "doc", []byte(`[]`))
			return err
		},
		"revert": func() error {
			_, err := newRevert(broken, broken).Revert(ctx, "users", "doc", RevertOptions{TxHash: root})
			return err
		},
	} {
		if err := call(); err != boom {
			t.Errorf("%s over a failing walk = %v, want the walker's error", name, err)
		}
	}
	if store.FullLoads != 0 || len(store.Streams[w.Stream].Files) != 2 {
		t.Fatalf("a failing walk was followed by %d full load(s); the stream holds %d txs", store.FullLoads, len(store.Streams[w.Stream].Files))
	}
}

// charWalkless is a charStore that cannot walk: its walk answers
// chain.ErrWalkUnsupported before it visits anything, the answer by which a
// store says that it cannot walk lazily, and on which chain.Load reads the
// whole stream instead. ReadStore and chain.StreamStore require a walk, so a
// store that cannot walk can only say so through it. The walk is not
// logged.
type charWalkless struct{ *charStore }

// WalkStreamTxs answers chain.ErrWalkUnsupported and visits nothing.
func (charWalkless) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return chain.ErrWalkUnsupported
}

// charSeenDecoder decodes by name (fakes.MapDecoder), records the bytes it
// is handed, and fails with err from its failAt-th call on (0: never).
//
// Concurrency: no lock; one test, one goroutine.
type charSeenDecoder struct {
	txs    map[string]domain.Transaction
	seen   []string
	failAt int
	err    error
}

// Decode records data and answers as the type comment says.
func (d *charSeenDecoder) Decode(data []byte) (domain.Transaction, error) {
	d.seen = append(d.seen, string(data))
	if d.failAt > 0 && len(d.seen) >= d.failAt {
		return domain.Transaction{}, d.err
	}
	return fakes.MapDecoder{Txs: d.txs}.Decode(data)
}

// TestCharChainSource pins how chain.Load reads the store the doc reads and
// the snapshot service of maintenance hand it (it was the test of the
// adapter that stood between them): the walk is the store's walk, which
// starts at the head with no options, and what it returns comes back as it
// is, so a store that cannot walk (charWalkless) is read in full without a
// visit; the head of the full read is the store's stream head; the full
// read takes every tx in the store's order and stops at the first error,
// the decoder's or the store's, returning the store's as it is.
func TestCharChainSource(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	blobs := []chain.TxBlob{{Path: "tx/1.txpb", Bytes: []byte("one")}, {Path: "tx/2.txpb", Bytes: []byte("two")}, {Path: "tx/3.txpb", Bytes: []byte("three")}}
	txs := map[string]domain.Transaction{
		"one":   {TxID: "1", Timestamp: 1, Op: domain.TxOpPut, Snapshot: []byte(`{}`)},
		"two":   {TxID: "2", Timestamp: 2, Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: hashOf("one")},
		"three": {TxID: "3", Timestamp: 3, Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: hashOf("two")},
	}
	never := func([]chain.Entry) bool { return false }

	plain := &charStore{head: hashOf("three"), txs: blobs}
	decoder := &charSeenDecoder{txs: txs}
	entries, err := chain.Load(ctx, charWalkless{plain}, "the/stream", decoder, chain.LoadOptions{Until: never})
	if err != nil || len(entries) != 3 || entries[0].Hash != hashOf("three") {
		t.Fatalf("Load on a plain store = %+v, %v; want the chain from the store's head", entries, err)
	}
	if !reflect.DeepEqual(decoder.seen, []string{"one", "two", "three"}) {
		t.Fatalf("the full read took %q, want every tx in the store's order", decoder.seen)
	}
	failing := &charSeenDecoder{txs: txs, failAt: 2, err: boom}
	if _, err := chain.Load(ctx, charWalkless{plain}, "the/stream", failing, chain.LoadOptions{Until: never}); !errors.Is(err, boom) || len(failing.seen) != 2 {
		t.Fatalf("Load with a failing decoder = %v after %d visits", err, len(failing.seen))
	}
	if want := []string{"LoadStreamHead the/stream", "LoadStreamTxs the/stream", "LoadStreamHead the/stream", "LoadStreamTxs the/stream"}; !reflect.DeepEqual(plain.calls, want) {
		t.Fatalf("store calls = %q, want %q", plain.calls, want)
	}
	broken := charWalkless{&charStore{headErr: boom, txsErr: boom}}
	if _, err := chain.Load(ctx, broken, "the/stream", decoder, chain.LoadOptions{}); err != boom {
		t.Fatalf("Load on a store whose head fails = %v", err)
	}
	if _, err := chain.Load(ctx, broken, "the/stream", decoder, chain.LoadOptions{Head: hashOf("three")}); err != boom {
		t.Fatalf("Load on a store whose full read fails = %v", err)
	}

	walkable := memstore.New()
	w := memstore.NewWriter(t, walkable, "doc")
	first, _ := w.Put(`{"n":0}`)
	second, _ := w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	third, _ := w.Patch(`[{"op":"replace","path":"/n","value":2}]`)
	two := func(entries []chain.Entry) bool { return len(entries) == 2 }
	entries, err = chain.Load(ctx, walkable, w.Stream, realDecoder, chain.LoadOptions{Until: two})
	var visited []string
	for _, e := range entries {
		visited = append(visited, e.Path)
	}
	if err != nil || !reflect.DeepEqual(visited, []string{w.Stream + "/tx/" + third, w.Stream + "/tx/" + second}) {
		t.Fatalf("Load walked %q, %v; the first file is %s", visited, err, first)
	}
	if _, err := chain.Load(ctx, walkable, w.Stream, fakes.Decoder{Err: boom}, chain.LoadOptions{}); !errors.Is(err, boom) {
		t.Fatalf("Load with a failing decoder on the walk = %v", err)
	}
	if _, err := chain.Load(ctx, walkable, "no/such/stream", realDecoder, chain.LoadOptions{}); err != domain.ErrDocNotFound {
		t.Fatalf("Load of a missing stream = %v", err)
	}
}

// TestCharChainErrorMapping pins how the errors of package chain become the
// errors of the doc use cases, which the CLI turns into exit codes: a
// stream without HEAD is domain.ErrDocNotFound, a patch on a tombstone is
// ErrDocDeleted, and a chain that cannot be replayed is ErrPatchUnsupported
// with the cause in the message but not in the chain (so that a domain
// validation error inside it does not make the CLI report invalid input).
// Everything else passes through untouched.
func TestCharChainErrorMapping(t *testing.T) {
	if mapChainErr(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	for _, tc := range []struct {
		in   error
		want error
	}{
		{chain.ErrStreamNotFound, domain.ErrDocNotFound},
		{fmt.Errorf("load: %w", chain.ErrStreamNotFound), domain.ErrDocNotFound},
		{chain.ErrPatchAfterDelete, ErrDocDeleted},
		{fmt.Errorf("%w (tx abc)", chain.ErrPatchAfterDelete), ErrDocDeleted},
	} {
		if got := mapChainErr(tc.in); got != tc.want {
			t.Errorf("mapChainErr(%v) = %v, want %v itself", tc.in, got, tc.want)
		}
	}
	for _, cause := range []error{
		chain.ErrPatcherRequired,
		chain.ErrPatchWithoutBase,
		chain.ErrMergeWithoutBase,
		domain.ErrMissingPayload,
		domain.ErrInvalidOp,
		fmt.Errorf("%w (tx abc)", chain.ErrPatchWithoutBase),
	} {
		got := mapChainErr(cause)
		if !errors.Is(got, ErrPatchUnsupported) || errors.Is(got, cause) || got.Error() != "patch operations not supported: "+cause.Error() {
			t.Errorf("mapChainErr(%v) = %v", cause, got)
		}
	}
	for _, other := range []error{
		chain.ErrMissingTx, chain.ErrCycle, chain.ErrDuplicateHash, chain.ErrDecode, chain.ErrInvalidTx, chain.ErrNoTxs, chain.ErrWalkUnsupported,
		domain.ErrDocNotFound, context.Canceled, errors.New("boom"),
	} {
		if got := mapChainErr(other); got != other {
			t.Errorf("mapChainErr(%v) = %v, want it untouched", other, got)
		}
	}
}

// TestCharLogOverTwoFilesOfOneContent pins what a log returns for a stream
// in which several files hold one transaction (here a copy of the head, of
// two transactions in the middle and of the root, under names that sort
// before, between and after the others). The walk links a content once,
// whichever file delivers it first, so the log lists every transaction of
// the head chain once and none twice, whole or in pages of any size: the
// entries of the stream without the copies. The full read does not load
// such a stream: chain.ErrDuplicateHash, as TestCharLogFullChainErrors pins
// it. The two paths differ here and stay as they are: the full read's error
// is pinned output, and a walk that looked for copies would read the whole
// stream on every read.
func TestCharLogOverTwoFilesOfOneContent(t *testing.T) {
	ctx := context.Background()
	store, want := charLogStream(t)
	w := memstore.NewWriter(t, memstore.New(), "doc") // only for its stream path
	files := store.Streams[w.Stream].Files
	const base = 1_700_000_000_000_000_000
	contentOf := func(entry LogEntry) []byte { return files[fmt.Sprintf("%d_%s.txpb", entry.Timestamp, entry.Op)] }
	files[fmt.Sprintf("%d_copy.txpb", base+9000)] = contentOf(want[4]) // the root, under the newest name
	files[fmt.Sprintf("%d_copy.txpb", base+4500)] = contentOf(want[0]) // the head, under an older name
	files[fmt.Sprintf("%d_copy.txpb", base+3500)] = contentOf(want[2]) // the snapshot, just before its own file: a cursor names the copy
	files[fmt.Sprintf("%d_copy.txpb", base+500)] = contentOf(want[3])  // the patch, under the oldest name

	got, err := newLog(store).Log(ctx, "users", "doc")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Log over a walk = %+v, %v; want every transaction once: %+v", got, err, want)
	}
	for _, limit := range []int{1, 2, 3} {
		var paged []LogEntry
		for cursor, pages := "", 0; ; pages++ {
			page, err := newLog(store).LogPaginated(ctx, "users", "doc", LogOptions{Limit: limit, Cursor: cursor})
			if err != nil || pages > len(want) {
				t.Fatalf("limit %d: page %d = %+v, %v", limit, pages, page, err)
			}
			paged = append(paged, page.Entries...)
			if cursor = page.NextCursor; cursor == "" {
				break
			}
		}
		if !reflect.DeepEqual(paged, want) {
			t.Errorf("limit %d: the pages list %+v, want every transaction once: %+v", limit, paged, want)
		}
	}

	full := plainStore{store}
	if got, err := newLog(full).Log(ctx, "users", "doc"); !errors.Is(err, chain.ErrDuplicateHash) || got != nil {
		t.Errorf("Log over the full read = %+v, %v; want chain.ErrDuplicateHash", got, err)
	}
	if got, err := newLog(full).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2}); !errors.Is(err, chain.ErrDuplicateHash) || !reflect.DeepEqual(got, LogPage{}) {
		t.Errorf("page over the full read = %+v, %v; want chain.ErrDuplicateHash", got, err)
	}
}

// TestCharLogPageResumedOffTheHeadChain pins, as found, the one case in
// which a page resumed by the walk and the same page cut from the full read
// differ: a version 2 cursor whose transaction is still in its file but no
// longer on the head chain (here a second child of the root, beside the
// chain, as a merge leaves one; `integrity verify` reports such a file as
// orphan_tx). The full read answers the bare ErrInvalidCursor, as it does
// for the same cursor without its file name. The walk checks the content of
// the cursor's file, not its place, and lists the ancestors of that
// transaction.
//
// It stays as found: proving the anchor against the head takes every
// transaction between the two, which a page does not read
// (TestLogPaginatedReadsOnePagePerCall pins a page at its entries and its
// anchor), and the cursor, whose text is pinned (TestCharLogPages), does
// not carry the head it was issued under. A change that makes the walk
// answer ErrInvalidCursor here corrects this test.
func TestCharLogPageResumedOffTheHeadChain(t *testing.T) {
	ctx := context.Background()
	store := memstore.New()
	w := memstore.NewWriter(t, store, "doc")
	_, root := w.Put(`{"n":0}`)
	w.Patch(`[{"op":"replace","path":"/n","value":1}]`)
	w.Patch(`[{"op":"replace","path":"/n","value":2}]`)

	// Beside the chain: another child of the root, in a file of its own.
	beside := memstore.NewWriter(t, memstore.New(), "doc")
	if _, same := beside.Put(`{"n":0}`); same != root {
		t.Fatal("unexpected fixture: the two roots differ")
	}
	beside.TS += 500 // a name between those of the two patches
	name, hash := beside.Patch(`[{"op":"replace","path":"/n","value":9}]`)
	store.Streams[w.Stream].Files[name] = beside.Store.Streams[beside.Stream].Files[name]
	encode := func(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }
	named := encode(fmt.Sprintf(`{"v":2,"ts":%d,"h":%q,"n":%q}`, beside.TS, hash, name))
	unnamed := encode(fmt.Sprintf(`{"v":2,"ts":%d,"h":%q}`, beside.TS, hash))

	for readerName, reader := range map[string]ReadStore{"walk": store, "full": plainStore{store}} {
		if got, err := newLog(reader).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2, Cursor: unnamed}); err != ErrInvalidCursor || !reflect.DeepEqual(got, LogPage{}) {
			t.Errorf("%s, without the file name: page = %+v, %v; want the bare ErrInvalidCursor", readerName, got, err)
		}
	}
	if got, err := newLog(plainStore{store}).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2, Cursor: named}); err != ErrInvalidCursor || !reflect.DeepEqual(got, LogPage{}) {
		t.Errorf("full read: page = %+v, %v; want the bare ErrInvalidCursor", got, err)
	}
	got, err := newLog(store).LogPaginated(ctx, "users", "doc", LogOptions{Limit: 2, Cursor: named})
	want := LogPage{Entries: []LogEntry{{TxID: "01TX0000000000000000000001", TxHash: root, Timestamp: 1_700_000_000_000_001_000, Op: domain.TxOpPut}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("walk: page = %+v, %v; pinned as found: the ancestors of the cursor's transaction, %+v", got, err, want)
	}
}
