package doc

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Characterization tests of the write use cases (put, patch, delete,
// revert). They pin the transaction each one hands to the store, byte for
// byte, the result it returns, and the error of every way it can fail, so
// that a rewrite of the services keeps what is stored and what callers see.

// Paths of the document users/u1 in the default (sharded) layout.
const (
	charStreamU1 = "documents/users/bf/fe/DOC_bffe964c6e7645a5d25261ce1f5215e691e19d592abf0db1193d93f7fc7b75db"
	charStateU1  = "state/users/bf/fe/DOC_bffe964c6e7645a5d25261ce1f5215e691e19d592abf0db1193d93f7fc7b75db"
)

// charSeedHash is the content hash of charSeedTx, the document the write
// tests start from.
const charSeedHash = "6dca2270a5aaa23e414cde5bfeac0fd4efc09ed181e8c2f1f7549d3c5508e269"

// charSeedTx returns the PUT of {"a":1} as users/u1 that the write tests
// start from; its content hash is charSeedHash. A function and not a
// variable, so that no test can change the transaction another one reads.
func charSeedTx() domain.Transaction {
	return domain.Transaction{TxID: "01HSEED", Timestamp: 1, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`)}
}

// charEncode encodes tx with the production encoder; it fails the test t
// when tx does not encode.
func charEncode(t *testing.T, tx domain.Transaction) []byte {
	t.Helper()
	data, err := realEncoder.Encode(tx)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return data
}

// charStore answers every port call from a field, records the calls in
// order and keeps what was written. It cannot walk a stream, so services
// read through the full-load path.
//
// A call is logged as "<method> <path>" ("PutTx" alone), the form the tests
// compare with their want lists.
// Concurrency: no lock; one goroutine per store.
type charStore struct {
	calls []string

	head    string
	headErr error
	// state answers LoadHeadTx under state/, stream under documents/.
	state     TxBlob
	stateErr  error
	stream    TxBlob
	streamErr error
	txs       []TxBlob
	txsErr    error
	putResult PutResult
	putErr    error

	written []TxWrite
}

// LoadStreamHead logs the call and returns the scripted head and error.
func (s *charStore) LoadStreamHead(_ context.Context, streamPath string) (string, error) {
	s.calls = append(s.calls, "LoadStreamHead "+streamPath)
	return s.head, s.headErr
}

// LoadHeadTx logs the call and returns the scripted state entry and error
// for a path under state/, the scripted stream head tx and error otherwise.
func (s *charStore) LoadHeadTx(_ context.Context, streamPath string) (TxBlob, error) {
	s.calls = append(s.calls, "LoadHeadTx "+streamPath)
	if strings.HasPrefix(streamPath, domain.StateRoot+"/") {
		return s.state, s.stateErr
	}
	return s.stream, s.streamErr
}

// LoadStreamTxs logs the call and returns the scripted tx files and error.
func (s *charStore) LoadStreamTxs(_ context.Context, streamPath string) ([]TxBlob, error) {
	s.calls = append(s.calls, "LoadStreamTxs "+streamPath)
	return s.txs, s.txsErr
}

// PutTx logs the call, keeps write (also when it then fails) and returns
// the scripted result and error.
func (s *charStore) PutTx(_ context.Context, write TxWrite) (PutResult, error) {
	s.calls = append(s.calls, "PutTx")
	s.written = append(s.written, write)
	return s.putResult, s.putErr
}

// charUntouchedStore fails the test when a service reaches the store. It
// reports with t.Error and answers zero values, so the test goes on and
// shows every call that should not have happened.
type charUntouchedStore struct {
	t *testing.T
}

// LoadStreamHead fails the test t.
func (s charUntouchedStore) LoadStreamHead(context.Context, string) (string, error) {
	s.t.Error("the store was asked for a stream head")
	return "", nil
}

// LoadHeadTx fails the test t.
func (s charUntouchedStore) LoadHeadTx(context.Context, string) (TxBlob, error) {
	s.t.Error("the store was asked for a head tx")
	return TxBlob{}, nil
}

// LoadStreamTxs fails the test t.
func (s charUntouchedStore) LoadStreamTxs(context.Context, string) ([]TxBlob, error) {
	s.t.Error("the store was asked for the txs of a stream")
	return nil, nil
}

// PutTx fails the test t.
func (s charUntouchedStore) PutTx(context.Context, TxWrite) (PutResult, error) {
	s.t.Error("the store was asked to write")
	return PutResult{}, nil
}

// charSchema is a SchemaValidator that records what it was asked.
type charSchema struct {
	version string
	err     error
	calls   []string
}

// ValidateDocument logs "<collection> <document>" and returns the scripted
// version and error. It takes no repository path: a validator is bound to
// the repository of the services it is given to.
func (s *charSchema) ValidateDocument(_ context.Context, collection string, document []byte) (string, error) {
	s.calls = append(s.calls, collection+" "+string(document))
	return s.version, s.err
}

// charCanonAt is the real canonicalizer that fails on its failAt-th call
// (never when failAt is 0).
type charCanonAt struct {
	failAt int
	err    error
	calls  int
}

// Canonicalize counts the call and returns err on the failAt-th one; the
// others go to the production canonicalizer.
func (c *charCanonAt) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	c.calls++
	if c.calls == c.failAt {
		return nil, c.err
	}
	return realCanon.Canonicalize(ctx, input)
}

// charEncoderAt is the real encoder that fails on its failAt-th call (never
// when failAt is 0).
type charEncoderAt struct {
	failAt int
	err    error
	calls  int
}

// Encode counts the call and returns err on the failAt-th one; the others go
// to the production encoder.
func (e *charEncoderAt) Encode(tx domain.Transaction) ([]byte, error) {
	e.calls++
	if e.calls == e.failAt {
		return nil, e.err
	}
	return realEncoder.Encode(tx)
}

// charAbs returns path made absolute against the working directory, as a
// driver resolves the --repo flag once before it binds the services to the
// result; it fails the test t when the working directory cannot be named.
//
// Time: O(n) | Space: O(n), where n is len(path), plus the system call that
// names the working directory.
func charAbs(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	return abs
}

// charHex decodes the hex form of pinned transaction bytes; it fails the
// test t on a malformed literal.
func charHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex: %v", err)
	}
	return data
}

// charEqualWrite fails the test t when got and want differ, printing both
// with their tx bytes in hex, which %+v would print as decimal numbers.
func charEqualWrite(t *testing.T, got, want TxWrite) {
	t.Helper()
	if reflect.DeepEqual(got, want) {
		return
	}
	t.Fatalf("TxWrite differs:\n got %+v\n     tx bytes %x\n     state tx bytes %x\nwant %+v\n     tx bytes %x\n     state tx bytes %x",
		got, got.TxBytes, got.StateTxBytes, want, want.TxBytes, want.StateTxBytes)
}

// TestCharDocErrorTexts pins the text of every exported error of the
// package and of the constants callers compare against. The CLI prints the
// texts and maps the errors to exit codes; the SDK re-exports some of them.
func TestCharDocErrorTexts(t *testing.T) {
	for err, want := range map[error]string{
		ErrCollectionRequired:   "collection is required",
		ErrInvalidCollection:    "invalid collection name",
		ErrDocIDRequired:        "doc id is required",
		ErrPayloadRequired:      "payload is required",
		ErrDocNotFound:          "document not found",
		ErrDocDeleted:           "document deleted",
		ErrPatchUnsupported:     "patch operations not supported",
		ErrTxReferenceRequired:  "tx id or tx hash is required",
		ErrTxReferenceAmbiguous: "tx id and tx hash cannot be used together",
		ErrTxNotFound:           "transaction not found",
		ErrSchemaViolation:      "document violates collection schema",
		ErrInvalidJSON:          "invalid JSON",
		ErrInvalidPatch:         "invalid patch",
		ErrInvalidCursor:        "invalid cursor",
	} {
		if err.Error() != want {
			t.Errorf("error text %q, want %q", err.Error(), want)
		}
	}
	if ExpectNoStream != "<none>" || DefaultLogPageLimit != 100 {
		t.Fatalf("ExpectNoStream = %q, DefaultLogPageLimit = %d", ExpectNoStream, DefaultLogPageLimit)
	}
}

// TestCharArgumentValidation pins the checks every use case runs on its
// arguments before it touches the store, their order, and the exact error
// of each: collection (trimmed; required, then a valid name), document id
// (trimmed; required), then what only some use cases need (a payload, a tx
// reference), and the repository path the service is bound to last (a
// driver binds a blank path as it is). The order decides which error a
// caller with several mistakes sees, and the store must not be reached.
func TestCharArgumentValidation(t *testing.T) {
	ctx := context.Background()
	store := charUntouchedStore{t: t}
	newPut := func(repo string) *PutService {
		return NewPutService(repo, store, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, "", "")
	}
	newPatch := func(repo string) *PatchService {
		return NewPatchService(repo, store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "")
	}
	newRevert := func(repo string) *RevertService {
		return NewRevertService(repo, store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "")
	}

	useCases := map[string]func(repo, collection, docID string) error{
		"put": func(repo, collection, docID string) error {
			_, err := newPut(repo).Put(ctx, collection, docID, []byte(`{}`))
			return err
		},
		"patch": func(repo, collection, docID string) error {
			_, err := newPatch(repo).Patch(ctx, collection, docID, []byte(`[]`))
			return err
		},
		"delete": func(repo, collection, docID string) error {
			_, err := NewDeleteService(repo, store, store, realEncoder, realDecoder, realHasher, guardClock{}, guardIDs{}, "", "").Delete(ctx, collection, docID)
			return err
		},
		"revert": func(repo, collection, docID string) error {
			_, err := newRevert(repo).Revert(ctx, collection, docID, RevertOptions{TxID: "01H"})
			return err
		},
		"get": func(repo, collection, docID string) error {
			_, err := NewGetService(repo, store, realDecoder, realHasher, realPatcher, "").Get(ctx, collection, docID)
			return err
		},
		"log": func(repo, collection, docID string) error {
			_, err := NewLogService(repo, store, realDecoder, realHasher, "").Log(ctx, collection, docID)
			return err
		},
		"log page": func(repo, collection, docID string) error {
			// A malformed cursor is only looked at after these checks.
			_, err := NewLogService(repo, store, realDecoder, realHasher, "").LogPaginated(ctx, collection, docID, LogOptions{Cursor: "!!!"})
			return err
		},
	}
	cases := []struct {
		repo, collection, docID string
		want                    error
	}{
		{"repo", "", "u1", ErrCollectionRequired},
		{"repo", " \t\n", "u1", ErrCollectionRequired},
		{"repo", "a/b", "u1", ErrInvalidCollection},
		{"repo", "..", "u1", ErrInvalidCollection},
		{"repo", `a\b`, "u1", ErrInvalidCollection},
		{"repo", strings.Repeat("x", domain.MaxCollectionNameBytes+1), "u1", ErrInvalidCollection},
		{"repo", "users", "", ErrDocIDRequired},
		{"repo", "users", "  ", ErrDocIDRequired},
		{"", "users", "u1", domain.ErrRepoPathRequired},
		{" ", "users", "u1", domain.ErrRepoPathRequired},
		// Several mistakes at once: the first check wins.
		{"", "", "", ErrCollectionRequired},
		{"", "a/b", "", ErrInvalidCollection},
		{"", "users", "", ErrDocIDRequired},
	}
	for name, call := range useCases {
		for _, tc := range cases {
			if err := call(tc.repo, tc.collection, tc.docID); err != tc.want {
				t.Errorf("%s(repo %q, collection %q, doc %q) = %v, want %v", name, tc.repo, tc.collection, tc.docID, err, tc.want)
			}
		}
	}
	if domain.ErrRepoPathRequired.Error() != "repo path is required" {
		t.Fatalf("ErrRepoPathRequired = %q", domain.ErrRepoPathRequired)
	}

	// What only some use cases need comes after the document id and before
	// the repository path.
	put, patch, revert := newPut(""), newPatch(""), newRevert("")
	for _, payload := range [][]byte{nil, {}} {
		if _, err := put.Put(ctx, "users", "u1", payload); err != ErrPayloadRequired {
			t.Errorf("put without payload = %v", err)
		}
		if _, err := patch.Patch(ctx, "users", "u1", payload); err != ErrPayloadRequired {
			t.Errorf("patch without payload = %v", err)
		}
		if _, err := put.Put(ctx, "users", " ", payload); err != ErrDocIDRequired {
			t.Errorf("put without doc id and payload = %v", err)
		}
	}
	for _, tc := range []struct {
		opts RevertOptions
		want error
	}{
		{RevertOptions{}, ErrTxReferenceRequired},
		{RevertOptions{TxID: " ", TxHash: "\t"}, ErrTxReferenceRequired},
		{RevertOptions{TxID: "01H", TxHash: "abc"}, ErrTxReferenceAmbiguous},
	} {
		if _, err := revert.Revert(ctx, "users", "u1", tc.opts); err != tc.want {
			t.Errorf("revert %+v = %v, want %v", tc.opts, err, tc.want)
		}
		if _, err := revert.Revert(ctx, "users", "", tc.opts); err != ErrDocIDRequired {
			t.Errorf("revert %+v without doc id = %v", tc.opts, err)
		}
	}
}

// TestCharPutWritesOneTxForStreamAndState pins the TxWrite of a put, field
// by field and byte by byte, with the production codecs: the collection and
// the document id are trimmed, the payload is stored in canonical form, the
// stream and state paths use the default layout (the services were built
// with an unknown layout and history mode, which fall back to sharded and
// append), the state entry is the same tx as the stream entry, and the
// expected stream head is "<none>" for a new document and the head read for
// an existing one. In amend mode the tx has no parent, but the head is still
// guarded. The hashes are fixed vectors: they change if the tx bytes do.
func TestCharPutWritesOneTxForStreamAndState(t *testing.T) {
	repo := charAbs(t, "the-repo")
	newTx := domain.Transaction{TxID: "01HGUARD", Timestamp: 1700000000000000000, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{"a":1,"b":2}`)}
	newBytes := charHex(t, "0a083031484755415244108080a8b1e39fe7cb171a057573657273220275312801320d7b2261223a312c2262223a327d")
	const newHash = "ecf4247119eb67e2ac988b4385b7754a6e156687172463629285a3af1be2ffe6"

	store := &charStore{}
	service := NewPutService(repo, store, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, "no-such-layout", "no-such-mode")
	result, err := service.Put(context.Background(), " users ", "\tu1\n", []byte(" {\"b\":2, \"a\":1} \n"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if result != (PutResult{TxHash: newHash, TxID: "01HGUARD"}) {
		t.Fatalf("result = %+v", result)
	}
	if want := []string{"LoadStreamHead " + charStreamU1, "PutTx"}; !reflect.DeepEqual(store.calls, want) {
		t.Fatalf("store calls = %q, want %q", store.calls, want)
	}
	charEqualWrite(t, store.written[0], TxWrite{
		StreamPath: charStreamU1, TxBytes: newBytes, TxHash: newHash, Tx: newTx,
		ExpectedStreamHead: "<none>",
		StatePath:          charStateU1, StateTxBytes: newBytes, StateTxHash: newHash, StateTx: newTx,
	})

	for _, tc := range []struct {
		mode       domain.HistoryMode
		wantParent string
		wantHash   string
	}{
		{domain.HistoryModeAppend, charSeedHash, "09c572f63c7c37effd68c45a426b623c296a70069155d41a1c27a04ea38c287c"},
		{domain.HistoryModeAmend, "", "efed8ac2f19678c49572f850fc2ae58408e5bf50b77df28001c258577e20f7cf"},
	} {
		store := &charStore{head: charSeedHash}
		service := NewPutService(repo, store, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, domain.StreamLayoutSharded, tc.mode)
		result, err := service.Put(context.Background(), "users", "u1", []byte(`{"a":2}`))
		if err != nil || result != (PutResult{TxHash: tc.wantHash, TxID: "01HGUARD"}) {
			t.Fatalf("%s: Put = %+v, %v", tc.mode, result, err)
		}
		tx := domain.Transaction{TxID: "01HGUARD", Timestamp: 1700000000000000000, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{"a":2}`), ParentHash: tc.wantParent}
		encoded := charEncode(t, tx)
		charEqualWrite(t, store.written[0], TxWrite{
			StreamPath: charStreamU1, TxBytes: encoded, TxHash: tc.wantHash, Tx: tx,
			ExpectedStreamHead: charSeedHash,
			StatePath:          charStateU1, StateTxBytes: encoded, StateTxHash: tc.wantHash, StateTx: tx,
		})
	}

	// The flat layout only changes the two paths.
	flat := &charStore{}
	if _, err := NewPutService(repo, flat, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, domain.StreamLayoutFlat, domain.HistoryModeAppend).
		Put(context.Background(), "users", "u1", []byte(`{"a":1,"b":2}`)); err != nil {
		t.Fatalf("Put (flat): %v", err)
	}
	const doc = "DOC_bffe964c6e7645a5d25261ce1f5215e691e19d592abf0db1193d93f7fc7b75db"
	if w := flat.written[0]; w.StreamPath != "documents/users/"+doc || w.StatePath != "state/users/"+doc || w.TxHash != newHash {
		t.Fatalf("flat layout: stream %q, state %q, hash %s", w.StreamPath, w.StatePath, w.TxHash)
	}
}

// TestCharWriteResultComesFromTheStore pins what a write returns: the
// result of the store's PutTx, in which only an empty tx hash or tx id is
// filled in with what the service computed. The commit hash is always the
// store's. All four write use cases share this rule; a refactor that builds
// the result itself would drop the commit hash or override the store.
func TestCharWriteResultComesFromTheStore(t *testing.T) {
	ctx := context.Background()
	seed := TxBlob{Bytes: charEncode(t, charSeedTx())}
	for _, tc := range []struct {
		fromStore PutResult
		wantFill  bool
	}{
		{PutResult{CommitHash: "c1", TxHash: "store-hash", TxID: "store-id"}, false},
		{PutResult{CommitHash: "c1"}, true},
		{PutResult{}, true},
	} {
		newStore := func() *charStore {
			return &charStore{head: charSeedHash, state: seed, stream: seed, txs: []TxBlob{seed}, putResult: tc.fromStore}
		}
		check := func(name string, store *charStore, result PutResult, err error) {
			t.Helper()
			want := tc.fromStore
			if tc.wantFill {
				want.TxHash, want.TxID = store.written[0].TxHash, "01HGUARD"
			}
			if err != nil || result != want || want.TxHash == "" {
				t.Errorf("%s with store result %+v = %+v, %v; want %+v", name, tc.fromStore, result, err, want)
			}
		}

		store := newStore()
		result, err := NewPutService("repo", store, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, "", "").Put(ctx, "users", "u1", []byte(`{"a":2}`))
		check("put", store, result, err)

		store = newStore()
		result, err = NewPatchService("repo", store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "").
			Patch(ctx, "users", "u1", []byte(`[{"op":"add","path":"/b","value":1}]`))
		check("patch", store, result, err)

		store = newStore()
		result, err = NewDeleteService("repo", store, store, realEncoder, realDecoder, realHasher, guardClock{}, guardIDs{}, "", "").Delete(ctx, "users", "u1")
		check("delete", store, result, err)

		store = newStore()
		result, err = NewRevertService("repo", store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "").
			Revert(ctx, "users", "u1", RevertOptions{TxHash: charSeedHash})
		check("revert", store, result, err)
	}
}

// TestCharPutErrorPrecedence pins the error of a put for every port that
// can fail, and which one is reported when several would: the stream head,
// the canonicalizer (wrapped as "invalid JSON: <cause>", with both in the
// chain), the schema validator, the id generator, the encoder, the store's
// write. Every error but the canonicalizer's is returned as it is, and
// nothing is written after a failure. A cancelled canonicalization is not
// an invalid document: the context error comes back untouched.
func TestCharPutErrorPrecedence(t *testing.T) {
	errHead, errCanon, errSchema := errors.New("head failed"), errors.New("unexpected token"), errors.New("schema says no")
	errID, errEncode, errPut := errors.New("no entropy"), errors.New("encode failed"), errors.New("write failed")
	type failing struct{ head, canon, schema, id, encode, put bool }
	for _, tc := range []struct {
		name     string
		failing  failing
		want     error
		wantText string
		wantPut  bool
	}{
		{"everything", failing{true, true, true, true, true, true}, errHead, "head failed", false},
		{"from the canonicalizer on", failing{false, true, true, true, true, true}, errCanon, "invalid JSON: unexpected token", false},
		{"from the schema on", failing{false, false, true, true, true, true}, errSchema, "schema says no", false},
		{"from the id on", failing{false, false, false, true, true, true}, errID, "no entropy", false},
		{"from the encoder on", failing{false, false, false, false, true, true}, errEncode, "encode failed", false},
		{"the write", failing{false, false, false, false, false, true}, errPut, "write failed", true},
	} {
		store, schema := &charStore{}, &charSchema{}
		canon, encoder, ids := &charCanonAt{}, &charEncoderAt{}, fakeIDGen{id: "01H"}
		if tc.failing.head {
			store.headErr = errHead
		}
		if tc.failing.canon {
			canon.failAt, canon.err = 1, errCanon
		}
		if tc.failing.schema {
			schema.err = errSchema
		}
		if tc.failing.id {
			ids.err = errID
		}
		if tc.failing.encode {
			encoder.failAt, encoder.err = 1, errEncode
		}
		if tc.failing.put {
			store.putErr = errPut
		}
		service := NewPutService("repo", store, canon, encoder, realHasher, guardClock{}, ids, "", "").WithSchemaValidator(schema)
		result, err := service.Put(context.Background(), "users", "u1", []byte(`{"a":1}`))
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText || result != (PutResult{}) {
			t.Errorf("%s: Put = %+v, %v; want %q", tc.name, result, err, tc.wantText)
		}
		if tc.want == errCanon {
			if !errors.Is(err, ErrInvalidJSON) {
				t.Errorf("%s: a canonicalizer failure must be ErrInvalidJSON, got %v", tc.name, err)
			}
		} else if err != tc.want {
			t.Errorf("%s: the port's error must come back as it is, got %#v", tc.name, err)
		}
		if (len(store.written) == 1) != tc.wantPut {
			t.Errorf("%s: writes = %d", tc.name, len(store.written))
		}
	}

	for _, cancelled := range []error{context.Canceled, context.DeadlineExceeded, fmt.Errorf("canonicalize: %w", context.Canceled)} {
		store := &charStore{}
		service := NewPutService("repo", store, &charCanonAt{failAt: 1, err: cancelled}, realEncoder, realHasher, guardClock{}, guardIDs{}, "", "")
		if _, err := service.Put(context.Background(), "users", "u1", []byte(`{"a":1}`)); err != cancelled || errors.Is(err, ErrInvalidJSON) {
			t.Errorf("a canonicalization ended by %v = %v, want the context error as it is", cancelled, err)
		}
	}
}

// TestCharWritesRecordTheSchemaVersion pins the contract with the schema
// validator for the three use cases that have one: it is asked once, with
// the trimmed collection and the document that is about to be stored
// (canonical for a put, the patched document for a patch, the restored
// document for a revert), and the version it returns is recorded in the
// stream tx and in the state tx. Without a validator the version is empty.
// A delete never asks. The services are bound to the absolute path a driver
// gives; the validator, bound to the same repository, is not told it.
func TestCharWritesRecordTheSchemaVersion(t *testing.T) {
	ctx := context.Background()
	repo := charAbs(t, "repo")
	seed := TxBlob{Bytes: charEncode(t, charSeedTx())}
	newStore := func() *charStore {
		return &charStore{head: charSeedHash, state: seed, stream: seed, txs: []TxBlob{seed}}
	}
	check := func(name string, store *charStore, schema *charSchema, err error, wantDoc string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if want := []string{"users " + wantDoc}; !reflect.DeepEqual(schema.calls, want) {
			t.Errorf("%s: validator calls = %q, want %q", name, schema.calls, want)
		}
		if w := store.written[0]; w.Tx.SchemaVersion != "sha256:0123456789abcdef" || w.StateTx.SchemaVersion != "sha256:0123456789abcdef" {
			t.Errorf("%s: schema versions %q and %q", name, w.Tx.SchemaVersion, w.StateTx.SchemaVersion)
		}
	}

	store, schema := newStore(), &charSchema{version: "sha256:0123456789abcdef"}
	put := NewPutService(repo, store, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, "", "")
	if put.WithSchemaValidator(schema) != put {
		t.Fatal("WithSchemaValidator must return the service it was called on")
	}
	_, err := put.Put(ctx, " users ", "u1", []byte(`{ "b":2, "a":1 }`))
	check("put", store, schema, err, `{"a":1,"b":2}`)

	store, schema = newStore(), &charSchema{version: "sha256:0123456789abcdef"}
	patch := NewPatchService(repo, store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "")
	if patch.WithSchemaValidator(schema) != patch {
		t.Fatal("WithSchemaValidator must return the service it was called on")
	}
	_, err = patch.Patch(ctx, " users ", "u1", []byte(`[{"op":"add","path":"/b","value":2}]`))
	check("patch", store, schema, err, `{"a":1,"b":2}`)

	store, schema = newStore(), &charSchema{version: "sha256:0123456789abcdef"}
	revert := NewRevertService(repo, store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "")
	if revert.WithSchemaValidator(schema) != revert {
		t.Fatal("WithSchemaValidator must return the service it was called on")
	}
	_, err = revert.Revert(ctx, " users ", "u1", RevertOptions{TxHash: charSeedHash})
	check("revert", store, schema, err, `{"a":1}`)

	// A violation stops the write and comes back as the validator returned it.
	violation := fmt.Errorf("%w (users): /: missing properties: 'title'", ErrSchemaViolation)
	store, schema = newStore(), &charSchema{err: violation}
	if _, err := NewRevertService(repo, store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "").
		WithSchemaValidator(schema).Revert(ctx, "users", "u1", RevertOptions{TxHash: charSeedHash}); err != violation || len(store.written) != 0 {
		t.Fatalf("revert of a document the schema rejects = %v (writes: %d)", err, len(store.written))
	}

	// No validator: no version.
	store = newStore()
	if _, err := NewPutService(repo, store, realCanon, realEncoder, realHasher, guardClock{}, guardIDs{}, "", "").WithSchemaValidator(nil).
		Put(ctx, "users", "u1", []byte(`{}`)); err != nil || store.written[0].Tx.SchemaVersion != "" {
		t.Fatalf("put without a validator: %v, version %q", err, store.written[0].Tx.SchemaVersion)
	}
}

// TestCharPatchWritesStreamAndStateTxs pins the TxWrite of a patch in both
// history modes, with the production codecs. In append mode the stream gets
// a PATCH tx (the canonical patch, chained to the head) and the state gets a
// separate MERGE tx with the patched document and no parent, so the two
// hashes differ. In amend mode the stream gets that MERGE tx itself and the
// state shares its bytes. Both guard the head the patch was computed from.
// The document comes from the state entry: the stream is not read.
func TestCharPatchWritesStreamAndStateTxs(t *testing.T) {
	repo := charAbs(t, "the-repo")
	seed := TxBlob{Bytes: charEncode(t, charSeedTx())}
	stateTx := domain.Transaction{TxID: "01HGUARD", Timestamp: 1700000000000000000, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Snapshot: []byte(`{"a":2}`)}
	const stateHash = "f3b9d8f6b04c3d03eea63e1c0d02b5850339a9e77ff7703a18a4a6bf88248031"
	patchTx := domain.Transaction{TxID: "01HGUARD", Timestamp: 1700000000000000000, Collection: "users", DocID: "u1", Op: domain.TxOpPatch,
		Patch: []byte(`[{"op":"replace","path":"/a","value":2}]`), ParentHash: charSeedHash}
	const patchHash = "801338efe27671ff831945e547721602f19532c6b7823aa485b8db3b18c9eebd"

	for _, tc := range []struct {
		mode     domain.HistoryMode
		wantTx   domain.Transaction
		wantHash string
	}{
		{domain.HistoryModeAppend, patchTx, patchHash},
		{domain.HistoryModeAmend, stateTx, stateHash},
	} {
		store := &charStore{head: charSeedHash, state: seed}
		service := NewPatchService(repo, store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, domain.StreamLayoutSharded, tc.mode)
		result, err := service.Patch(context.Background(), " users ", " u1 ", []byte(` [ {"value":2, "path":"/a", "op":"replace"} ] `))
		if err != nil || result != (PutResult{TxHash: tc.wantHash, TxID: "01HGUARD"}) {
			t.Fatalf("%s: Patch = %+v, %v", tc.mode, result, err)
		}
		if want := []string{"LoadStreamHead " + charStreamU1, "LoadHeadTx " + charStateU1, "PutTx"}; !reflect.DeepEqual(store.calls, want) {
			t.Fatalf("%s: store calls = %q, want %q", tc.mode, store.calls, want)
		}
		charEqualWrite(t, store.written[0], TxWrite{
			StreamPath: charStreamU1, TxBytes: charEncode(t, tc.wantTx), TxHash: tc.wantHash, Tx: tc.wantTx,
			ExpectedStreamHead: charSeedHash,
			StatePath:          charStateU1, StateTxBytes: charEncode(t, stateTx), StateTxHash: stateHash, StateTx: stateTx,
		})
	}
}

// TestCharPatchBaseDocument pins where a patch reads the document it
// changes. A state entry with a snapshot (a PUT or a MERGE) is used as it
// is; a state entry that says deleted ends the patch; anything else (no
// state entry, an empty one, one that does not decode, one without a
// snapshot) falls back to replaying the stream from the head that was read.
// Unlike `doc get`, a state entry that does not decode is not an error
// here. A rewrite that shares the lookup between the two would change one
// of them.
func TestCharPatchBaseDocument(t *testing.T) {
	seedBytes := charEncode(t, charSeedTx())
	second := domain.Transaction{TxID: "01HSECOND", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpPatch,
		Patch: []byte(`[{"op":"add","path":"/from","value":"stream"}]`), ParentHash: charSeedHash}
	secondBytes := charEncode(t, second)
	secondHash := realHasher.SumHex(secondBytes)
	stream := []TxBlob{{Path: "tx/1_put.txpb", Bytes: seedBytes}, {Path: "tx/2_patch.txpb", Bytes: secondBytes}}
	stateWith := func(tx domain.Transaction) TxBlob { return TxBlob{Bytes: charEncode(t, tx)} }
	fromStream := `{"a":1,"from":"stream","patched":true}`
	boom := errors.New("boom")

	for _, tc := range []struct {
		name       string
		state      TxBlob
		stateErr   error
		wantDoc    string
		wantErr    error
		wantReplay bool
	}{
		{name: "state PUT", state: stateWith(domain.Transaction{TxID: "s", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpPut, Snapshot: []byte(`{"from":"state"}`)}),
			wantDoc: `{"from":"state","patched":true}`},
		{name: "state MERGE with a snapshot", state: stateWith(domain.Transaction{TxID: "s", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Snapshot: []byte(`{"from":"merge"}`)}),
			wantDoc: `{"from":"merge","patched":true}`},
		{name: "state DELETE", state: stateWith(domain.Transaction{TxID: "s", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpDelete}), wantErr: ErrDocDeleted},
		{name: "no state entry", stateErr: ErrDocNotFound, wantDoc: fromStream, wantReplay: true},
		{name: "wrapped not found", stateErr: fmt.Errorf("state: %w", ErrDocNotFound), wantDoc: fromStream, wantReplay: true},
		{name: "empty state entry", state: TxBlob{}, wantDoc: fromStream, wantReplay: true},
		{name: "state entry that does not decode", state: TxBlob{Bytes: []byte{0xff, 0xff, 0xff}}, wantDoc: fromStream, wantReplay: true},
		{name: "state MERGE without snapshot", state: stateWith(domain.Transaction{TxID: "s", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpMerge, Patch: []byte(`[]`)}),
			wantDoc: fromStream, wantReplay: true},
		{name: "state PATCH", state: stateWith(domain.Transaction{TxID: "s", Timestamp: 9, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`)}),
			wantDoc: fromStream, wantReplay: true},
		{name: "state read failure", stateErr: boom, wantErr: boom},
	} {
		store := &charStore{head: secondHash, state: tc.state, stateErr: tc.stateErr, txs: stream}
		service := NewPatchService("repo", store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "")
		_, err := service.Patch(context.Background(), "users", "u1", []byte(`[{"op":"add","path":"/patched","value":true}]`))
		if err != tc.wantErr {
			t.Errorf("%s: Patch = %v, want %v", tc.name, err, tc.wantErr)
			continue
		}
		wantCalls := []string{"LoadStreamHead " + charStreamU1, "LoadHeadTx " + charStateU1}
		if tc.wantReplay {
			wantCalls = append(wantCalls, "LoadStreamTxs "+charStreamU1)
		}
		if tc.wantErr == nil {
			wantCalls = append(wantCalls, "PutTx")
			if got := string(store.written[0].StateTx.Snapshot); got != tc.wantDoc {
				t.Errorf("%s: patched document = %s, want %s", tc.name, got, tc.wantDoc)
			}
		}
		if !reflect.DeepEqual(store.calls, wantCalls) {
			t.Errorf("%s: store calls = %q, want %q", tc.name, store.calls, wantCalls)
		}
	}

	// The replay itself can fail: a head that is a tombstone, a chain that
	// does not start with a document, a head whose tx is not in the stream.
	tombstone := charEncode(t, domain.Transaction{TxID: "01HDEL", Timestamp: 3, Collection: "users", DocID: "u1", Op: domain.TxOpDelete, ParentHash: secondHash})
	baseless := charEncode(t, domain.Transaction{TxID: "01HBASE", Timestamp: 1, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`)})
	for _, tc := range []struct {
		name     string
		head     string
		txs      []TxBlob
		want     error
		wantText string
	}{
		{"deleted head", realHasher.SumHex(tombstone), append(append([]TxBlob{}, stream...), TxBlob{Path: "tx/3_delete.txpb", Bytes: tombstone}), ErrDocDeleted, "document deleted"},
		{"patch without a base", realHasher.SumHex(baseless), []TxBlob{{Path: "tx/1_patch.txpb", Bytes: baseless}}, ErrPatchUnsupported,
			"patch operations not supported: patch without base document (tx " + realHasher.SumHex(baseless) + ")"},
		{"head not in the stream", "0000", stream, nil, "missing tx 0000"},
		{"stream without txs", secondHash, nil, nil, "no tx blobs found"},
	} {
		store := &charStore{head: tc.head, stateErr: ErrDocNotFound, txs: tc.txs}
		service := NewPatchService("repo", store, store, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "")
		_, err := service.Patch(context.Background(), "users", "u1", []byte(`[]`))
		if err == nil || err.Error() != tc.wantText || (tc.want != nil && !errors.Is(err, tc.want)) || len(store.written) != 0 {
			t.Errorf("%s: Patch = %v, want %q", tc.name, err, tc.wantText)
		}
	}
}

// TestCharPatchErrorPrecedence pins the error of a patch for every port
// that can fail and their order. A document that does not exist is reported
// before anything is said about the patch, even a patch that is not JSON. A
// patch that is not JSON is "invalid JSON: <cause>"; one that does not
// apply is "invalid patch: <cause>"; a service without a patcher answers
// ErrPatchUnsupported after the patch was parsed. The canonicalizer runs
// twice (the patch, then the patched document) and the second failure is
// not wrapped, and in append mode the encoder runs twice (stream tx, state
// tx).
func TestCharPatchErrorPrecedence(t *testing.T) {
	seed := TxBlob{Bytes: charEncode(t, charSeedTx())}
	errHead, errState := errors.New("head failed"), errors.New("state failed")
	errCanon, errPatch, errSchema := errors.New("unexpected token"), errors.New("path not found"), errors.New("schema says no")
	errID, errEncode, errPut := errors.New("no entropy"), errors.New("encode failed"), errors.New("write failed")
	type knobs struct {
		headErr, stateErr error
		noDoc             bool
		canonAt           int
		noPatcher         bool
		patchErr          error
		schemaErr, idErr  error
		encodeAt          int
		putErr            error
		amend             bool
	}
	for _, tc := range []struct {
		name     string
		knobs    knobs
		want     error
		wantText string
		wrapped  error
	}{
		{"head read fails", knobs{headErr: errHead, noDoc: true, canonAt: 1}, errHead, "head failed", nil},
		{"no document, bad patch", knobs{noDoc: true, canonAt: 1, noPatcher: true}, ErrDocNotFound, "document not found", nil},
		{"state read fails, bad patch", knobs{stateErr: errState, canonAt: 1}, errState, "state failed", nil},
		{"patch is not JSON, no patcher", knobs{canonAt: 1, noPatcher: true}, errCanon, "invalid JSON: unexpected token", ErrInvalidJSON},
		{"no patcher", knobs{noPatcher: true, schemaErr: errSchema}, ErrPatchUnsupported, "patch operations not supported", nil},
		{"patch does not apply", knobs{patchErr: errPatch, schemaErr: errSchema}, errPatch, "invalid patch: path not found", ErrInvalidPatch},
		{"schema violation", knobs{schemaErr: errSchema, idErr: errID}, errSchema, "schema says no", nil},
		{"id generator fails", knobs{idErr: errID, encodeAt: 1}, errID, "no entropy", nil},
		{"stream tx does not encode", knobs{encodeAt: 1, putErr: errPut}, errEncode, "encode failed", nil},
		{"patched document does not canonicalize", knobs{canonAt: 2, putErr: errPut}, errCanon, "unexpected token", nil},
		{"state tx does not encode", knobs{encodeAt: 2, putErr: errPut}, errEncode, "encode failed", nil},
		{"write fails", knobs{putErr: errPut}, errPut, "write failed", nil},
		{"amend: patched document does not canonicalize", knobs{amend: true, canonAt: 2, encodeAt: 1}, errCanon, "unexpected token", nil},
		{"amend: tx does not encode", knobs{amend: true, encodeAt: 1, putErr: errPut}, errEncode, "encode failed", nil},
	} {
		k := tc.knobs
		store := &charStore{head: charSeedHash, headErr: k.headErr, state: seed, stateErr: k.stateErr, putErr: k.putErr}
		if k.noDoc {
			store.head = ""
		}
		var patcher Patcher = realPatcher
		if k.noPatcher {
			patcher = nil
		} else if k.patchErr != nil {
			patcher = fakePatcher{err: k.patchErr}
		}
		mode := domain.HistoryModeAppend
		if k.amend {
			mode = domain.HistoryModeAmend
		}
		service := NewPatchService("repo", store, store, &charCanonAt{failAt: k.canonAt, err: errCanon}, &charEncoderAt{failAt: k.encodeAt, err: errEncode},
			realDecoder, patcher, realHasher, guardClock{}, fakeIDGen{id: "01H", err: k.idErr}, "", mode).
			WithSchemaValidator(&charSchema{err: k.schemaErr})
		result, err := service.Patch(context.Background(), "users", "u1", []byte(`[{"op":"replace","path":"/a","value":2}]`))
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText || result != (PutResult{}) {
			t.Errorf("%s: Patch = %+v, %v; want %q", tc.name, result, err, tc.wantText)
			continue
		}
		if tc.wrapped != nil {
			if !errors.Is(err, tc.wrapped) {
				t.Errorf("%s: %v must also be %v", tc.name, err, tc.wrapped)
			}
		} else if err != tc.want {
			t.Errorf("%s: the error must come back as it is, got %#v", tc.name, err)
		}
		wantWrites := 0
		if tc.want == errPut {
			wantWrites = 1
		}
		if len(store.written) != wantWrites {
			t.Errorf("%s: writes = %d, want %d", tc.name, len(store.written), wantWrites)
		}
	}

	// A patch application ended by its context is not an invalid patch.
	store := &charStore{head: charSeedHash, state: seed}
	service := NewPatchService("repo", store, store, realCanon, realEncoder, realDecoder, fakePatcher{err: context.DeadlineExceeded}, realHasher, guardClock{}, guardIDs{}, "", "")
	if _, err := service.Patch(context.Background(), "users", "u1", []byte(`[]`)); err != context.DeadlineExceeded {
		t.Fatalf("a patch ended by its context = %v", err)
	}
}

// TestCharDeleteWritesOneTombstone pins the TxWrite of a delete in both
// history modes, with the production codecs: a DELETE tx without payload,
// chained in append mode to the hash of the head tx it read, stored once
// for stream and state, and guarded by that same head in both modes. A
// delete reads the head tx itself (not the head hash, not the state), which
// is how it knows the document is not deleted already.
func TestCharDeleteWritesOneTombstone(t *testing.T) {
	repo := charAbs(t, "the-repo")
	seed := TxBlob{Path: charStreamU1 + "/tx/1_put.txpb", Bytes: charEncode(t, charSeedTx())}
	for _, tc := range []struct {
		mode       domain.HistoryMode
		wantParent string
		wantHash   string
	}{
		{domain.HistoryModeAppend, charSeedHash, "21e16701a1c91bcfd52c070e56a75b012eabb451e44a8cb1a52fb822e4d09e14"},
		{domain.HistoryModeAmend, "", "06b4c55666d410309dcc1cbc0bd0ff0531bda608f8f4c485b80fbdad42c7d428"},
	} {
		store := &charStore{stream: seed}
		service := NewDeleteService(repo, store, store, realEncoder, realDecoder, realHasher, guardClock{}, guardIDs{}, domain.StreamLayoutSharded, tc.mode)
		result, err := service.Delete(context.Background(), " users ", " u1 ")
		if err != nil || result != (PutResult{TxHash: tc.wantHash, TxID: "01HGUARD"}) {
			t.Fatalf("%s: Delete = %+v, %v", tc.mode, result, err)
		}
		if want := []string{"LoadHeadTx " + charStreamU1, "PutTx"}; !reflect.DeepEqual(store.calls, want) {
			t.Fatalf("%s: store calls = %q, want %q", tc.mode, store.calls, want)
		}
		tx := domain.Transaction{TxID: "01HGUARD", Timestamp: 1700000000000000000, Collection: "users", DocID: "u1", Op: domain.TxOpDelete, ParentHash: tc.wantParent}
		encoded := charEncode(t, tx)
		charEqualWrite(t, store.written[0], TxWrite{
			StreamPath: charStreamU1, TxBytes: encoded, TxHash: tc.wantHash, Tx: tx,
			ExpectedStreamHead: charSeedHash,
			StatePath:          charStateU1, StateTxBytes: encoded, StateTxHash: tc.wantHash, StateTx: tx,
		})
	}
}

// TestCharDeleteErrorPrecedence pins the error of a delete for every way
// it can fail, in order: the head tx cannot be read (the store's error as
// it is, ErrDocNotFound included), the head is empty (ErrDocNotFound), it
// does not decode (the decoder's error as it is), it is a tombstone
// (ErrDocDeleted), then the id generator, the encoder and the write.
func TestCharDeleteErrorPrecedence(t *testing.T) {
	seed := TxBlob{Bytes: charEncode(t, charSeedTx())}
	tombstone := TxBlob{Bytes: charEncode(t, domain.Transaction{TxID: "01HDEL", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpDelete})}
	errRead, errDecode := errors.New("read failed"), errors.New("decode failed")
	errID, errEncode, errPut := errors.New("no entropy"), errors.New("encode failed"), errors.New("write failed")
	wrappedMissing := fmt.Errorf("stream: %w", ErrDocNotFound)
	for _, tc := range []struct {
		name      string
		stream    TxBlob
		streamErr error
		decodeErr error
		idErr     error
		encodeAt  int
		putErr    error
		want      error
	}{
		{name: "head read fails", streamErr: errRead, decodeErr: errDecode, want: errRead},
		{name: "store says not found", streamErr: wrappedMissing, want: wrappedMissing},
		{name: "empty head", stream: TxBlob{Path: "tx/1_put.txpb"}, decodeErr: errDecode, want: ErrDocNotFound},
		{name: "head does not decode", stream: seed, decodeErr: errDecode, idErr: errID, want: errDecode},
		{name: "already deleted", stream: tombstone, idErr: errID, want: ErrDocDeleted},
		{name: "id generator fails", stream: seed, idErr: errID, encodeAt: 1, want: errID},
		{name: "tx does not encode", stream: seed, encodeAt: 1, putErr: errPut, want: errEncode},
		{name: "write fails", stream: seed, putErr: errPut, want: errPut},
	} {
		store := &charStore{stream: tc.stream, streamErr: tc.streamErr, putErr: tc.putErr}
		var decoder Decoder = realDecoder
		if tc.decodeErr != nil {
			decoder = fakeDecoder{err: tc.decodeErr}
		}
		service := NewDeleteService("repo", store, store, &charEncoderAt{failAt: tc.encodeAt, err: errEncode}, decoder, realHasher, guardClock{}, fakeIDGen{id: "01H", err: tc.idErr}, "", "")
		result, err := service.Delete(context.Background(), "users", "u1")
		if err != tc.want || result != (PutResult{}) {
			t.Errorf("%s: Delete = %+v, %v; want %v", tc.name, result, err, tc.want)
		}
		wantWrites := 0
		if tc.want == errPut {
			wantWrites = 1
		}
		if len(store.written) != wantWrites {
			t.Errorf("%s: writes = %d, want %d", tc.name, len(store.written), wantWrites)
		}
	}
}

// charRevertStream writes a PUT of {"n":0} and two PATCH txs (n=1, then
// n=2), and returns the store, the writer and the three hashes, oldest
// first. It fails the test t when a transaction does not encode.
func charRevertStream(t *testing.T) (*memStore, *streamWriter, []string) {
	t.Helper()
	store := newMemStore()
	w := newStreamWriter(t, store, "doc")
	_, h1 := w.put(`{"n":0}`)
	_, h2 := w.patch(`[{"op":"replace","path":"/n","value":1}]`)
	_, h3 := w.patch(`[{"op":"replace","path":"/n","value":2}]`)
	return store, w, []string{h1, h2, h3}
}

// TestCharRevertWritesANewPut pins what a revert to a live version does: it
// does not rewind the stream, it writes a new PUT on top of the current
// head with the document as it was at the target (a patch target is
// replayed up to it), also when the target is the head itself. The target
// may be named by tx hash or by tx id, with surrounding spaces. Reading
// lazily (a store that walks) or fully gives the same tx.
func TestCharRevertWritesANewPut(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    func(hashes []string) RevertOptions
		wantDoc string
	}{
		{"root by hash", func(h []string) RevertOptions { return RevertOptions{TxHash: h[0]} }, `{"n":0}`},
		{"patch by hash", func(h []string) RevertOptions { return RevertOptions{TxHash: "  " + h[1] + "\n"} }, `{"n":1}`},
		{"patch by id", func([]string) RevertOptions { return RevertOptions{TxID: " 01TX0000000000000000000002 "} }, `{"n":1}`},
		{"the head itself", func(h []string) RevertOptions { return RevertOptions{TxHash: h[2]} }, `{"n":2}`},
	} {
		for _, lazy := range []bool{true, false} {
			store, w, hashes := charRevertStream(t)
			var reader ReadStore = store
			if !lazy {
				reader = plainStore{store}
			}
			result, err := newRevert(reader, store).Revert(context.Background(), "users", "doc", tc.opts(hashes))
			if err != nil {
				t.Fatalf("%s (lazy=%v): Revert: %v", tc.name, lazy, err)
			}
			want := domain.Transaction{TxID: "01NEW000000000000000000001", Timestamp: 1_800_000_000_000_001_000, Collection: "users", DocID: "doc",
				Op: domain.TxOpPut, Snapshot: []byte(tc.wantDoc), ParentHash: hashes[2]}
			if got := revertedSnapshot(t, store, w.stream); !reflect.DeepEqual(got, want) {
				t.Errorf("%s (lazy=%v): new head = %+v, want %+v", tc.name, lazy, got, want)
			}
			wantResult := PutResult{CommitHash: "c", TxHash: realHasher.SumHex(charEncode(t, want)), TxID: "01NEW000000000000000000001"}
			if result != wantResult {
				t.Errorf("%s (lazy=%v): result = %+v, want %+v", tc.name, lazy, result, wantResult)
			}
			if len(store.streams[w.stream].files) != 4 {
				t.Errorf("%s (lazy=%v): the stream holds %d txs, want the 3 old ones and the new one", tc.name, lazy, len(store.streams[w.stream].files))
			}
		}
	}
}

// TestCharRevertErrors pins the error of every revert that cannot be done,
// for a store that walks and for one that does not: a document that does
// not exist, a reference that names no tx of the stream, a tx id carried by
// two txs, a tombstone target when the document is deleted already, and a
// target whose history cannot be replayed.
func TestCharRevertErrors(t *testing.T) {
	ctx := context.Background()
	for _, lazy := range []bool{true, false} {
		reader := func(store *memStore) ReadStore {
			if lazy {
				return store
			}
			return plainStore{store}
		}

		empty := newMemStore()
		if _, err := newRevert(reader(empty), empty).Revert(ctx, "users", "doc", RevertOptions{TxID: "01TX"}); err != ErrDocNotFound {
			t.Errorf("lazy=%v: revert of a missing document = %v", lazy, err)
		}

		store, _, _ := charRevertStream(t)
		for _, opts := range []RevertOptions{{TxHash: "0000"}, {TxID: "01TX9999999999999999999999"}} {
			if _, err := newRevert(reader(store), store).Revert(ctx, "users", "doc", opts); err != ErrTxNotFound {
				t.Errorf("lazy=%v: revert to %+v = %v, want ErrTxNotFound", lazy, opts, err)
			}
		}

		twins, w, _ := charRevertStream(t)
		w.seq = 1 // the next tx reuses the id of the second
		w.patch(`[{"op":"replace","path":"/n","value":3}]`)
		if _, err := newRevert(reader(twins), twins).Revert(ctx, "users", "doc", RevertOptions{TxID: "01TX0000000000000000000002"}); err != ErrTxReferenceAmbiguous {
			t.Errorf("lazy=%v: revert to a repeated tx id = %v, want ErrTxReferenceAmbiguous", lazy, err)
		}

		deleted, w, _ := charRevertStream(t)
		_, tombstone := w.del()
		if _, err := newRevert(reader(deleted), deleted).Revert(ctx, "users", "doc", RevertOptions{TxHash: tombstone}); err != ErrDocDeleted {
			t.Errorf("lazy=%v: revert of a deleted document to its tombstone = %v, want ErrDocDeleted", lazy, err)
		}

		baseless := newMemStore()
		bw := newStreamWriter(t, baseless, "doc")
		_, orphanPatch := bw.patch(`[{"op":"add","path":"/n","value":1}]`)
		_, err := newRevert(reader(baseless), baseless).Revert(ctx, "users", "doc", RevertOptions{TxHash: orphanPatch})
		if !errors.Is(err, ErrPatchUnsupported) || err.Error() != "patch operations not supported: patch without base document (tx "+orphanPatch+")" {
			t.Errorf("lazy=%v: revert to a patch without base = %v", lazy, err)
		}
	}
}

// TestCharRevertFallsBackToTheFullStream pins the two ways a revert leaves
// the lazy walk for the full read, and what the full read then reports. A
// walk that cannot link the chain (a parent it never visits) is not an
// error: the full stream resolves the target. When the full read fails, the
// store's error or the structural error of the chain comes back as it is.
func TestCharRevertFallsBackToTheFullStream(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	w := newStreamWriter(t, store, "doc")
	w.put(`{"n":0}`)
	hidden, target := w.patch(`[{"op":"replace","path":"/n","value":1}]`)
	w.patch(`[{"op":"replace","path":"/n","value":2}]`)
	store.hide = map[string]bool{hidden: true}
	if _, err := newRevert(store, store).Revert(ctx, "users", "doc", RevertOptions{TxHash: target}); err != nil {
		t.Fatalf("Revert over a walk that cannot link: %v", err)
	}
	if tx := revertedSnapshot(t, store, w.stream); string(tx.Snapshot) != `{"n":1}` || store.fullLoads != 1 {
		t.Fatalf("reverted to %s after %d full load(s), want {\"n\":1} after 1", tx.Snapshot, store.fullLoads)
	}

	seedBytes := charEncode(t, charSeedTx())
	child := charEncode(t, domain.Transaction{TxID: "01HCHILD", Timestamp: 2, Collection: "users", DocID: "u1", Op: domain.TxOpPatch, Patch: []byte(`[]`), ParentHash: "feed"})
	childHash := realHasher.SumHex(child)
	errHead, errTxs := errors.New("head failed"), errors.New("txs failed")
	for _, tc := range []struct {
		name     string
		store    charStore
		opts     RevertOptions
		want     error
		wantText string
	}{
		{"head read fails", charStore{headErr: errHead}, RevertOptions{TxID: "01HSEED"}, errHead, "head failed"},
		{"stream read fails", charStore{head: charSeedHash, txsErr: errTxs}, RevertOptions{TxID: "01HSEED"}, errTxs, "txs failed"},
		{"two files with the same tx", charStore{head: charSeedHash, txs: []TxBlob{{Path: "tx/1.txpb", Bytes: seedBytes}, {Path: "tx/copy.txpb", Bytes: seedBytes}}},
			RevertOptions{TxID: "01HSEED"}, chain.ErrDuplicateHash, "duplicate tx hash " + charSeedHash},
		{"target whose parent is missing", charStore{head: childHash, txs: []TxBlob{{Path: "tx/2.txpb", Bytes: child}}},
			RevertOptions{TxHash: childHash}, chain.ErrMissingTx, "missing tx feed"},
	} {
		plain := tc.store
		result, err := NewRevertService("repo", &plain, &plain, realCanon, realEncoder, realDecoder, realPatcher, realHasher, guardClock{}, guardIDs{}, "", "").
			Revert(ctx, "users", "u1", tc.opts)
		if !errors.Is(err, tc.want) || err.Error() != tc.wantText || result != (PutResult{}) || len(plain.written) != 0 {
			t.Errorf("%s: Revert = %+v, %v; want %q", tc.name, result, err, tc.wantText)
		}
	}
}
