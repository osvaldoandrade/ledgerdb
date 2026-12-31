package remote

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// headOf returns the blob of tx at path, as the fake codecs encode it.
func headOf(path string, tx domain.Transaction) chain.TxBlob {
	return chain.TxBlob{Path: path, Bytes: fakeTx(tx)}
}

// TestTakeIsTheConflictRule is the table of the rule of a replay: a change
// the tip already holds is skipped, a change to a unit origin did not touch
// is taken, and anything else is a conflict, recorded once per unit and
// named after the head transaction of the first side that has one (the
// commit's, its parent's, then the tip's; the state entry before the
// stream), a path outside the document layout by its path alone.
func TestTakeIsTheConflictRule(t *testing.T) {
	t.Parallel()
	doc := Unit{Key: "users/DOC_a"}
	state, stream := "state/users/DOC_a", "documents/users/DOC_a"
	alice := domain.Transaction{TxID: "t1", Timestamp: 1, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte("{}")}
	bob := domain.Transaction{TxID: "t2", Timestamp: 2, Collection: "users", DocID: "bob", Op: domain.TxOpPut, Snapshot: []byte("{}")}
	cases := []struct {
		name     string
		changes  []Change
		heads    map[Side]map[string]chain.TxBlob
		headErr  map[string]error
		wantTake []Unit
		want     []domain.SyncConflict
	}{
		{
			name:    "the tip already holds the change: skipped, no conflict",
			changes: []Change{{Unit: doc, Applied: true}},
		},
		{
			name:    "a change that changes nothing reads as held too",
			changes: []Change{{Unit: doc, Applied: true, Untouched: true}},
		},
		{
			name:     "origin did not touch the unit: taken",
			changes:  []Change{{Unit: doc, Untouched: true}},
			wantTake: []Unit{doc},
		},
		{
			name:    "both sides changed it: a conflict, named after the commit's state head",
			changes: []Change{{Unit: doc}},
			heads: map[Side]map[string]chain.TxBlob{
				Commit: {state: headOf(state+"/tx/current.txpb", alice), stream: headOf(stream+"/tx/1_put.txpb", bob)},
				Tip:    {state: headOf(state+"/tx/current.txpb", bob)},
			},
			want: []domain.SyncConflict{{Collection: "users", DocID: "alice", Stream: "users/DOC_a"}},
		},
		{
			name:    "the stream head names it when the state entry is missing",
			changes: []Change{{Unit: doc}},
			heads:   map[Side]map[string]chain.TxBlob{Commit: {stream: headOf(stream+"/tx/1_put.txpb", bob)}},
			want:    []domain.SyncConflict{{Collection: "users", DocID: "bob", Stream: "users/DOC_a"}},
		},
		{
			name:    "the parent's head names it when the commit removed the document",
			changes: []Change{{Unit: doc}},
			heads: map[Side]map[string]chain.TxBlob{
				Parent: {state: headOf(state+"/tx/current.txpb", alice)},
				Tip:    {state: headOf(state+"/tx/current.txpb", bob)},
			},
			want: []domain.SyncConflict{{Collection: "users", DocID: "alice", Stream: "users/DOC_a"}},
		},
		{
			name:    "the tip's head names it last",
			changes: []Change{{Unit: doc}},
			heads:   map[Side]map[string]chain.TxBlob{Tip: {stream: headOf(stream+"/tx/2_put.txpb", bob)}},
			want:    []domain.SyncConflict{{Collection: "users", DocID: "bob", Stream: "users/DOC_a"}},
		},
		{
			name:    "a head that does not decode, or does not read, counts as none",
			changes: []Change{{Unit: doc}},
			heads: map[Side]map[string]chain.TxBlob{
				Commit: {state: {Path: state + "/tx/current.txpb", Bytes: []byte("garbage")}},
				Tip:    {stream: headOf(stream+"/tx/2_put.txpb", bob)},
			},
			headErr: map[string]error{state: nil},
			want:    []domain.SyncConflict{{Collection: "users", DocID: "bob", Stream: "users/DOC_a"}},
		},
		{
			name:    "no head anywhere: the conflict has its stream alone",
			changes: []Change{{Unit: doc}},
			want:    []domain.SyncConflict{{Stream: "users/DOC_a"}},
		},
		{
			name:    "a path outside the layout is named by its path, and no head is read",
			changes: []Change{{Unit: Unit{Key: "NOTES.txt", Foreign: true}}},
			headErr: map[string]error{"state/NOTES.txt": errors.New("read"), "documents/NOTES.txt": errors.New("read")},
			want:    []domain.SyncConflict{{Stream: "NOTES.txt"}},
		},
		{
			name: "a unit several commits touch conflicts once; the others keep their order",
			changes: []Change{
				{Unit: doc},
				{Unit: Unit{Key: "users/DOC_b"}, Untouched: true},
				{Unit: doc},
				{Unit: Unit{Key: "NOTES.txt", Foreign: true}},
				{Unit: doc, Applied: true},
			},
			wantTake: []Unit{{Key: "users/DOC_b"}},
			want:     []domain.SyncConflict{{Stream: "users/DOC_a"}, {Stream: "NOTES.txt"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			in := &fakeIntegration{local: "local", relation: Diverged, changes: tc.changes, heads: tc.heads, headErr: tc.headErr, saved: "refs/ledgerdb/conflicts/x"}
			var result domain.SyncResult
			_, err := newTestService(&fakeRepo{}, "").integrate(context.Background(), in, "remote", domain.ConflictTheirs, &result)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(in.taken, tc.wantTake) {
				t.Errorf("taken = %v, want %v", in.taken, tc.wantTake)
			}
			if !reflect.DeepEqual(result.Conflicts, tc.want) {
				t.Errorf("conflicts = %+v, want %+v", result.Conflicts, tc.want)
			}
		})
	}
}

// TestSettleAppliesThePolicy is the table of the three policies over one
// replay with two conflicts, a document and a path outside the layout: fail
// stops with a *domain.SyncConflictError and leaves main where it is,
// theirs writes nothing, ours re-applies each local version in the order
// the conflicts were met; in every case the local tip is saved first and
// the result records what was done up to the failure.
func TestSettleAppliesThePolicy(t *testing.T) {
	t.Parallel()
	const ref = "refs/ledgerdb/conflicts/20260101T000000.000000000Z"
	doc, notes := Unit{Key: "users/DOC_a"}, Unit{Key: "NOTES.txt", Foreign: true}
	local := domain.Transaction{TxID: "l1", Timestamp: 5, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"local"}`)}
	theirs := domain.Transaction{TxID: "r1", Timestamp: 7, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"remote"}`)}
	conflictsOf := []domain.SyncConflict{{Collection: "users", DocID: "alice", Stream: "users/DOC_a"}, {Stream: "NOTES.txt"}}
	broken := errors.New("disk full")
	cases := []struct {
		name    string
		policy  domain.ConflictPolicy
		mode    domain.HistoryMode
		saveErr error
		keepErr error
		want    domain.SyncResult
		wantLog []string
		wantErr error // matched with errors.Is; nil for none
		wantIn  *domain.SyncConflictError
	}{
		{
			name:    "fail: the conflict is the error, the tip is saved and main stays",
			policy:  domain.ConflictFail,
			want:    domain.SyncResult{LocalHead: "local", Replayed: 1, Conflicts: conflictsOf, ConflictsRef: ref},
			wantLog: []string{"replay", "save"},
			wantErr: domain.ErrSyncConflict,
			wantIn:  &domain.SyncConflictError{Conflicts: conflictsOf, Ref: ref, LocalHead: "local", RemoteHead: "remote"},
		},
		{
			name:    "fail in the amend mode says so",
			policy:  domain.ConflictFail,
			mode:    domain.HistoryModeAmend,
			want:    domain.SyncResult{LocalHead: "local", Replayed: 1, Conflicts: conflictsOf, ConflictsRef: ref},
			wantLog: []string{"replay", "save"},
			wantErr: domain.ErrSyncConflict,
			wantIn:  &domain.SyncConflictError{Conflicts: conflictsOf, Ref: ref, LocalHead: "local", RemoteHead: "remote", AmendMode: true},
		},
		{
			name:    "theirs: nothing is written, main moves to what was replayed",
			policy:  domain.ConflictTheirs,
			want:    domain.SyncResult{LocalHead: "replayed", Replayed: 1, Conflicts: conflictsOf, ConflictsRef: ref, Resolution: domain.ConflictTheirs},
			wantLog: []string{"replay", "save", "move"},
		},
		{
			name:    "ours: each local version is written on the tip, in the order met",
			policy:  domain.ConflictOurs,
			want:    domain.SyncResult{LocalHead: "replayed", Replayed: 1, Conflicts: conflictsOf, ConflictsRef: ref, Resolution: domain.ConflictOurs},
			wantLog: []string{"replay", "save", "write documents/users/DOC_a", "keep NOTES.txt", "move"},
		},
		{
			name:    "the ref cannot be saved: nothing is resolved and main stays",
			policy:  domain.ConflictOurs,
			saveErr: broken,
			want:    domain.SyncResult{LocalHead: "local", Replayed: 1, Conflicts: conflictsOf},
			wantLog: []string{"replay", "save"},
			wantErr: broken,
		},
		{
			name:    "a resolution fails: the result says what was decided, main stays",
			policy:  domain.ConflictOurs,
			keepErr: broken,
			want:    domain.SyncResult{LocalHead: "local", Replayed: 1, Conflicts: conflictsOf, ConflictsRef: ref, Resolution: domain.ConflictOurs},
			wantLog: []string{"replay", "save", "write documents/users/DOC_a", "keep NOTES.txt"},
			wantErr: broken,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			in := &fakeIntegration{
				local: "local", relation: Diverged, moved: "replayed", saved: ref, saveErr: tc.saveErr, keepErr: tc.keepErr,
				changes: []Change{{Unit: doc}, {Unit: Unit{Key: "users/DOC_b"}, Untouched: true}, {Unit: notes}},
				heads: map[Side]map[string]chain.TxBlob{
					Commit: {"state/users/DOC_a": headOf("state/users/DOC_a/tx/current.txpb", local)},
					Local:  {"state/users/DOC_a": headOf("state/users/DOC_a/tx/current.txpb", local)},
					Tip: {"state/users/DOC_a": headOf("state/users/DOC_a/tx/current.txpb", theirs),
						"documents/users/DOC_a": headOf("documents/users/DOC_a/tx/7_put.txpb", theirs)},
				},
			}
			var result domain.SyncResult
			push, err := newTestService(&fakeRepo{}, tc.mode).integrate(context.Background(), in, "remote", tc.policy, &result)
			if !reflect.DeepEqual(result, tc.want) {
				t.Errorf("result = %+v\n     want %+v", result, tc.want)
			}
			if !slices.Equal(in.log, tc.wantLog) {
				t.Errorf("calls = %q\n   want %q", in.log, tc.wantLog)
			}
			if (tc.wantErr == nil) != (err == nil) || !errors.Is(err, tc.wantErr) {
				t.Errorf("error = %v, want one matching %v", err, tc.wantErr)
			}
			if (err == nil) != (push == "replayed") {
				t.Errorf("push = %q with error %v; the replayed tip is pushed exactly when the integration succeeded", push, err)
			}
			var conflict *domain.SyncConflictError
			if errors.As(err, &conflict) != (tc.wantIn != nil) || (conflict != nil && !reflect.DeepEqual(conflict, tc.wantIn)) {
				t.Errorf("conflict error = %+v, want %+v", conflict, tc.wantIn)
			}
		})
	}
}

// TestKeepDocBuildsTheNextTransaction is the table of the "ours" resolution
// of one document: the transaction it writes on top of origin's head. It is
// the next transaction of the stream as every write builds it
// (domain.NextTx): a new id from the generator of the process, the clock's
// time, pushed past both heads when the clocks disagree, origin's head as
// its parent in the append mode and none in the amend mode; it carries the
// local final state, a delete included, and the schema version the local
// state was validated against (which the adapter's own copy of this rule
// dropped, leaving the sidecar an empty schema version for every resolved
// document).
func TestKeepDocBuildsTheNextTransaction(t *testing.T) {
	t.Parallel()
	const key = "users/DOC_a"
	const state, stream = "state/" + key, "documents/" + key
	now := fakeNow.UnixNano()
	local := domain.Transaction{TxID: "l9", Timestamp: now - 10, Collection: "users", DocID: "alice", Op: domain.TxOpPut,
		Snapshot: []byte(`{"v":"local"}`), ParentHash: "h(local-parent)", SchemaVersion: "v3"}
	localDelete := domain.Transaction{TxID: "l9", Timestamp: now - 10, Collection: "users", DocID: "alice", Op: domain.TxOpDelete, SchemaVersion: "v3"}
	localPatch := domain.Transaction{TxID: "l9", Timestamp: now - 10, Collection: "users", DocID: "alice", Op: domain.TxOpPatch, Patch: []byte(`[]`)}
	theirs := domain.Transaction{TxID: "r7", Timestamp: now - 20, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"remote"}`)}
	theirsAhead := theirs
	theirsAhead.Timestamp = now + 500
	theirsHash := fakeHash(fakeTx(theirs))
	idsFail, encodeFail, readFail := errors.New("no entropy"), errors.New("cannot encode"), errors.New("read tree: gone")

	want := func(tx domain.Transaction, mode domain.HistoryMode) *chain.TxWrite {
		data := fakeTx(tx)
		return &chain.TxWrite{StreamPath: stream, TxBytes: data, TxHash: fakeHash(data), Tx: tx, HistoryMode: mode, StatePath: state, StateTxBytes: data}
	}
	next := domain.Transaction{TxID: "id-1", Timestamp: now, Collection: "users", DocID: "alice", Op: domain.TxOpPut,
		Snapshot: []byte(`{"v":"local"}`), ParentHash: theirsHash, SchemaVersion: "v3"}
	with := func(change func(*domain.Transaction)) domain.Transaction {
		tx := next
		change(&tx)
		return tx
	}

	cases := []struct {
		name      string
		mode      domain.HistoryMode
		local     map[string]chain.TxBlob // the heads of local main
		tip       map[string]chain.TxBlob // the heads of the tip
		headErr   map[string]error
		idsErr    error
		encodeErr error
		want      *chain.TxWrite // nil: nothing is written
		wantErr   string         // the whole text; "" for none
		wantIs    error
	}{
		{
			name:  "append: chained to origin's head, with the local snapshot and schema version",
			local: map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			tip:   map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs), state: headOf(state+"/tx/current.txpb", theirs)},
			want:  want(next, domain.HistoryModeAppend),
		},
		{
			name:  "amend: no parent",
			mode:  domain.HistoryModeAmend,
			local: map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			tip:   map[string]chain.TxBlob{stream: headOf(stream+"/tx/current.txpb", theirs), state: headOf(state+"/tx/current.txpb", theirs)},
			want:  want(with(func(tx *domain.Transaction) { tx.ParentHash = "" }), domain.HistoryModeAmend),
		},
		{
			name:  "origin's head is later than the clock: the transaction is one nanosecond later still",
			local: map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			tip:   map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirsAhead)},
			want: want(with(func(tx *domain.Transaction) {
				tx.Timestamp = now + 501
				tx.ParentHash = fakeHash(fakeTx(theirsAhead))
			}), domain.HistoryModeAppend),
		},
		{
			name:  "the local side deleted the document: a delete without snapshot",
			local: map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", localDelete)},
			tip:   map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs), state: headOf(state+"/tx/current.txpb", theirs)},
			want:  want(with(func(tx *domain.Transaction) { tx.Op, tx.Snapshot = domain.TxOpDelete, nil }), domain.HistoryModeAppend),
		},
		{
			name:  "origin has no such stream: the transaction starts one",
			local: map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			want:  want(with(func(tx *domain.Transaction) { tx.ParentHash = "" }), domain.HistoryModeAppend),
		},
		{
			name:  "the local state is read from the stream head when there is no state entry",
			local: map[string]chain.TxBlob{stream: headOf(stream+"/tx/9_put.txpb", local)},
			tip:   map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs)},
			want:  want(next, domain.HistoryModeAppend),
		},
		{
			name:  "the tip already holds the same document: nothing is written",
			local: map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			tip: map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs),
				state: headOf(state+"/tx/current.txpb", with(func(tx *domain.Transaction) { tx.TxID, tx.SchemaVersion = "r8", "" }))},
		},
		{
			name:    "local main does not hold the document",
			tip:     map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs)},
			wantErr: "keep local version of users/DOC_a: local stream is missing",
		},
		{
			name:    "the local state needs patches replayed",
			local:   map[string]chain.TxBlob{stream: headOf(stream+"/tx/9_patch.txpb", localPatch)},
			wantErr: "keep local version of users/DOC_a: document state cannot be materialized without replaying patches: users/alice",
			wantIs:  errStateUnavailable,
		},
		{
			name:    "the local head does not decode",
			local:   map[string]chain.TxBlob{state: {Path: state + "/tx/current.txpb", Bytes: []byte("garbage")}},
			wantErr: "keep local version of users/DOC_a: decode state/users/DOC_a/tx/current.txpb: not a fake transaction",
		},
		{
			name:    "origin's head does not read",
			local:   map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			headErr: map[string]error{stream: readFail},
			wantErr: "keep local version of users/DOC_a: read tree: gone",
			wantIs:  readFail,
		},
		{
			name:    "the id generator fails: its error, as it is",
			local:   map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			idsErr:  idsFail,
			wantErr: "no entropy",
			wantIs:  idsFail,
		},
		{
			name:      "the encoder fails: its error, as it is",
			local:     map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)},
			encodeErr: encodeFail,
			wantErr:   "cannot encode",
			wantIs:    encodeFail,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			in := &fakeIntegration{heads: map[Side]map[string]chain.TxBlob{Local: tc.local, Tip: tc.tip}, headErr: tc.headErr}
			codec := fakeCodec{encodeErr: tc.encodeErr}
			s := NewService(Ports{Repo: &fakeRepo{}, Encoder: codec, Decoder: codec, Clock: fakes.Clock{At: fakeNow}, IDs: &fakes.SeqIDs{Format: fakeIDFormat, Err: tc.idsErr}}, tc.mode)
			err := s.keepDoc(context.Background(), in, key)
			if (err == nil) != (tc.wantErr == "") || (err != nil && err.Error() != tc.wantErr) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Errorf("error %v does not match %v", err, tc.wantIs)
			}
			switch {
			case tc.want == nil && len(in.writes) != 0:
				t.Errorf("wrote %+v, want nothing", in.writes)
			case tc.want != nil && (len(in.writes) != 1 || !reflect.DeepEqual(in.writes[0], *tc.want)):
				t.Errorf("wrote %+v\n want %+v", in.writes, *tc.want)
			}
		})
	}
}

// TestKeepDocStopsOnATipItCannotRead checks the "ours" resolution of a
// document whose final state on the tip cannot be read, where the local
// one can: the state entry of the tip does not read, or does not decode.
// The resolution fails with that error, worded as the failures of the local
// side are, and writes nothing; a whole sync under the policy ours then
// fails with it too, the local tip saved and main where it was. Before, the
// error was dropped and the resolution written over a document nobody had
// read.
//
// A tip whose state only cannot be compared (no state entry, and a stream
// head that is a patch) is no such failure: the resolution is written, as
// on a tip that differs, which is what it always did.
func TestKeepDocStopsOnATipItCannotRead(t *testing.T) {
	t.Parallel()
	const key = "users/DOC_a"
	const state, stream = "state/" + key, "documents/" + key
	const ref = "refs/ledgerdb/conflicts/20260101T000000.000000000Z"
	now := fakeNow.UnixNano()
	local := domain.Transaction{TxID: "l9", Timestamp: now - 10, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"local"}`)}
	theirs := domain.Transaction{TxID: "r7", Timestamp: now - 20, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"remote"}`)}
	theirsPatch := domain.Transaction{TxID: "r8", Timestamp: now - 20, Collection: "users", DocID: "alice", Op: domain.TxOpPatch, Patch: []byte(`[]`)}
	readFail := errors.New("read tree: gone")
	localHeads := map[string]chain.TxBlob{state: headOf(state+"/tx/current.txpb", local)}

	cases := []struct {
		name    string
		tip     map[string]chain.TxBlob
		tipErr  map[string]error
		wantErr string // the whole text; "" when the resolution is written
		wantIs  error
	}{
		{
			name:    "the state entry of the tip does not read",
			tip:     map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs)},
			tipErr:  map[string]error{state: readFail},
			wantErr: "keep local version of users/DOC_a: read tree: gone",
			wantIs:  readFail,
		},
		{
			name:    "the state entry of the tip does not decode",
			tip:     map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_put.txpb", theirs), state: {Path: state + "/tx/current.txpb", Bytes: []byte("garbage")}},
			wantErr: "keep local version of users/DOC_a: decode state/users/DOC_a/tx/current.txpb: not a fake transaction",
		},
		{
			name: "the state of the tip needs patches replayed: written on, as a tip that differs",
			tip:  map[string]chain.TxBlob{stream: headOf(stream+"/tx/1_patch.txpb", theirsPatch)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			script := fakeIntegration{
				local: "local", relation: Diverged, moved: "replayed", saved: ref,
				changes: []Change{{Unit: Unit{Key: key}}},
				heads:   map[Side]map[string]chain.TxBlob{Commit: localHeads, Local: localHeads, Tip: tc.tip},
				tipErr:  tc.tipErr,
			}

			in := script
			err := newTestService(&fakeRepo{}, "").keepDoc(context.Background(), &in, key)
			if (err == nil) != (tc.wantErr == "") || (err != nil && err.Error() != tc.wantErr) {
				t.Fatalf("keepDoc: error = %v, want %q", err, tc.wantErr)
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Errorf("keepDoc: error %v does not match %v", err, tc.wantIs)
			}
			if wrote := len(in.writes) == 1; wrote != (tc.wantErr == "") {
				t.Errorf("keepDoc wrote %+v; the resolution is written exactly when the tip was read", in.writes)
			}

			// The same through a whole integration under the policy ours.
			in = script
			var result domain.SyncResult
			push, err := newTestService(&fakeRepo{}, "").integrate(context.Background(), &in, "remote", domain.ConflictOurs, &result)
			wantLog, wantHead := []string{"replay", "save", "write " + stream, "move"}, "replayed"
			if tc.wantErr != "" {
				wantLog, wantHead = []string{"replay", "save"}, "local"
			}
			if (err == nil) != (tc.wantErr == "") || (err != nil && err.Error() != tc.wantErr) {
				t.Errorf("integrate: error = %v, want %q", err, tc.wantErr)
			}
			if !slices.Equal(in.log, wantLog) || result.LocalHead != wantHead || result.ConflictsRef != ref || (err == nil) != (push == "replayed") {
				t.Errorf("integrate: calls %q, main %q, conflicts ref %q, push %q; want calls %q and main %q, the local tip saved", in.log, result.LocalHead, result.ConflictsRef, push, wantLog, wantHead)
			}
		})
	}
}

// TestLaterThan pins the time of a resolution: the clock's, unless a head is
// not before it, and then one nanosecond past the latest of them.
func TestLaterThan(t *testing.T) {
	t.Parallel()
	now := time.Unix(0, 1000)
	for _, tc := range []struct {
		previous []int64
		want     int64
	}{
		{nil, 1000},
		{[]int64{0, 0}, 1000},
		{[]int64{999, 500}, 1000},
		{[]int64{1000}, 1001},
		{[]int64{1500, 1200}, 1501},
		{[]int64{1200, 1500}, 1501},
	} {
		if got := laterThan(now, tc.previous...).UnixNano(); got != tc.want {
			t.Errorf("laterThan(1000, %v) = %d, want %d", tc.previous, got, tc.want)
		}
	}
}

// TestIntegrateStopsOnTheErrorsOfTheMechanics checks that the errors of the
// relation, of the replay and of the move of main end the integration as
// they are, with nothing pushed: histories no replay can integrate
// (matching domain.ErrSyncConflict), and a main a local writer moved, which
// Sync answers with another pass.
func TestIntegrateStopsOnTheErrorsOfTheMechanics(t *testing.T) {
	t.Parallel()
	merge := errors.Join(domain.ErrSyncConflict, errors.New("local history contains merge commits"))
	for name, in := range map[string]*fakeIntegration{
		"relate":  {local: "local", relateErr: merge},
		"replay":  {local: "local", relation: Diverged, replayErr: merge},
		"move":    {local: "local", relation: Diverged, moveErr: errMoved},
		"forward": {local: "local", relation: Behind, moveErr: errMoved},
	} {
		var result domain.SyncResult
		push, err := newTestService(&fakeRepo{}, "").integrate(context.Background(), in, "remote", domain.ConflictFail, &result)
		if err == nil || push != "" || result.LocalHead != "local" || result.FastForwarded {
			t.Errorf("%s: integrate = %q, %v with %+v; want the error, nothing to push and main where it was", name, push, err, result)
		}
		if want := in.relateErr; want != nil && err != want {
			t.Errorf("%s: error = %v, want %v itself", name, err, want)
		}
	}
}

// TestIntegrateKeepsWhatMovedWhenItsFlushFailed checks the one error of the
// mechanics that comes with a result: main moved, or the conflicts ref was
// made, and only the flush that makes it durable failed
// (domain.ErrDurabilityUnknown). The integration records what moved (the
// new main, the fast-forward, the ref) and returns the error, with nothing
// to push: a sync that reported main where it was would be answered by
// running it again on a main that is no longer there. The result used to be
// dropped with the error.
func TestIntegrateKeepsWhatMovedWhenItsFlushFailed(t *testing.T) {
	t.Parallel()
	unknown := fmt.Errorf("update main ref: %w: flush refs/heads: device error", domain.ErrDurabilityUnknown)
	conflict := Change{Unit: Unit{Key: "users/DOC_a"}}
	for name, tc := range map[string]struct {
		in     *fakeIntegration
		policy domain.ConflictPolicy
		want   domain.SyncResult
	}{
		"a fast-forward": {
			in:   &fakeIntegration{local: "local", relation: Behind, moved: "tip", moveErr: unknown},
			want: domain.SyncResult{LocalHead: "tip", FastForwarded: true},
		},
		"a replay": {
			in:   &fakeIntegration{local: "local", relation: Diverged, changes: []Change{{Untouched: true}}, moved: "replayed", moveErr: unknown},
			want: domain.SyncResult{LocalHead: "replayed", Replayed: 1},
		},
		"the conflicts ref": {
			in:     &fakeIntegration{local: "local", relation: Diverged, changes: []Change{conflict}, saved: "refs/ledgerdb/conflicts/1", saveErr: unknown},
			policy: domain.ConflictTheirs,
			want:   domain.SyncResult{LocalHead: "local", ConflictsRef: "refs/ledgerdb/conflicts/1"},
		},
	} {
		var result domain.SyncResult
		push, err := newTestService(&fakeRepo{}, "").integrate(context.Background(), tc.in, "remote", tc.policy, &result)
		if !errors.Is(err, domain.ErrDurabilityUnknown) || err != unknown || push != "" {
			t.Errorf("%s: integrate = %q, %v; want the error of the flush itself and nothing to push", name, push, err)
		}
		result.Conflicts = nil // named after the fake heads, which another test pins
		if !reflect.DeepEqual(result, tc.want) {
			t.Errorf("%s: result = %+v, want %+v: what moved beside the error", name, result, tc.want)
		}
	}
}
