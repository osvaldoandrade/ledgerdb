package integrity

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// Tests of what a verify reports for a stream it cannot check at all (a
// read that failed, a transaction that does not decode or is not valid),
// and of a verify whose context ends while it runs.

// TestVerifyReportsTheFirstFailureOfAStream pins the issue of each way a
// stream fails before its chain is linked: the code, the stream and the text
// of head_read, tx_read, tx_missing, tx_decode and tx_invalid, which are
// values of the JSON of `integrity verify` and of a failed restore. Each
// ends the check of its stream with that one issue, in the order of the
// checks (a HEAD that cannot be read hides the transactions that cannot
// either, the first transaction that fails hides the next), shallow and deep
// alike, and leaves the stream beside it valid.
func TestVerifyReportsTheFirstFailureOfAStream(t *testing.T) {
	bad := domain.StreamPath(domain.StreamLayoutFlat, "users", "bad")
	blob := func(n int, content string) chain.TxBlob {
		return chain.TxBlob{Path: fmt.Sprintf("%s/tx/%d_put.txpb", bad, n), Bytes: []byte(content)}
	}
	headErr := errors.New("read HEAD: permission denied")
	txsErr := errors.New("read tx tree: object not found")
	good := domain.Transaction{TxID: "t1", Timestamp: 1, Collection: "users", DocID: "doc", Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`)}
	codecs := chain.Codecs{
		// "garbage" is not in the table, so it does not decode; "no-id"
		// decodes into a transaction without an id, which is not valid.
		Decoder: fakes.MapDecoder{Txs: map[string]domain.Transaction{"good": good, "no-id": {Timestamp: 1, Collection: "users", DocID: "bad", Op: domain.TxOpDelete}}},
		Hasher:  fakes.MapHasher{Values: map[string]string{"good": "h-good", "no-id": "h-no-id", "garbage": "h-garbage"}},
		Patcher: fakes.Patcher{},
	}
	valid := StreamData{Path: testStreamPath, HeadHash: "h-good", Txs: []chain.TxBlob{{Path: testStreamPath + "/tx/1_put.txpb", Bytes: []byte("good")}}}
	cases := []struct {
		name    string
		data    StreamData
		code    string
		message string
	}{
		{"HEAD cannot be read", StreamData{HeadErr: headErr},
			chain.IssueHeadRead, "read HEAD: permission denied"},
		{"HEAD cannot be read, nor the transactions", StreamData{HeadErr: headErr, TxsErr: txsErr},
			chain.IssueHeadRead, "read HEAD: permission denied"},
		{"the transactions cannot be read", StreamData{HeadHash: "h-no-id", TxsErr: txsErr},
			chain.IssueTxRead, "read tx tree: object not found"},
		{"the transactions cannot be read, though some came", StreamData{HeadHash: "h-no-id", TxsErr: txsErr, Txs: []chain.TxBlob{blob(1, "garbage")}},
			chain.IssueTxRead, "read tx tree: object not found"},
		{"HEAD names a stream without transactions", StreamData{HeadHash: "h-no-id"},
			chain.IssueTxMissing, "no tx blobs found"},
		{"a transaction does not decode", StreamData{HeadHash: "h-garbage", Txs: []chain.TxBlob{blob(1, "garbage")}},
			chain.IssueTxDecode, "decode tx " + bad + "/tx/1_put.txpb: missing tx"},
		{"a transaction decodes but is not valid", StreamData{HeadHash: "h-no-id", Txs: []chain.TxBlob{blob(1, "no-id")}},
			chain.IssueTxInvalid, "invalid tx " + bad + "/tx/1_put.txpb: " + domain.ErrTxIDRequired.Error()},
		{"the first transaction that fails ends the check", StreamData{HeadHash: "h-garbage", Txs: []chain.TxBlob{blob(1, "no-id"), blob(2, "garbage")}},
			chain.IssueTxInvalid, "invalid tx " + bad + "/tx/1_put.txpb: " + domain.ErrTxIDRequired.Error()},
	}
	for _, tc := range cases {
		for _, deep := range []bool{false, true} {
			tc.data.Path = bad
			store := &scanStore{commit: "c1", streams: []StreamData{tc.data, valid}}
			result, err := NewVerifyService(t.TempDir(), store, codecs).Verify(context.Background(), VerifyOptions{Deep: deep, Workers: 2})
			if err != nil {
				t.Fatalf("%s (deep %v): Verify: %v", tc.name, deep, err)
			}
			want := []chain.Issue{{StreamPath: bad, Code: tc.code, Message: tc.message}}
			if !reflect.DeepEqual(result.Issues, want) {
				t.Errorf("%s (deep %v): issues %+v, want %+v", tc.name, deep, result.Issues, want)
			}
			if result.Streams != 2 || result.Valid != 1 {
				t.Errorf("%s (deep %v): %d stream(s), %d valid; want 2 and the one beside the failed stream", tc.name, deep, result.Streams, result.Valid)
			}
		}
	}
}

// cancellingStore is a Store whose scan ends the context of the verify that
// reads it, through cancel, once it has handed over `after` of its streams:
// a cancellation that arrives while a verify runs, and not before it. It
// counts the streams the verify took and the updates of its refs.
//
// Concurrency: VerifyService calls a store from the goroutine of Verify
// only, and the test reads the counters after Verify returned.
type cancellingStore struct {
	streams []StreamData
	refs    map[string]string
	cancel  context.CancelFunc
	// after is the number of streams handed over before the cancellation;
	// len(streams) cancels when the scan is complete, as it returns.
	after int
	// obeys makes the scan stop at the cancellation with the error of its
	// context, as the git adapter's does between two streams; without it
	// the scan offers every stream it has.
	obeys   bool
	handed  int // streams the verify took
	updates int // calls of UpdateLedgerRef
}

// ScanStreams hands fn the streams in order, cancels before the one at
// index after (or once all are handed over), and names the commit "c2".
// Errors: its context's, when it obeys the cancellation; fn's, as it is.
//
// Time: O(S) | Space: O(1), where S is the number of streams, plus what fn
// costs.
func (s *cancellingStore) ScanStreams(ctx context.Context, opts ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	for i, data := range s.streams {
		if i == s.after {
			s.cancel()
			if s.obeys {
				return ScanResult{}, ctx.Err()
			}
		}
		if err := fn(data); err != nil {
			return ScanResult{}, err
		}
		s.handed++
	}
	if s.after >= len(s.streams) {
		s.cancel()
	}
	return ScanResult{Commit: "c2", Since: opts.Since}, nil
}

// ReadLedgerRef returns the commit refs holds for name, "" when it holds
// none.
func (s *cancellingStore) ReadLedgerRef(_ context.Context, name string) (string, error) {
	return s.refs[name], nil
}

// UpdateLedgerRef counts the call and moves name to next.
func (s *cancellingStore) UpdateLedgerRef(_ context.Context, name, _, next string) (bool, error) {
	s.updates++
	s.refs[name] = next
	return true, nil
}

// TestVerifyCancelledWhileItRuns checks a verify whose context ends after
// it began (TestVerifyHonoursCancellation cancels before the call): while
// the store still has streams to hand over, whether the scan then stops or
// offers the rest, and at the very end of a complete scan. In every case
// the verify fails with an error matching context.Canceled and a zero
// result: nothing is reported about the streams it did not verify, and
// nothing either about the broken stream it took before the cancellation,
// since a partial report would read as a sound repository with one issue.
// The verified ref of an incremental verify stays where it was, although a
// complete scan named a newer commit; advancing it would mark streams that
// were skipped as verified. And no worker outlives the call.
func TestVerifyCancelledWhileItRuns(t *testing.T) {
	cases := []struct {
		name   string
		after  int
		obeys  bool
		broken bool // the first stream has a chain that does not link
	}{
		{name: "the scan stops at the cancellation", after: 3, obeys: true, broken: true},
		{name: "the scan offers the streams that are left", after: 3, broken: true},
		{name: "the scan was complete", after: 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store := &cancellingStore{refs: map[string]string{VerifiedRef: "c1"}, cancel: cancel, after: tc.after, obeys: tc.obeys}
			for i := range 10 {
				data := newStreamBuilder(t, fmt.Sprintf("%03d", i)).put(`{"a":1}`).patch(`[{"op":"replace","path":"/a","value":2}]`).data(nil)
				if tc.broken && i == 0 {
					data.Txs = data.Txs[1:] // drop the parent: chain_invalid
				}
				store.streams = append(store.streams, data)
			}
			svc := NewVerifyService(t.TempDir(), store, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: jsonpatch.Patcher{}})

			result, err := svc.Verify(ctx, VerifyOptions{Incremental: true, Workers: 4})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Verify = %v, want an error matching context.Canceled", err)
			}
			if !reflect.DeepEqual(result, VerifyResult{}) {
				t.Fatalf("a cancelled verify reported %+v, want a zero result", result)
			}
			if store.handed < tc.after || (tc.obeys && store.handed != tc.after) {
				t.Fatalf("the verify took %d stream(s); the cancellation came after %d (the scan stops there: %v)", store.handed, tc.after, tc.obeys)
			}
			if store.updates != 0 || store.refs[VerifiedRef] != "c1" {
				t.Fatalf("a cancelled verify moved its ref: %d update(s), now at %q", store.updates, store.refs[VerifiedRef])
			}
			if running := verifyGoroutines(); running != "" {
				t.Fatalf("workers outlived the verify:\n%s", running)
			}
		})
	}
}

// cancellingPatcher is the JSON Patch codec of production whose call number
// after ends the context of the verify, through cancel, before it patches:
// a cancellation that arrives while a worker replays a stream.
//
// Concurrency: safe for the workers of a verify: the count is atomic and
// cancel may be called from any goroutine.
type cancellingPatcher struct {
	cancel context.CancelFunc
	after  int32
	calls  *atomic.Int32
}

// Apply counts the call, cancels on call number after, and applies patch to
// doc as jsonpatch.Patcher does.
func (p cancellingPatcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	if p.calls.Add(1) == p.after {
		p.cancel()
	}
	return jsonpatch.Patcher{}.Apply(ctx, doc, patch)
}

// TestDeepVerifyCancelledWhileItReplays checks a deep verify whose context
// ends while a worker replays the patches of a stream: the replay of that
// stream stops on the cancellation, which the worker books as a stream that
// does not rebuild, and that issue must not reach the caller, who would
// read it as damage: the verify fails with an error matching
// context.Canceled and a zero result, whatever the workers booked.
func TestDeepVerifyCancelledWhileItReplays(t *testing.T) {
	for _, workers := range []int{1, 4} {
		ctx, cancel := context.WithCancel(context.Background())
		store := &scanStore{commit: "c1"}
		for i := range 6 {
			b := newStreamBuilder(t, fmt.Sprintf("%03d", i)).put(`{"a":0}`)
			for v := 1; v <= 4; v++ {
				b.patch(fmt.Sprintf(`[{"op":"replace","path":"/a","value":%d}]`, v))
			}
			store.streams = append(store.streams, b.data(nil))
		}
		patcher := cancellingPatcher{cancel: cancel, after: 6, calls: new(atomic.Int32)}
		svc := NewVerifyService(t.TempDir(), store, chain.Codecs{Decoder: txv3.Decoder{}, Hasher: hash.SHA256{}, Patcher: patcher})

		result, err := svc.Verify(ctx, VerifyOptions{Deep: true, Workers: workers})
		cancel()
		if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(result, VerifyResult{}) {
			t.Fatalf("%d worker(s): Verify = %+v, %v; want a zero result and an error matching context.Canceled", workers, result, err)
		}
		// A worker that passed the check of its context just before the
		// cancellation still applies the patch it was about to.
		if calls := patcher.calls.Load(); calls < patcher.after || calls >= patcher.after+int32(workers) {
			t.Fatalf("%d worker(s): %d of the 24 patches applied; want the replay stopped by the cancellation on the sixth", workers, calls)
		}
	}
}
