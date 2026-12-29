package integrity_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// Tests of the check that every transaction of a stream is of the document
// the stream is filed under, against repositories the git adapter wrote, in
// both layouts and both history modes: what the services write always
// passes, and a stream filed under another document, or a chain that takes
// in another document's transaction, is reported as a stream_mismatch.

// repoShapes are the layouts and history modes a repository can have.
// Read-only.
var repoShapes = []struct {
	layout domain.StreamLayout
	mode   domain.HistoryMode
}{
	{domain.StreamLayoutFlat, domain.HistoryModeAppend},
	{domain.StreamLayoutSharded, domain.HistoryModeAppend},
	{domain.StreamLayoutFlat, domain.HistoryModeAmend},
	{domain.StreamLayoutSharded, domain.HistoryModeAmend},
}

// stream returns the path of the stream of document docID of "items" in the
// layout of l.
func (l *ledger) stream(docID string) string {
	return domain.StreamPath(l.layout, "items", docID)
}

// file writes tx as the next transaction of the stream of document filedAs
// of "items", and as its state entry, through the store's PutTx: the write
// path of every service, which files a transaction where its caller says.
// It fails the test when the write does.
//
// Time: O(n), plus the store's write | Space: O(n), where n is the size of
// the encoded transaction.
func (l *ledger) file(filedAs string, tx domain.Transaction) {
	l.t.Helper()
	data, err := txv3.Encode(tx)
	if err != nil {
		l.t.Fatalf("encode: %v", err)
	}
	sum := hash.SHA256{}.SumHex(data)
	if _, err := l.store.PutTx(l.ctx, chain.TxWrite{
		StreamPath: l.stream(filedAs), TxBytes: data, TxHash: sum, Tx: tx, HistoryMode: l.mode,
		StatePath: domain.StatePath(l.layout, "items", filedAs), StateTxBytes: data, StateTxHash: sum, StateTx: tx,
	}); err != nil {
		l.t.Fatalf("PutTx into the stream of %s: %v", filedAs, err)
	}
}

// TestVerifyAcceptsTheStreamsOfEveryLayoutAndMode checks that a repository
// the services wrote verifies without issue, shallow and deep, whatever its
// layout and history mode: collections and document ids that are plain,
// spaced, nested-looking or not ASCII, patches, a delete, a re-creation and,
// in the append mode, a snapshot. The check of a stream's documents must
// never refuse a stream LedgerDB filed itself.
func TestVerifyAcceptsTheStreamsOfEveryLayoutAndMode(t *testing.T) {
	docs := []string{"a", "b", "with space", "a/b", "../up", "DOC_x", "ünïcode", strings.Repeat("k", 300)}
	for _, shape := range repoShapes {
		t.Run(fmt.Sprintf("%s-%s", shape.layout, shape.mode), func(t *testing.T) {
			l := newLedgerIn(t, shape.layout, shape.mode)
			for i, docID := range docs {
				l.put(docID, fmt.Sprintf(`{"n":%d}`, i))
			}
			l.patch("a", `[{"op":"replace","path":"/n","value":10}]`)
			l.patch("a", `[{"op":"add","path":"/more","value":true}]`)
			l.del("b")
			l.put("b", `{"again":true}`)
			l.del("a/b")
			if shape.mode == domain.HistoryModeAppend {
				if got := l.snapshot(2); got.Snapshotted != 1 {
					t.Fatalf("expected one snapshot, got %+v", got)
				}
				l.patch("a", `[{"op":"add","path":"/after","value":1}]`)
			}
			for _, deep := range []bool{false, true} {
				result := l.verify(integrityapp.VerifyOptions{Deep: deep})
				if result.Streams != len(docs) || result.Valid != len(docs) || len(result.Issues) != 0 {
					t.Fatalf("deep=%v: expected %d valid streams, got %+v", deep, len(docs), result)
				}
			}
		})
	}
}

// TestVerifyDetectsAStreamFiledUnderAnotherDocument checks, in every layout
// and history mode, that a stream whose transaction is another document's
// is reported as a stream_mismatch of that stream, by a shallow and by a
// deep verify, while the streams beside it stay valid. A read of the
// document the stream is filed under would serve the other's content.
// Before the check, such a repository verified without issue.
func TestVerifyDetectsAStreamFiledUnderAnotherDocument(t *testing.T) {
	for _, shape := range repoShapes {
		t.Run(fmt.Sprintf("%s-%s", shape.layout, shape.mode), func(t *testing.T) {
			l := newLedgerIn(t, shape.layout, shape.mode)
			l.put("a", `{"v":1}`)
			l.put("b", `{"v":1}`)
			// The first transaction of bob, filed where alice's stream belongs.
			l.file("alice", domain.Transaction{TxID: "01MISFILED0000000000000000", Timestamp: 1_900_000_000_000_000_000,
				Collection: "items", DocID: "bob", Op: domain.TxOpPut, Snapshot: []byte(`{"v":"bob"}`)})

			for _, deep := range []bool{false, true} {
				result := l.verify(integrityapp.VerifyOptions{Deep: deep})
				if result.Streams != 3 || result.Valid != 2 || len(result.Issues) != 1 {
					t.Fatalf("deep=%v: expected two valid streams and one issue, got %+v", deep, result)
				}
				issue := result.Issues[0]
				if issue.Code != chain.IssueStreamMismatch || issue.StreamPath != l.stream("alice") ||
					!strings.HasPrefix(issue.Message, "1 of 1 tx(s) belong to another document: "+l.stream("alice")+"/tx/") || !strings.HasSuffix(issue.Message, " is of items/bob") {
					t.Fatalf("deep=%v: unexpected issue %+v", deep, issue)
				}
			}
		})
	}
}

// TestVerifyDetectsAChainThatTakesInAnotherDocument checks, in both layouts
// of the append mode (the only one that chains transactions), that a
// stream whose head is a transaction of another document, linked to the
// document's own history by its parent hash, is reported as a
// stream_mismatch that counts that one transaction; and that an
// incremental verify does not record a commit with such a stream as
// verified. Before the check, the repository verified without issue and
// the ref moved.
func TestVerifyDetectsAChainThatTakesInAnotherDocument(t *testing.T) {
	for _, layout := range []domain.StreamLayout{domain.StreamLayoutFlat, domain.StreamLayoutSharded} {
		t.Run(string(layout), func(t *testing.T) {
			l := newLedgerIn(t, layout, domain.HistoryModeAppend)
			l.put("a", `{"v":1}`)
			l.patch("a", `[{"op":"replace","path":"/v","value":2}]`)
			l.put("b", `{"v":1}`)
			head, err := l.store.LoadStreamHead(l.ctx, l.stream("a"))
			if err != nil {
				t.Fatalf("head: %v", err)
			}
			// A snapshot of b on top of a's chain: replays and matches the
			// state entry written with it, so only its document gives it away.
			l.file("a", domain.Transaction{TxID: "01MIXED0000000000000000000", Timestamp: 1_900_000_000_000_000_000,
				Collection: "items", DocID: "b", Op: domain.TxOpMerge, Snapshot: []byte(`{"v":"b"}`), ParentHash: head})

			for _, deep := range []bool{false, true} {
				result := l.verify(integrityapp.VerifyOptions{Deep: deep, Incremental: true})
				if result.Streams != 2 || result.Valid != 1 || len(result.Issues) != 1 || result.RefUpdated {
					t.Fatalf("deep=%v: expected one valid stream, one issue and no ref move, got %+v", deep, result)
				}
				issue := result.Issues[0]
				if issue.Code != chain.IssueStreamMismatch || issue.StreamPath != l.stream("a") ||
					!strings.HasPrefix(issue.Message, "1 of 3 tx(s) belong to another document: "+l.stream("a")+"/tx/") || !strings.HasSuffix(issue.Message, " is of items/b") {
					t.Fatalf("deep=%v: unexpected issue %+v", deep, issue)
				}
				if ref, err := l.store.ReadLedgerRef(l.ctx, result.VerifiedRef); err != nil || ref != "" {
					t.Fatalf("deep=%v: %s = %q, %v; a commit with a mismatched stream must not be recorded as verified", deep, result.VerifiedRef, ref, err)
				}
			}
		})
	}
}
