package integrity

import (
	"context"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// BenchmarkVerify measures what the use case costs a stream, apart from the
// store that scans it: it verifies 2,000 valid streams of three
// transactions each (a put and two patches) from a store that holds them in
// memory, on one worker, plain and deep, so an operation is one whole
// verify and its figures divide by 2,000.
//
// It is the measure of what verify does per stream beyond decoding its
// transactions: the index it assembles, the membership check (strangers)
// and the hand-over to the worker. Its allocations are the first thing to
// read: one more per stream shows as 2,000 more per operation, which is how
// an index that had moved to the heap was found (76,010 against 74,010).
//
// Time: O(b.N · S · k) | Space: O(S · k), where S is the number of streams
// and k the transactions of each.
func BenchmarkVerify(b *testing.B) {
	const streams = 2000
	store := &scanStore{commit: "c1"}
	for i := range streams {
		docID := fmt.Sprintf("doc-%05d", i)
		data := StreamData{Path: domain.StreamPath(domain.StreamLayoutSharded, "users", docID)}
		head, ts := "", int64(1_700_000_000_000_000_000)
		for j, tx := range []domain.Transaction{
			{Op: domain.TxOpPut, Snapshot: []byte(`{"a":1,"name":"some document","tags":["x","y"]}`)},
			{Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/a","value":2}]`)},
			{Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/a","value":3}]`)},
		} {
			ts += 1000
			tx.TxID, tx.Timestamp, tx.Collection, tx.DocID, tx.ParentHash = fmt.Sprintf("01TX%020d%02d", i, j), ts, "users", docID, head
			encoded, err := txv3.Encode(tx)
			if err != nil {
				b.Fatal(err)
			}
			data.Txs = append(data.Txs, chain.TxBlob{Path: fmt.Sprintf("%s/tx/%d_%s.txpb", data.Path, ts, tx.Op), Bytes: encoded})
			head = hash.SHA256{}.SumHex(encoded)
		}
		data.HeadHash = head
		store.streams = append(store.streams, data)
	}
	for _, deep := range []bool{false, true} {
		b.Run(fmt.Sprintf("deep=%v", deep), func(b *testing.B) {
			svc := newScanVerifier("repo", store)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				result, err := svc.Verify(context.Background(), VerifyOptions{Deep: deep, Workers: 1})
				if err != nil || result.Valid != streams {
					b.Fatalf("Verify = %+v, %v", result, err)
				}
			}
		})
	}
}
