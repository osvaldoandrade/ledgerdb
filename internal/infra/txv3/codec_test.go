package txv3

import (
	"bytes"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestEncodeDecodeRoundTrip checks that a put decodes back to the transaction
// it was encoded from: every read of a stored write relies on it.
func TestEncodeDecodeRoundTrip(t *testing.T) {
	tx := domain.Transaction{
		TxID:       "01H123",
		Timestamp:  123,
		Collection: "users",
		DocID:      "user_1",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"name":"Ada"}`),
		ParentHash: "abc",
	}

	data, err := Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}

	decoded, err := Decoder{}.Decode(data)
	if err != nil {
		t.Fatalf("Decode returned error: %v", err)
	}

	if decoded.TxID != tx.TxID || decoded.Timestamp != tx.Timestamp || decoded.Collection != tx.Collection || decoded.DocID != tx.DocID {
		t.Fatalf("decoded tx metadata mismatch: %+v", decoded)
	}
	if decoded.Op != tx.Op {
		t.Fatalf("expected op %v, got %v", tx.Op, decoded.Op)
	}
	if !bytes.Equal(decoded.Snapshot, tx.Snapshot) {
		t.Fatalf("snapshot mismatch")
	}
	if decoded.ParentHash != tx.ParentHash {
		t.Fatalf("expected parent hash %q, got %q", tx.ParentHash, decoded.ParentHash)
	}
}

// TestEncodeDeterministic checks that one transaction always encodes to the
// same bytes, which its hash depends on.
func TestEncodeDeterministic(t *testing.T) {
	tx := domain.Transaction{
		TxID:       "01H123",
		Timestamp:  123,
		Collection: "users",
		DocID:      "user_1",
		Op:         domain.TxOpPut,
		Snapshot:   []byte(`{"name":"Ada"}`),
	}

	first, err := Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}

	second, err := Encoder{}.Encode(tx)
	if err != nil {
		t.Fatalf("Encode returned error: %v", err)
	}

	if !bytes.Equal(first, second) {
		t.Fatalf("expected deterministic encoding")
	}
}

// benchTransactions returns what the benchmarks encode and decode, a new
// slice on every call: the golden transactions, one of each operation, and a
// put of a 64 KiB document, where copying the payload dominates.
//
// Time: O(d) | Space: O(d), where d is the size of the large document.
func benchTransactions() []goldenTx {
	cases := goldenTransactions()
	large := cases[0]
	large.name = "large put"
	large.tx.Snapshot = bytes.Repeat([]byte("x"), 64<<10)
	return append(cases, large)
}

// BenchmarkEncode times Encode, which every write runs once before it hashes
// and stores the bytes, on each case of benchTransactions.
func BenchmarkEncode(b *testing.B) {
	for _, tc := range benchTransactions() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := (Encoder{}).Encode(tc.tx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDecode times Decode, which a read runs once per transaction it
// loads, on the bytes of each case of benchTransactions.
func BenchmarkDecode(b *testing.B) {
	for _, tc := range benchTransactions() {
		data, err := Encoder{}.Encode(tc.tx)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := (Decoder{}).Decode(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
