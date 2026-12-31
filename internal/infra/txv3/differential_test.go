package txv3

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"google.golang.org/protobuf/proto"
)

// protoMarshal is the encoder Encode replaced, kept as the reference of the
// differential test: the generated message, filled as the old Encode filled
// it, marshalled by protobuf-go with deterministic output. Its operation is
// the number of the domain operation, which the two enums share
// (TestWireSchema and the golden bytes pin that), so that the reference does
// not read the table it checks.
//
// Time: O(n) | Space: O(n), where n is the size of the encoded transaction.
func protoMarshal(tx domain.Transaction) ([]byte, error) {
	if err := tx.Validate(); err != nil {
		return nil, err
	}
	pb := &Transaction{
		TxId:          tx.TxID,
		Timestamp:     tx.Timestamp,
		Collection:    tx.Collection,
		DocId:         tx.DocID,
		Op:            Transaction_Op(tx.Op),
		ParentHash:    tx.ParentHash,
		SchemaVersion: tx.SchemaVersion,
	}
	if len(tx.Snapshot) > 0 {
		pb.Payload = &Transaction_Snapshot{Snapshot: tx.Snapshot}
	} else if len(tx.Patch) > 0 {
		pb.Payload = &Transaction_Patch{Patch: tx.Patch}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(pb)
}

// sameError reports whether got, an error of Encode, is what a caller of the
// old encoder saw as want: both nil, the same value (Validate's sentinels),
// or the same text with both matching proto.Error (a string that is not
// UTF-8, whose error protobuf-go does not export).
func sameError(got, want error) bool {
	if got == want {
		return true
	}
	return got != nil && want != nil && got.Error() == want.Error() &&
		errors.Is(got, proto.Error) && errors.Is(want, proto.Error)
}

// FuzzEncodeMatchesProtoMarshal holds the hand-written encoder to the one it
// replaced on any transaction: the same bytes (nil where protobuf-go returns
// nil), the same error as a caller sees it, and, without an error, a result
// whose capacity is its length, so that Encode sized its one allocation
// exactly. The seeds are the golden transactions, the shapes of the
// characterization tests, lengths that take two and three varint bytes, the
// ends of the timestamp range, a string that is not UTF-8 in every string
// field, and transactions Validate refuses; `go test -fuzz
// FuzzEncodeMatchesProtoMarshal` explores from there. A transaction's hash
// is the SHA-256 of these bytes, so any difference would give new writes
// other hashes than the stored ones.
func FuzzEncodeMatchesProtoMarshal(f *testing.F) {
	seed := func(tx domain.Transaction) {
		f.Add(tx.TxID, tx.Timestamp, tx.Collection, tx.DocID, int(tx.Op), tx.Snapshot, tx.Patch, tx.ParentHash, tx.SchemaVersion)
	}
	for _, tc := range goldenTransactions() {
		seed(tc.tx)
	}
	for _, tc := range shapes() {
		seed(tc.tx)
	}
	edits := []func(*domain.Transaction){
		func(tx *domain.Transaction) { tx.DocID = strings.Repeat("d", 200) },
		func(tx *domain.Transaction) { tx.Snapshot = bytes.Repeat([]byte("s"), 20000) },
		func(tx *domain.Transaction) { tx.Timestamp = math.MinInt64 },
		func(tx *domain.Transaction) { tx.Timestamp = math.MaxInt64 },
		func(tx *domain.Transaction) { tx.TxID = "\xff" },
		func(tx *domain.Transaction) { tx.Collection = "c\xfe" },
		func(tx *domain.Transaction) { tx.DocID = "\xc3" },
		func(tx *domain.Transaction) { tx.ParentHash = "\x80p" },
		func(tx *domain.Transaction) { tx.SchemaVersion = "v\xff" },
		func(tx *domain.Transaction) { tx.TxID, tx.SchemaVersion = "\xff", "\xfe" },
		func(tx *domain.Transaction) { tx.Op = domain.TxOpUnknown },
		func(tx *domain.Transaction) { tx.Op = -1 },
		func(tx *domain.Transaction) { tx.Op, tx.Snapshot = domain.TxOpDelete, []byte{} },
		func(tx *domain.Transaction) { tx.Op, tx.Snapshot, tx.Patch = domain.TxOpMerge, nil, []byte("p") },
		func(tx *domain.Transaction) { tx.Patch = []byte("p") },
	}
	for _, edit := range edits {
		tx := minimalPut()
		edit(&tx)
		seed(tx)
	}

	f.Fuzz(func(t *testing.T, txID string, ts int64, collection, docID string, op int, snapshot, patch []byte, parentHash, schemaVersion string) {
		tx := domain.Transaction{TxID: txID, Timestamp: ts, Collection: collection, DocID: docID, Op: domain.TxOp(op),
			Snapshot: snapshot, Patch: patch, ParentHash: parentHash, SchemaVersion: schemaVersion}
		got, gotErr := Encoder{}.Encode(tx)
		want, wantErr := protoMarshal(tx)
		if !bytes.Equal(got, want) || (got == nil) != (want == nil) {
			t.Fatalf("Encode =\n%x\nprotobuf-go wrote\n%x\nfor %#v", got, want, tx)
		}
		if !sameError(gotErr, wantErr) {
			t.Fatalf("Encode error = %#v, protobuf-go's = %#v, for %#v", gotErr, wantErr, tx)
		}
		if gotErr == nil && cap(got) != len(got) {
			t.Fatalf("Encode allocated %d bytes for %d: the size it computed is wrong", cap(got), len(got))
		}
	})
}
