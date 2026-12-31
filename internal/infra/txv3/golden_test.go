package txv3

import (
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// goldenTx is a golden case: a transaction, the hex of its TxV3 bytes and
// the hex SHA-256 of those bytes, its hash.
type goldenTx struct {
	name string
	tx   domain.Transaction
	hex  string
	hash string
}

// goldenTransactions returns the golden cases, a new slice on every call.
//
// The bytes of a TxV3 transaction belong to the storage contract: its hash
// is the SHA-256 of these bytes, each document's hash chain links those
// hashes through ParentHash, and other tools read and write the same blobs.
// An update of the protobuf library that changed the encoding (field order,
// where the payload oneof goes, varint widths) would give new writes other
// hashes for the same transaction. These cases pin the bytes and the hash of
// every op; the shapes of characterization_test.go add each op with every
// field it can carry. protobuf-go writes the payload oneof (fields 6 and 7)
// after fields 8 and 9, and the pinned bytes keep that.
func goldenTransactions() []goldenTx {
	return []goldenTx{
		{
			name: "put",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1N", Timestamp: 1767225600123456789, Collection: "users", DocID: "user_1", Op: domain.TxOpPut, Snapshot: []byte(`{"name":"Ada","n":1}`), SchemaVersion: "v1"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d314e10959ad7aa9fca9cc3181a0575736572732206757365725f3128014a02763132147b226e616d65223a22416461222c226e223a317d",
			hash: "6e07e3b2e1373c3a532d36ad58a298bf0452f4b3b87d31a693c73095e454c1c4",
		},
		{
			name: "patch",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1P", Timestamp: 1767225600223456789, Collection: "users", DocID: "user_1", Op: domain.TxOpPatch, Patch: []byte(`[{"op":"replace","path":"/n","value":2}]`), ParentHash: "c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00", SchemaVersion: "v1"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d31501095dcaeda9fca9cc3181a0575736572732206757365725f3128024240633066666565303063306666656530306330666665653030633066666565303063306666656530306330666665653030633066666565303063306666656530304a0276313a285b7b226f70223a227265706c616365222c2270617468223a222f6e222c2276616c7565223a327d5d",
			hash: "9a109e4f6ae33ba141a6cf6b660195746b43de65ca2694f37d43a5cf34dee00c",
		},
		{
			name: "delete",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1Q", Timestamp: 1767225600323456789, Collection: "users", DocID: "user_1", Op: domain.TxOpDelete, ParentHash: "d00dfeedd00dfeedd00dfeedd00dfeedd00dfeedd00dfeedd00dfeedd00dfeed"},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d315110959e868aa0ca9cc3181a0575736572732206757365725f312803424064303064666565646430306466656564643030646665656464303064666565646430306466656564643030646665656464303064666565646430306466656564",
			hash: "ebbe667be5e4c55db2a29da7738efc3197bf1c80407323b086ab650124240c56",
		},
		{
			name: "merge",
			tx:   domain.Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1R", Timestamp: 1767225600423456789, Collection: "users", DocID: "user_2", Op: domain.TxOpMerge, Snapshot: []byte(`{"name":"Grace"}`)},
			hex:  "0a1a30314a42583751385a4a35563651304539593357324b344d31521095e0ddb9a0ca9cc3181a0575736572732206757365725f32280432107b226e616d65223a224772616365227d",
			hash: "385e294850410db8747d2715184243180bec08968993339302c4fc9586cf7708",
		},
	}
}

// TestEncodeMatchesPinnedBytes checks that every golden transaction encodes
// to its pinned bytes and hash. A refactor of Encode, or an update of
// protobuf-go, that wrote other bytes would give new transactions other
// hashes than earlier releases, and other tools, give the same transaction.
func TestEncodeMatchesPinnedBytes(t *testing.T) {
	for _, tc := range goldenTransactions() {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Encoder{}.Encode(tc.tx)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if hex.EncodeToString(got) != tc.hex {
				t.Fatalf("encoding changed: this changes the hash of every new transaction\n got %x\nwant %s", got, tc.hex)
			}
			if sum := sha256.Sum256(got); hex.EncodeToString(sum[:]) != tc.hash {
				t.Fatalf("hash %x, want %s", sum, tc.hash)
			}
		})
	}
}

// TestDecodePinnedBytes checks that the pinned bytes decode back to every
// golden transaction. Stored transactions have these bytes, so a refactor of
// Decode that mapped a field differently would read every repository
// already written as other data.
func TestDecodePinnedBytes(t *testing.T) {
	for _, tc := range goldenTransactions() {
		t.Run(tc.name, func(t *testing.T) {
			data, err := hex.DecodeString(tc.hex)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Decoder{}.Decode(data)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !reflect.DeepEqual(got, tc.tx) {
				t.Fatalf("decoded %+v, want %+v", got, tc.tx)
			}
		})
	}
}
