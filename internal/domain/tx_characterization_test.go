package domain

import (
	"errors"
	"fmt"
	"math"
	"testing"
)

// TestTxOpValuesNamesAndValidity pins, for every operation and for values
// outside the set, its number, its name and whether it is valid. The numbers
// are the ones of the Op enum of the TxV3 protobuf message (PUT = 1 to
// MERGE = 4, 0 unknown). The names are data: the git adapter puts them into
// the name of a transaction file (<timestamp>_<op>.txpb), the index stores
// them in the sidecar, and the CLI and the SDK print them. Anything that is
// not one of the four operations is "unknown" and not valid, whatever its
// sign or size. A refactor that reordered the constants, renamed an operation
// or widened the valid range would mislabel stored transactions, write files
// under other names, or accept an operation it cannot encode.
func TestTxOpValuesNamesAndValidity(t *testing.T) {
	tests := []struct {
		op        TxOp
		number    int
		wantName  string
		wantValid bool
	}{
		{TxOpUnknown, 0, "unknown", false},
		{TxOpPut, 1, "put", true},
		{TxOpPatch, 2, "patch", true},
		{TxOpDelete, 3, "delete", true},
		{TxOpMerge, 4, "merge", true},
		{TxOp(5), 5, "unknown", false},
		{TxOp(99), 99, "unknown", false},
		{TxOp(-1), -1, "unknown", false},
		{TxOp(math.MaxInt), math.MaxInt, "unknown", false},
		{TxOp(math.MinInt), math.MinInt, "unknown", false},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("op %d", tc.number), func(t *testing.T) {
			if got := int(tc.op); got != tc.number {
				t.Errorf("number = %d, want %d", got, tc.number)
			}
			if got := tc.op.String(); got != tc.wantName {
				t.Errorf("String() = %q, want %q", got, tc.wantName)
			}
			if got := tc.op.IsValid(); got != tc.wantValid {
				t.Errorf("IsValid() = %v, want %v", got, tc.wantValid)
			}
			// TxOp is a fmt.Stringer: %v and %s print the name, %d the number.
			if got := fmt.Sprintf("%v|%s|%d", tc.op, tc.op, tc.op); got != fmt.Sprintf("%s|%s|%d", tc.wantName, tc.wantName, tc.number) {
				t.Errorf("formatted as %q", got)
			}
		})
	}
}

// TestTransactionSentinelTexts pins the text of the validation errors. They
// are returned unwrapped and printed to the user, and callers compare with
// them, so a refactor that reworded one, or replaced the variable by a new
// error value built somewhere else, would change the output and break
// errors.Is.
func TestTransactionSentinelTexts(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"ErrTxIDRequired", ErrTxIDRequired, "tx id is required"},
		{"ErrTimestampRequired", ErrTimestampRequired, "timestamp is required"},
		{"ErrCollectionRequired", ErrCollectionRequired, "collection is required"},
		{"ErrDocIDRequired", ErrDocIDRequired, "doc id is required"},
		{"ErrInvalidOp", ErrInvalidOp, "invalid tx op"},
		{"ErrMissingPayload", ErrMissingPayload, "payload is required"},
		{"ErrUnexpectedPayload", ErrUnexpectedPayload, "payload is not allowed"},
		{"ErrMultiplePayloads", ErrMultiplePayloads, "multiple payloads provided"},
	}
	for i, tc := range tests {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, got, tc.want)
		}
		for j, other := range tests {
			if i != j && errors.Is(tc.err, other.err) {
				t.Errorf("%s matches %s", tc.name, other.name)
			}
		}
	}
}

// TestTransactionValidateRules pins Transaction.Validate: which error each
// invalid transaction gets, and the order of the checks when several things
// are wrong (id, timestamp, collection, document id, operation, two payloads,
// then the payload rule of the operation). The errors are the sentinel values
// themselves, not wrapped.
//
// It also pins what is not checked. Only the zero timestamp is missing, a
// negative one passes. Strings are not trimmed, so a blank id passes. The
// collection is not held to IsValidCollectionName. The parent hash and the
// schema version are free. A payload is present when it has at least one
// byte, so an empty non-nil slice counts as absent.
//
// The encoder runs this before it writes a transaction, so a refactor that
// reordered the checks would report another error for the same input, and one
// that added or dropped a check would change which transactions can be
// written.
func TestTransactionValidateRules(t *testing.T) {
	snapshot := []byte(`{"name":"Ada"}`)
	patch := []byte(`[{"op":"remove","path":"/name"}]`)
	base := func(op TxOp) Transaction {
		return Transaction{TxID: "01JBX7Q8ZJ5V6Q0E9Y3W2K4M1N", Timestamp: 1767225600123456789, Collection: "users", DocID: "user_1", Op: op}
	}
	with := func(op TxOp, snap, pat []byte) Transaction {
		tx := base(op)
		tx.Snapshot, tx.Patch = snap, pat
		return tx
	}
	tests := []struct {
		name string
		tx   Transaction
		want error
	}{
		// The order of the checks.
		{"nothing set", Transaction{}, ErrTxIDRequired},
		{"only the id missing", Transaction{Timestamp: 1, Collection: "users", DocID: "user_1", Op: TxOpPut, Snapshot: snapshot}, ErrTxIDRequired},
		{"id set, the rest missing", Transaction{TxID: "t"}, ErrTimestampRequired},
		{"id and timestamp set", Transaction{TxID: "t", Timestamp: 1}, ErrCollectionRequired},
		{"up to the collection set", Transaction{TxID: "t", Timestamp: 1, Collection: "users"}, ErrDocIDRequired},
		{"up to the document id set", Transaction{TxID: "t", Timestamp: 1, Collection: "users", DocID: "user_1"}, ErrInvalidOp},
		{"unknown operation with two payloads", with(TxOpUnknown, snapshot, patch), ErrInvalidOp},
		{"operation out of range with two payloads", with(TxOp(5), snapshot, patch), ErrInvalidOp},
		{"negative operation", with(TxOp(-1), snapshot, nil), ErrInvalidOp},

		// Put needs a snapshot.
		{"put with a snapshot", with(TxOpPut, snapshot, nil), nil},
		{"put without payload", with(TxOpPut, nil, nil), ErrMissingPayload},
		{"put with a patch", with(TxOpPut, nil, patch), ErrMissingPayload},
		{"put with both", with(TxOpPut, snapshot, patch), ErrMultiplePayloads},
		{"put with an empty snapshot", with(TxOpPut, []byte{}, nil), ErrMissingPayload},

		// Patch needs a patch.
		{"patch with a patch", with(TxOpPatch, nil, patch), nil},
		{"patch without payload", with(TxOpPatch, nil, nil), ErrMissingPayload},
		{"patch with a snapshot", with(TxOpPatch, snapshot, nil), ErrMissingPayload},
		{"patch with both", with(TxOpPatch, snapshot, patch), ErrMultiplePayloads},
		{"patch with an empty patch", with(TxOpPatch, nil, []byte{}), ErrMissingPayload},

		// Delete takes no payload.
		{"delete without payload", with(TxOpDelete, nil, nil), nil},
		{"delete with empty slices", with(TxOpDelete, []byte{}, []byte{}), nil},
		{"delete with a snapshot", with(TxOpDelete, snapshot, nil), ErrUnexpectedPayload},
		{"delete with a patch", with(TxOpDelete, nil, patch), ErrUnexpectedPayload},
		{"delete with both", with(TxOpDelete, snapshot, patch), ErrMultiplePayloads},

		// Merge needs one payload, of either kind.
		{"merge with a snapshot", with(TxOpMerge, snapshot, nil), nil},
		{"merge with a patch", with(TxOpMerge, nil, patch), nil},
		{"merge without payload", with(TxOpMerge, nil, nil), ErrMissingPayload},
		{"merge with empty slices", with(TxOpMerge, []byte{}, []byte{}), ErrMissingPayload},
		{"merge with both", with(TxOpMerge, snapshot, patch), ErrMultiplePayloads},

		// What is not checked.
		{"negative timestamp", Transaction{TxID: "t", Timestamp: -1, Collection: "users", DocID: "user_1", Op: TxOpDelete}, nil},
		{"blank id, collection and document id", Transaction{TxID: " ", Timestamp: 1, Collection: " ", DocID: " ", Op: TxOpDelete}, nil},
		{"a collection that is not a valid name", Transaction{TxID: "t", Timestamp: 1, Collection: "../a/b", DocID: "user_1", Op: TxOpDelete}, nil},
		{"any parent hash and schema version", Transaction{TxID: "t", Timestamp: 1, Collection: "users", DocID: "user_1", Op: TxOpDelete, ParentHash: "not a hash", SchemaVersion: " "}, nil},
		{"a payload that is not JSON", with(TxOpPut, []byte{0x00, 0xff}, nil), nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Compared with ==: the sentinel itself comes back, not a wrapper.
			if err := tc.tx.Validate(); err != tc.want {
				t.Fatalf("Validate() = %v, want %v", err, tc.want)
			}
		})
	}
}
