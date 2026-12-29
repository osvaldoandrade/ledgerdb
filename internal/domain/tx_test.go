package domain

import (
	"reflect"
	"testing"
	"time"
)

// TestTransactionValidatePut checks that a put with every required field and
// a snapshot passes Validate, the check the encoder runs before every write.
func TestTransactionValidatePut(t *testing.T) {
	tx := Transaction{
		TxID:       "01H123",
		Timestamp:  1,
		Collection: "users",
		DocID:      "user_1",
		Op:         TxOpPut,
		Snapshot:   []byte(`{"name":"Ada"}`),
	}

	if err := tx.Validate(); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

// TestTransactionValidatePatchMissingPayload checks that a patch without a
// patch payload gets ErrMissingPayload itself, unwrapped: the CLI prints its
// text as it is and maps it to its invalid-input exit code.
func TestTransactionValidatePatchMissingPayload(t *testing.T) {
	tx := Transaction{
		TxID:       "01H123",
		Timestamp:  1,
		Collection: "users",
		DocID:      "user_1",
		Op:         TxOpPatch,
	}

	if err := tx.Validate(); err != ErrMissingPayload {
		t.Fatalf("expected ErrMissingPayload, got %v", err)
	}
}

// TestTransactionValidateDeleteRejectsPayload checks that a delete carrying a
// snapshot gets ErrUnexpectedPayload: a tombstone holds no document.
func TestTransactionValidateDeleteRejectsPayload(t *testing.T) {
	tx := Transaction{
		TxID:       "01H123",
		Timestamp:  1,
		Collection: "users",
		DocID:      "user_1",
		Op:         TxOpDelete,
		Snapshot:   []byte(`{"name":"Ada"}`),
	}

	if err := tx.Validate(); err != ErrUnexpectedPayload {
		t.Fatalf("expected ErrUnexpectedPayload, got %v", err)
	}
}

// TestTransactionValidateMergeRequiresPayload checks that a merge with
// neither a snapshot nor a patch gets ErrMissingPayload.
func TestTransactionValidateMergeRequiresPayload(t *testing.T) {
	tx := Transaction{
		TxID:       "01H123",
		Timestamp:  1,
		Collection: "users",
		DocID:      "user_1",
		Op:         TxOpMerge,
	}

	if err := tx.Validate(); err != ErrMissingPayload {
		t.Fatalf("expected ErrMissingPayload, got %v", err)
	}
}

// TestTransactionValidateOp checks that an unknown operation gets
// ErrInvalidOp even with a valid payload: the operation is checked before
// the payload rules that depend on it.
func TestTransactionValidateOp(t *testing.T) {
	tx := Transaction{
		TxID:       "01H123",
		Timestamp:  1,
		Collection: "users",
		DocID:      "user_1",
		Op:         TxOpUnknown,
		Snapshot:   []byte(`{"name":"Ada"}`),
	}

	if err := tx.Validate(); err != ErrInvalidOp {
		t.Fatalf("expected ErrInvalidOp, got %v", err)
	}
}

// TestNextTxCompletesTheNextTransactionOfAStream pins domain.NextTx, the rule
// every writer of a stream shares (the document writes, the snapshots, the
// resolutions of a sync): the transaction comes back with the given id as
// TxID, the given time in Unix nanoseconds as Timestamp and, in the append
// mode, head as its parent; in the amend mode it has no parent even when
// head is set, since that mode keeps only the newest transaction of a
// stream; any other mode ("", a value that is no mode, the amend mode
// spelled in another case) is append, as NormalizeHistoryMode reads it. A
// stream that does not exist yet (head "") gives no parent in either mode.
// Every other field of the given transaction comes back as given
// (collection, document id, operation, both payloads, schema version), and
// the id, time and parent already in it are replaced. NextTx validates
// nothing, so the input carries both payloads to show that neither is
// dropped.
//
// A rewrite that chained an amend-mode write to its head would name a parent
// that the stream no longer holds, and one that dropped a field would lose
// it from every write.
//
// Time: O(c) | Space: O(1), where c is the number of cases.
func TestNextTxCompletesTheNextTransactionOfAStream(t *testing.T) {
	t.Parallel()
	const (
		id   = "01KDGZ3Q0R8Y6V4T2N5M7K9H1J"
		head = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	)
	now := time.Unix(1700000000, 123456789)
	given := Transaction{
		TxID:          "stale-id",
		Timestamp:     42,
		Collection:    "users",
		DocID:         "u1",
		Op:            TxOpPatch,
		Snapshot:      []byte(`{"name":"Ada"}`),
		Patch:         []byte(`[{"op":"add","path":"/age","value":36}]`),
		ParentHash:    "stale-parent",
		SchemaVersion: "v3",
	}
	cases := []struct {
		name   string
		mode   HistoryMode
		head   string
		parent string
	}{
		{"append", HistoryModeAppend, head, head},
		{"amend", HistoryModeAmend, head, ""},
		{"empty mode is append", "", head, head},
		{"unknown mode is append", "rewrite", head, head},
		{"amend in another case is append", "Amend", head, head},
		{"append, new stream", HistoryModeAppend, "", ""},
		{"amend, new stream", HistoryModeAmend, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := Transaction{
				TxID:          id,
				Timestamp:     1700000000123456789,
				Collection:    "users",
				DocID:         "u1",
				Op:            TxOpPatch,
				Snapshot:      []byte(`{"name":"Ada"}`),
				Patch:         []byte(`[{"op":"add","path":"/age","value":36}]`),
				ParentHash:    tc.parent,
				SchemaVersion: "v3",
			}
			if got := NextTx(given, id, now, tc.head, tc.mode); !reflect.DeepEqual(got, want) {
				t.Fatalf("NextTx(mode %q, head %q) =\n %+v\nwant\n %+v", tc.mode, tc.head, got, want)
			}
		})
	}
}
