package domain

import "testing"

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
