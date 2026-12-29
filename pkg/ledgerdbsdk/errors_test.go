package ledgerdbsdk

import (
	"errors"
	"testing"
)

// TestSyncConflictErrorWithoutCause checks a *SyncConflictError a caller
// built itself, which has no cause: Error must answer, with the text of
// ErrSyncConflict, the sentinel the error matches, and Unwrap must return
// nil. The fields are exported, so a caller can make one, and printing it
// used to panic on the nil cause.
func TestSyncConflictErrorWithoutCause(t *testing.T) {
	for _, err := range []*SyncConflictError{
		{},
		{Conflicts: []SyncConflict{{Collection: "users", DocID: "u1"}}, Ref: "refs/ledgerdb/conflicts/x"},
	} {
		if got := err.Error(); got != "ledgerdb-sdk: sync conflict" {
			t.Errorf("Error() = %q, want the text of ErrSyncConflict", got)
		}
		if !errors.Is(err, ErrSyncConflict) {
			t.Errorf("errors.Is(%v, ErrSyncConflict) = false", err)
		}
		if cause := err.Unwrap(); cause != nil {
			t.Errorf("Unwrap() = %v, want nil", cause)
		}
	}
}
