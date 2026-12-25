package ledgerdbsdk

import (
	"context"
	"errors"
	"testing"
)

// TestInvalidInputErrorsAreExported checks that callers can tell a payload
// or patch they got wrong from a storage failure with errors.Is: a payload
// or a patch that is not JSON matches ErrInvalidJSON, a patch that does not
// apply ErrInvalidPatch, and a write whose context is canceled matches
// context.Canceled and not ErrInvalidJSON. Retrying a bad input never
// helps, so a caller must be able to tell it from a failure that retrying
// can fix.
func TestInvalidInputErrorsAreExported(t *testing.T) {
	ctx := context.Background()
	client := newMaintenanceTestClient(t)
	if _, err := client.Put(ctx, "tasks", "t1", []byte(`{"status":"todo"}`)); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := client.Put(ctx, "tasks", "t2", []byte(`{bad`)); !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("put of invalid JSON: got %v, want ErrInvalidJSON", err)
	}
	if _, err := client.Patch(ctx, "tasks", "t1", []byte(`[{"op":`)); !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("patch that is not JSON: got %v, want ErrInvalidJSON", err)
	}
	if _, err := client.Patch(ctx, "tasks", "t1", []byte(`[{"op":"replace","path":"/missing","value":1}]`)); !errors.Is(err, ErrInvalidPatch) {
		t.Fatalf("patch that does not apply: got %v, want ErrInvalidPatch", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := client.Put(canceled, "tasks", "t3", []byte(`{"a":1}`)); errors.Is(err, ErrInvalidJSON) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled put: got %v, want context.Canceled and not ErrInvalidJSON", err)
	}
}
