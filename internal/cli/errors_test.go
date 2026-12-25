package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestNormalizeError checks the exit code and the kind NormalizeError gives
// a sentinel of each class of the table (not found, conflict, validation)
// and an error of none (internal). Clients branch on both.
func TestNormalizeError(t *testing.T) {
	tests := []struct {
		err      error
		wantCode int
		wantKind ErrorKind
	}{
		{err: docapp.ErrDocNotFound, wantCode: ExitNotFound, wantKind: KindNotFound},
		{err: docapp.ErrTxNotFound, wantCode: ExitNotFound, wantKind: KindNotFound},
		{err: domain.ErrHeadChanged, wantCode: ExitConflict, wantKind: KindConflict},
		{err: domain.ErrSyncConflict, wantCode: ExitConflict, wantKind: KindConflict},
		{err: indexapp.ErrCommitNotFound, wantCode: ExitConflict, wantKind: KindConflict},
		{err: indexapp.ErrMissingDocument, wantCode: ExitConflict, wantKind: KindConflict},
		{err: paths.ErrRepoPathRequired, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: maintenanceapp.ErrInvalidThreshold, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: maintenanceapp.ErrInvalidMax, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: indexapp.ErrMergeCommitUnsupported, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: indexapp.ErrPatchUnsupported, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: indexapp.ErrInvalidInterval, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: indexapp.ErrInvalidJitter, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: docapp.ErrTxReferenceRequired, wantCode: ExitInvalid, wantKind: KindValidation},
		{err: errors.New("boom"), wantCode: ExitInternal, wantKind: KindInternal},
	}

	for _, tt := range tests {
		got := NormalizeError(tt.err)
		if got.Code != tt.wantCode {
			t.Fatalf("expected code %d, got %d for %v", tt.wantCode, got.Code, tt.err)
		}
		if got.Kind != tt.wantKind {
			t.Fatalf("expected kind %s, got %s for %v", tt.wantKind, got.Kind, tt.err)
		}
	}
}

// TestExitCode checks that ExitCode is 0 for no error and the code of an
// ExitError a command chose itself.
func TestExitCode(t *testing.T) {
	if ExitCode(nil) != 0 {
		t.Fatalf("expected ExitCode(nil) == 0")
	}

	custom := ExitError{Code: 9, Kind: KindInternal, Message: "custom"}
	if ExitCode(custom) != 9 {
		t.Fatalf("expected ExitCode(custom) == 9")
	}
}

// TestNormalizeErrorRetryable checks which conflicts are retryable, also
// when wrapped: a stream head, origin or a ref that moved under a
// concurrent writer, and a busy repository, are; a rejected push, a sync
// conflict (the one that carries details), a commit the sidecar does not
// know and failed integrity are not, and neither are a validation and an
// internal error. A client retries on that flag alone.
func TestNormalizeErrorRetryable(t *testing.T) {
	conflict := &domain.SyncConflictError{
		Conflicts: []domain.SyncConflict{{Collection: "users", DocID: "u1", Stream: "users/ab/cd/DOC_x"}},
		Ref:       "refs/ledgerdb/conflicts/20261220T000000.000000000Z",
	}
	tests := []struct {
		name      string
		err       error
		wantCode  int
		wantKind  ErrorKind
		retryable bool
		details   bool
	}{
		{"head changed", domain.ErrHeadChanged, ExitConflict, KindConflict, true, false},
		{"remote changed", fmt.Errorf("sync: %w", domain.ErrRemoteChanged), ExitConflict, KindConflict, true, false},
		// The git adapter returns every lost compare-and-swap on a ref (its
		// own, and go-git's from fetch and push) as an error that matches
		// domain.ErrRefChanged; gitrepo's referr_test.go proves it.
		{"ref lock contention", fmt.Errorf("sync: %w", domain.ErrRefChanged), ExitConflict, KindConflict, true, false},
		{"repo busy", domain.ErrRepoBusy, ExitConflict, KindConflict, true, false},
		{"push rejected", domain.ErrSyncConflict, ExitConflict, KindConflict, false, false},
		{"sync conflict", fmt.Errorf("sync: %w", conflict), ExitConflict, KindConflict, false, true},
		{"commit not found", indexapp.ErrCommitNotFound, ExitConflict, KindConflict, false, false},
		{"integrity", drapp.ErrIntegrityFailed, ExitConflict, KindConflict, false, false},
		{"invalid policy", domain.ErrInvalidConflictPolicy, ExitInvalid, KindValidation, false, false},
		{"internal", errors.New("boom"), ExitInternal, KindInternal, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NormalizeError(tt.err)
			if got.Code != tt.wantCode || got.Kind != tt.wantKind || got.Retryable != tt.retryable {
				t.Fatalf("got code=%d kind=%s retryable=%t, want %d %s %t", got.Code, got.Kind, got.Retryable, tt.wantCode, tt.wantKind, tt.retryable)
			}
			if (got.Details != nil) != tt.details {
				t.Fatalf("details = %#v", got.Details)
			}
		})
	}
}

// TestWriteCLIErrorJSONIncludesRetryableAndDetails checks the error JSON of
// a sync conflict: retryable false, and details with the conflicts ref, the
// local head and every conflicting document (one without a collection
// too); and that an error without details leaves the key out.
func TestWriteCLIErrorJSONIncludesRetryableAndDetails(t *testing.T) {
	conflict := &domain.SyncConflictError{
		Conflicts:  []domain.SyncConflict{{Collection: "users", DocID: "u1", Stream: "users/ab/cd/DOC_x"}, {Stream: "README.md"}},
		Ref:        "refs/ledgerdb/conflicts/20261220T000000.000000000Z",
		LocalHead:  "aaaa",
		RemoteHead: "bbbb",
	}
	var buf bytes.Buffer
	if err := writeCLIError(&buf, NormalizeError(conflict), true); err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(buf.Bytes(), &payload); err != nil {
		t.Fatalf("decode %s: %v", buf.String(), err)
	}
	if payload["kind"] != "conflict" || payload["code"] != float64(ExitConflict) || payload["retryable"] != false {
		t.Fatalf("unexpected payload: %s", buf.String())
	}
	details, ok := payload["details"].(map[string]any)
	if !ok || details["conflicts_ref"] != conflict.Ref || details["local_head"] != "aaaa" {
		t.Fatalf("unexpected details: %s", buf.String())
	}
	docs, ok := details["docs"].([]any)
	if !ok || len(docs) != 2 {
		t.Fatalf("unexpected docs: %s", buf.String())
	}
	first := docs[0].(map[string]any)
	if first["collection"] != "users" || first["doc_id"] != "u1" || first["stream"] != "users/ab/cd/DOC_x" {
		t.Fatalf("unexpected doc: %v", first)
	}

	buf.Reset()
	if err := writeCLIError(&buf, NormalizeError(domain.ErrHeadChanged), true); err != nil {
		t.Fatal(err)
	}
	payload = map[string]any{}
	if err := json.Unmarshal(buf.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["retryable"] != true {
		t.Fatalf("head changed must be retryable: %s", buf.String())
	}
	if _, has := payload["details"]; has {
		t.Fatalf("details must be omitted when empty: %s", buf.String())
	}
}

// TestNormalizeErrorValidationForNewSentinels checks that four sentinels of
// caller mistakes (a schema violation, an invalid durability, an ambiguous
// format, a missing sidecar path) are validation errors (exit 2), not
// retryable, also when wrapped.
func TestNormalizeErrorValidationForNewSentinels(t *testing.T) {
	for _, sentinel := range []error{
		docapp.ErrSchemaViolation,
		domain.ErrInvalidDurability,
		domain.ErrFormatAmbiguous,
		drapp.ErrSidecarPathRequired,
	} {
		got := NormalizeError(fmt.Errorf("wrapped: %w", sentinel))
		if got.Code != ExitInvalid || got.Kind != KindValidation || got.Retryable {
			t.Errorf("%v: got code=%d kind=%s retryable=%v, want validation exit 2", sentinel, got.Code, got.Kind, got.Retryable)
		}
	}
}
