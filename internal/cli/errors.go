package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ErrorKind names the class of a failure in the error JSON ("kind") and in
// the text prefix "Error (<kind>)".
type ErrorKind string

// The kinds of failure; the CLI reference documents them.
const (
	KindInternal   ErrorKind = "internal"
	KindValidation ErrorKind = "validation"
	KindNotFound   ErrorKind = "not_found"
	KindConflict   ErrorKind = "conflict"
)

// The exit codes of a failure; the CLI reference documents them. doctor
// reuses 1 and 2 for its warn and critical reports.
const (
	ExitInternal = 1
	ExitInvalid  = 2
	ExitNotFound = 3
	ExitConflict = 4
)

// ExitError is a failure as the CLI reports it: its exit code, its kind, the
// message printed, and what the error JSON adds.
//
// Invariants: a Code of 0 is read as ExitInternal by NormalizeError.
type ExitError struct {
	Code    int
	Kind    ErrorKind
	Message string
	Err     error
	// Retryable reports that running the same command again can succeed
	// without changing anything: lock contention or a ref that moved under a
	// concurrent writer. Conflicts that need a decision are not retryable.
	Retryable bool
	// Details carries structured data for errors that have it (sync
	// conflicts list the documents and the ref preserving local commits).
	Details any
}

// Error returns the message the CLI prints for e (see errorMessage).
func (e ExitError) Error() string {
	return errorMessage(e)
}

// errorClass is how the CLI reports the errors of a group of sentinels: the
// exit code, the kind, whether running the same command again can succeed,
// and, for sync conflicts, the structured details of the error JSON.
type errorClass struct {
	code      int
	kind      ErrorKind
	retryable bool
	details   func(error) any
	sentinels []*error
}

// errorClasses classifies errors by the sentinels of the domain, of the use
// cases and of the CLI itself, in order: the first class with a sentinel
// that errors.Is matches decides, so an error that wraps two sentinels gets
// the class listed first. It is never written.
//
// Why only sentinels: the adapters wrap their failures so that errors.Is
// matches a domain error (a lost compare-and-swap on a ref matches
// domain.ErrRefChanged, invalid SQL domain.ErrInvalidSQL), so the driving
// adapter never names the errors of a driven one.
//
// Why it holds the addresses of the sentinels and not their values: an
// address is known when the program is linked, so the linker writes the
// whole table into the binary and nothing runs for it at start-up. Values
// would be copied by an init function that reads the sentinels of a dozen
// packages on every run, failing or not, which raised the peak memory of
// one-shot commands. The values are read when an error is classified, after
// every package has initialized its sentinels.
var errorClasses = []errorClass{
	{code: ExitNotFound, kind: KindNotFound, sentinels: []*error{
		&docapp.ErrDocNotFound,
		&docapp.ErrDocDeleted,
		&docapp.ErrTxNotFound,
		&inspectapp.ErrBlobNotFound,
	}},
	{code: ExitConflict, kind: KindConflict, retryable: true, sentinels: []*error{
		&domain.ErrHeadChanged,
		&domain.ErrRemoteChanged,
		&domain.ErrRefChanged,
		&domain.ErrRepoBusy,
	}},
	{code: ExitConflict, kind: KindConflict, details: syncConflictDetails, sentinels: []*error{
		&domain.ErrSyncConflict,
	}},
	{code: ExitConflict, kind: KindConflict, sentinels: []*error{
		&indexapp.ErrCommitNotFound,
		&indexapp.ErrMissingDocument,
		&drapp.ErrIntegrityFailed,
	}},
	{code: ExitInvalid, kind: KindValidation, sentinels: []*error{
		&paths.ErrRepoPathRequired,
		&repoapp.ErrRepoURLRequired,
		&repoapp.ErrClonePathRequired,
		&collectionapp.ErrCollectionRequired,
		&collectionapp.ErrSchemaPathRequired,
		&collectionapp.ErrInvalidCollectionName,
		&collectionapp.ErrSchemaInvalidJSON,
		&docapp.ErrCollectionRequired,
		&docapp.ErrInvalidCollection,
		&docapp.ErrDocIDRequired,
		&docapp.ErrPayloadRequired,
		&docapp.ErrTxReferenceRequired,
		&docapp.ErrTxReferenceAmbiguous,
		&inspectapp.ErrHashRequired,
		&inspectapp.ErrInvalidHash,
		&maintenanceapp.ErrInvalidThreshold,
		&maintenanceapp.ErrInvalidMax,
		&indexapp.ErrMergeCommitUnsupported,
		&indexapp.ErrPatchUnsupported,
		&indexapp.ErrInvalidInterval,
		&indexapp.ErrInvalidJitter,
		&statsapp.ErrRefRequired,
		&statsapp.ErrInvalidLimit,
		&domain.ErrTxIDRequired,
		&domain.ErrTimestampRequired,
		&domain.ErrCollectionRequired,
		&domain.ErrDocIDRequired,
		&domain.ErrInvalidOp,
		&domain.ErrMissingPayload,
		&domain.ErrUnexpectedPayload,
		&domain.ErrMultiplePayloads,
		&migrateapp.ErrInvalidMigrationName,
		&migrateapp.ErrTargetNotFound,
		&migrateapp.ErrAppliedMissing,
		&ErrScaffoldFileExists,
		&ErrInvalidScaffoldName,
		&drapp.ErrInvalidBackup,
		&drapp.ErrTruncateThresholdRequired,
		&drapp.ErrTruncateConfirmation,
		&drapp.ErrInvalidThreshold,
		&domain.ErrInvalidConflictPolicy,
		&docapp.ErrSchemaViolation,
		&docapp.ErrInvalidJSON,
		&docapp.ErrInvalidPatch,
		&domain.ErrInvalidDurability,
		&domain.ErrInvalidPrune,
		&domain.ErrFormatAmbiguous,
		&drapp.ErrSidecarPathRequired,
		&domain.ErrInvalidSQL,
	}},
}

// NormalizeError returns how the CLI reports err: an ExitError err already
// is (with a Code of 0 read as ExitInternal), else the class of the first
// sentinel of errorClasses that err matches, else a validation error for an
// invocation mistake (isUsageError), else an internal error. The zero
// ExitError, with Code 0, stands for a nil err.
//
// Guarantees: Err is err itself, so the message is err's text.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(s·w) | Space: O(1), where s is the number of sentinels of the
// table and w the depth of err's wrapping, which each errors.Is walks.
func NormalizeError(err error) ExitError {
	if err == nil {
		return ExitError{Code: 0}
	}
	var exitErr ExitError
	if errors.As(err, &exitErr) {
		if exitErr.Code == 0 {
			exitErr.Code = ExitInternal
		}
		return exitErr
	}
	for _, class := range errorClasses {
		for _, sentinel := range class.sentinels {
			if !errors.Is(err, *sentinel) {
				continue
			}
			out := ExitError{Code: class.code, Kind: class.kind, Err: err, Retryable: class.retryable}
			if class.details != nil {
				out.Details = class.details(err)
			}
			return out
		}
	}
	if isUsageError(err) {
		return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
	}
	return ExitError{Code: ExitInternal, Kind: KindInternal, Err: err}
}

// ExitCode returns the exit code the CLI ends with for err, 0 for nil.
//
// Concurrency: pure; safe from any goroutine.
func ExitCode(err error) int {
	if err == nil {
		return 0
	}
	return NormalizeError(err).Code
}

// writeCLIError writes exitErr to w the way the CLI reports a failure: with
// asJSON one indented JSON object {"code", "kind", "message", "retryable",
// "details"}, else the line "Error (<kind>): <message>", whose prefix is red
// on a terminal. A Code of 0 writes nothing.
//
// Errors: the writer's.
func writeCLIError(w io.Writer, exitErr ExitError, asJSON bool) error {
	if exitErr.Code == 0 {
		return nil
	}
	message := errorMessage(exitErr)
	if asJSON {
		payload := struct {
			Code      int    `json:"code"`
			Kind      string `json:"kind"`
			Message   string `json:"message"`
			Retryable bool   `json:"retryable"`
			Details   any    `json:"details,omitempty"`
		}{
			Code:      exitErr.Code,
			Kind:      string(exitErr.Kind),
			Message:   message,
			Retryable: exitErr.Retryable,
			Details:   exitErr.Details,
		}
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(w, false)
	prefix := "Error"
	if exitErr.Kind != "" {
		prefix = fmt.Sprintf("Error (%s)", exitErr.Kind)
	}
	prefix = ui.err(prefix)
	_, err := fmt.Fprintf(w, "%s: %s\n", prefix, message)
	return err
}

// errorMessage returns the message of exitErr: Message when set, else the
// text of Err, else "unknown error".
func errorMessage(exitErr ExitError) string {
	if exitErr.Message != "" {
		return exitErr.Message
	}
	if exitErr.Err != nil {
		return exitErr.Err.Error()
	}
	return "unknown error"
}

// syncConflictDetailsOutput is the error JSON "details" of a sync conflict.
type syncConflictDetailsOutput struct {
	Docs         []syncConflictOutput `json:"docs"`
	ConflictsRef string               `json:"conflicts_ref,omitempty"`
	LocalHead    string               `json:"local_head,omitempty"`
	RemoteHead   string               `json:"remote_head,omitempty"`
}

// syncConflictOutput is one conflicting document in the JSON of sync and of
// its error.
type syncConflictOutput struct {
	Collection string `json:"collection,omitempty"`
	DocID      string `json:"doc_id,omitempty"`
	Stream     string `json:"stream"`
}

// toSyncConflictOutputs returns the JSON form of conflicts, an empty slice
// (never nil) when there is none.
//
// Time: O(n) | Space: O(n), where n is len(conflicts).
func toSyncConflictOutputs(conflicts []domain.SyncConflict) []syncConflictOutput {
	out := make([]syncConflictOutput, 0, len(conflicts))
	for _, c := range conflicts {
		out = append(out, syncConflictOutput{Collection: c.Collection, DocID: c.DocID, Stream: c.Stream})
	}
	return out
}

// syncConflictDetails returns the "details" of a sync conflict error, or nil
// (no "details" key) for conflicts without per-document data, such as a
// rejected push.
//
// Time: O(n) | Space: O(n), where n is the number of conflicts.
func syncConflictDetails(err error) any {
	var conflict *domain.SyncConflictError
	if !errors.As(err, &conflict) {
		return nil
	}
	return syncConflictDetailsOutput{
		Docs:         toSyncConflictOutputs(conflict.Conflicts),
		ConflictsRef: conflict.Ref,
		LocalHead:    conflict.LocalHead,
		RemoteHead:   conflict.RemoteHead,
	}
}
