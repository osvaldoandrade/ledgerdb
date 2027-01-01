package cli

import (
	"context"
	"errors"
	"io"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	drapp "github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ErrorKind names the class of a failure: the "kind" of the error JSON and
// the text prefix "Error (<kind>)". The CLI reference lists the kinds and the
// SDKs that drive the CLI match them, so their texts never change.
type ErrorKind string

// The kinds of failure: a fault of LedgerDB or of what it runs on (the file
// system, git, a remote), a mistake of the caller, something that does not
// exist, and a state of the repository that stops the operation (a concurrent
// writer, a sync conflict, a broken chain).
const (
	KindInternal   ErrorKind = "internal"
	KindValidation ErrorKind = "validation"
	KindNotFound   ErrorKind = "not_found"
	KindConflict   ErrorKind = "conflict"
)

// The exit codes of a failure, one per kind; the CLI reference documents
// them. doctor reuses 1 and 2 for its warn and critical reports
// (exitStatusError).
const (
	ExitInternal = 1
	ExitInvalid  = 2
	ExitNotFound = 3
	ExitConflict = 4
)

// ExitError is a failure as the CLI reports it: its exit code, its kind, the
// message printed, and what the error JSON adds. A command returns one to
// choose its exit code and kind itself; NormalizeError makes one of any other
// error.
//
// Invariants: a Code of 0 is read as ExitInternal by NormalizeError, and
// writeCLIError writes nothing for it. It has no Unwrap, so errors.Is does
// not match Err through it: an ExitError is reported by its own fields,
// whatever it wraps.
type ExitError struct {
	// Code is the exit code of the process.
	Code int
	// Kind is "" only for an error a command built without one: its text
	// line then starts with "Error" alone.
	Kind ErrorKind
	// Message, when set, is printed instead of the text of Err.
	Message string
	// Err is the failure, whose text is the message otherwise.
	Err error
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

// errorClass is how the CLI reports the errors that match one of a group of
// sentinels: the exit code, the kind, whether running the same command again
// can succeed, and, for sync conflicts, the structured details of the error
// JSON.
//
// Invariants: sentinels holds the addresses of package-level sentinel
// errors, which their packages never reassign.
type errorClass struct {
	code      int
	kind      ErrorKind
	retryable bool
	details   func(error) any // nil: the error JSON has no "details"
	sentinels []*error
}

// errorClasses classifies errors by the sentinels of the domain, of the use
// cases and of the CLI itself, in order: the first class with a sentinel
// that errors.Is matches decides, so an error that wraps two sentinels gets
// the class listed first. An error that matches none is an internal error
// (classify), unless it is marked as an invocation mistake (usageError) or
// carries its class itself (ExitError: the mistakes a command finds in its
// flags, which belong to no use case).
//
// The last two classes report as the default does, exit 1 and kind
// internal, and say why. The faults are named so that no later sentinel
// claims them: a panic of a worker, a watch that gave up (its last failure
// decides when it has a class of its own), a command ended by its context.
// The compatibility class holds what are mistakes of the caller by their
// meaning and would be validation errors (exit 2) were their exit code not
// pinned at 1 by the characterization of the CLI and relied on by its
// clients: a commit batch size below one, a cursor that is not one. Other
// pinned ones have no sentinel the CLI may name and stay with the default
// for the same reason: a repository that already exists, a metrics address
// that is not loopback.
//
// The first class is the write that is committed although it failed: its
// last flush to the device did not succeed. It reports as a fault, exit 1
// and kind internal, as it did before it had a class, and is never
// retryable: running the command again would apply the write a second
// time. Its details say that it is committed, and carry the commit and the
// transaction id when the error brings them (committedDetails). It is
// listed first so that whatever the flush failed with, no other class
// reports the write as something a second run can settle.
//
// Invariants: never written.
// Why only sentinels: the adapters wrap their failures so that errors.Is
// matches a domain error (a lost compare-and-swap on a ref matches
// domain.ErrRefChanged, invalid SQL domain.ErrInvalidSQL), so the driving
// adapter never names the errors of a driven one.
// Why it holds the addresses of the sentinels and not their values: an
// address is known when the program is linked, so the linker writes the
// whole table into the binary and nothing runs for it at start-up. Values
// would be copied by an init function that reads the sentinels of a dozen
// packages on every run, failing or not, which raises the peak memory of
// one-shot commands. The values are read when an error is classified, after
// every package has initialized its sentinels.
var errorClasses = []errorClass{
	{code: ExitInternal, kind: KindInternal, details: committedDetails, sentinels: []*error{
		&domain.ErrDurabilityUnknown,
	}},
	{code: ExitNotFound, kind: KindNotFound, sentinels: []*error{
		&domain.ErrDocNotFound,
		&docapp.ErrDocDeleted,
		&docapp.ErrTxNotFound,
		&inspectapp.ErrBlobNotFound,
	}},
	{code: ExitConflict, kind: KindConflict, retryable: true, sentinels: []*error{
		&domain.ErrHeadChanged,
		&domain.ErrRemoteChanged,
		&domain.ErrRefChanged,
		&domain.ErrRepoBusy,
		&indexapp.ErrStateChanged,
	}},
	{code: ExitConflict, kind: KindConflict, details: syncConflictDetails, sentinels: []*error{
		&domain.ErrSyncConflict,
	}},
	{code: ExitConflict, kind: KindConflict, sentinels: []*error{
		&indexapp.ErrCommitNotFound,
		&indexapp.ErrMissingDocument,
		&drapp.ErrIntegrityFailed,
		&maintenanceapp.ErrFsckFailed,
		&repoapp.ErrRepairNeedsForce,
	}},
	// A damaged stream. Before the mistakes of the caller: an invalid stored
	// transaction wraps the domain's reason (chain.ErrInvalidTx).
	{code: ExitConflict, kind: KindConflict, sentinels: []*error{
		&chain.ErrDecode,
		&chain.ErrInvalidTx,
		&chain.ErrDuplicateHash,
		&chain.ErrCycle,
		&chain.ErrMissingTx,
		&chain.ErrNoTxs,
		&domain.ErrHeadTxMissing,
		&docapp.ErrPatchUnsupported,
	}},
	{code: ExitInvalid, kind: KindValidation, sentinels: []*error{
		&domain.ErrRepoPathRequired,
		&repoapp.ErrRepoURLRequired,
		&repoapp.ErrClonePathRequired,
		&collectionapp.ErrCollectionRequired,
		&collectionapp.ErrSchemaPathRequired,
		&domain.ErrInvalidCollectionName,
		&collectionapp.ErrSchemaInvalidJSON,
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
		&collectionapp.ErrScaffoldFileExists,
		&collectionapp.ErrInvalidScaffoldName,
		&drapp.ErrInvalidBackup,
		&truncateapp.ErrTruncateThresholdRequired,
		&truncateapp.ErrTruncateConfirmation,
		&truncateapp.ErrInvalidThreshold,
		&domain.ErrInvalidConflictPolicy,
		&docapp.ErrSchemaViolation,
		&docapp.ErrInvalidJSON,
		&docapp.ErrInvalidPatch,
		&domain.ErrInvalidDurability,
		&domain.ErrInvalidPrune,
		&domain.ErrFormatAmbiguous,
		&drapp.ErrSidecarPathRequired,
		&domain.ErrInvalidSQL,
		&integrityapp.ErrBaseCommitNotFound,
		&queryapp.ErrQueryRequired,
		&repoapp.ErrRepairNeedsFormat,
	}},
	// Faults, named.
	{code: ExitInternal, kind: KindInternal, sentinels: []*error{
		&integrityapp.ErrWorkerPanic,
		&indexapp.ErrWatchGaveUp,
		&context.Canceled,
		&context.DeadlineExceeded,
	}},
	// Compatibility: mistakes of the caller whose exit code 1 is pinned.
	{code: ExitInternal, kind: KindInternal, sentinels: []*error{
		&indexapp.ErrInvalidBatchCommits,
		&docapp.ErrInvalidCursor,
	}},
}

// NormalizeError returns how the CLI reports err: the ExitError err is or
// wraps (with a Code of 0 read as ExitInternal), else the class classify
// gives it. The zero ExitError, with Code 0, stands for a nil err.
//
// An error of a write that is committed while the sync after it failed (a
// *remoteapp.UnpublishedError) keeps the exit code and the kind of the
// error of the sync, which it reads and matches as, and is never
// retryable, whatever that class says: running the command again would
// apply the write a second time. Its details say so (unpublishedDetails).
//
// Guarantees: the result of a classified error has Err set to err itself, so
// its message is err's text.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(s·w) | Space: O(1), plus the details of a sync conflict, where s is
// the number of sentinels of errorClasses and w the depth of err's wrapping,
// which each errors.Is walks.
func NormalizeError(err error) ExitError {
	if err == nil {
		return ExitError{}
	}
	var exitErr ExitError
	if errors.As(err, &exitErr) {
		if exitErr.Code == 0 {
			exitErr.Code = ExitInternal
		}
		return exitErr
	}
	out := classify(err)
	var unpublished *remoteapp.UnpublishedError
	if errors.As(err, &unpublished) {
		out.Retryable, out.Details = false, unpublishedDetails(unpublished)
	}
	return out
}

// classify returns the class of err by errorClasses: that of the first
// sentinel err matches, else a validation error for an invocation mistake
// (isUsageError), else an internal error.
//
// Requires: err is not nil and holds no ExitError.
// Guarantees: Err is err itself, and Message is empty: a command that words
// the error for its flags sets it on the result.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(s·w) | Space: O(1), plus the details of a sync conflict, where s
// is the number of sentinels of errorClasses and w the depth of err's
// wrapping, which each errors.Is walks.
func classify(err error) ExitError {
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
		return validationError(err)
	}
	return ExitError{Code: ExitInternal, Kind: KindInternal, Err: err}
}

// validationError reports err, a mistake a command found in its flags or
// its input once cobra had parsed them, and that no sentinel of
// errorClasses names (a flag value out of range, two flags that exclude each
// other, a layout that does not exist), as a validation error: exit 2, kind
// validation, message err's text.
//
// Concurrency: pure; safe from any goroutine.
// Why an ExitError: it carries its class itself, so these mistakes need no
// sentinel in the shared table of errorClasses. Why not usageError: that
// one marks what cobra refused before the command ran, where --json may not
// have been read yet (exitCodeFor).
func validationError(err error) ExitError {
	return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
}

// ExitCode returns the exit code the CLI ends with for err, 0 for nil. Only
// tests call it: TestExitCode pins it, and they read the code of an error
// through it.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: see NormalizeError.
func ExitCode(err error) int {
	return NormalizeError(err).Code
}

// writeCLIError writes exitErr to w the way the CLI reports a failure: with
// asJSON one indented JSON object {"code", "kind", "message", "retryable",
// "details"} (details only when set), else the line "Error (<kind>):
// <message>", whose prefix is red on a terminal, in the environment env
// reads (colorEnabled). A Code of 0 writes nothing.
//
// Requires: env is not nil unless asJSON is set.
// Guarantees: one write to w.
// Errors: the writer's; encoding/json's for details it cannot encode.
//
// Time: O(m + d) | Space: O(m + d), plus a stat system call for a text line
// to a file, where m is the length of the message and d the size of the
// details.
func writeCLIError(w io.Writer, exitErr ExitError, asJSON bool, env func(string) string) error {
	if exitErr.Code == 0 {
		return nil
	}
	message := errorMessage(exitErr)
	if asJSON {
		return writeJSON(w, struct {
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
		})
	}
	prefix := "Error"
	if exitErr.Kind != "" {
		prefix += " (" + string(exitErr.Kind) + ")"
	}
	_, err := io.WriteString(w, newRenderer(w, false, env).err(prefix)+": "+message+"\n")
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

// syncConflictDetailsOutput is the "details" of the error JSON of a sync
// conflict: the documents both sides changed, the ref that preserves the
// local commits, and the two heads.
type syncConflictDetailsOutput struct {
	Docs         []syncConflictOutput `json:"docs"`
	ConflictsRef string               `json:"conflicts_ref,omitempty"`
	LocalHead    string               `json:"local_head,omitempty"`
	RemoteHead   string               `json:"remote_head,omitempty"`
}

// syncConflictOutput is one conflicting document in the JSON of sync and of
// its error: its collection and id when its path names them, and the path of
// its stream.
type syncConflictOutput struct {
	Collection string `json:"collection,omitempty"`
	DocID      string `json:"doc_id,omitempty"`
	Stream     string `json:"stream"`
}

// toSyncConflictOutputs returns the JSON form of conflicts, an empty slice
// (never nil, so it encodes as []) when there is none.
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
// (no "details" key) for a conflict without per-document data, such as a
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

// unpublishedDetailsOutput is the "details" of the error JSON of a write
// that is committed locally although its command failed: the sync after it
// failed, or its own last flush to the device did. It says that the write
// is committed, the commit, the id of its transaction, and, when the sync
// stopped on a conflict, the fields of that conflict as the error of `sync`
// reports them.
type unpublishedDetailsOutput struct {
	Committed bool   `json:"committed"`
	Commit    string `json:"commit,omitempty"`
	TxID      string `json:"tx_id,omitempty"`
	*syncConflictDetailsOutput
}

// committedDetails returns the "details" of err, the error of a write that
// is committed while its last flush to the device failed
// (domain.ErrDurabilityUnknown): {"committed": true}, with "commit" and
// "tx_id" when the error carries the result of the write (*committedError:
// the write of one document), in the fields a write that is committed and
// not published reports them in (unpublishedDetailsOutput).
//
// Time: O(w) | Space: O(1), where w is the depth of err's wrapping.
func committedDetails(err error) any {
	out := unpublishedDetailsOutput{Committed: true}
	var committed *committedError
	if errors.As(err, &committed) {
		out.Commit, out.TxID = committed.result.CommitHash, committed.result.TxID
	}
	return out
}

// unpublishedDetails returns the "details" of err, the error of a write
// that is committed and not published: {"committed": true, "commit",
// "tx_id"}, with the details of the sync conflict next to them when the
// sync stopped on one.
//
// Time: O(n) | Space: O(n), where n is the number of conflicts.
func unpublishedDetails(err *remoteapp.UnpublishedError) any {
	out := unpublishedDetailsOutput{Committed: true, Commit: err.Commit, TxID: err.TxID}
	if conflict, ok := syncConflictDetails(err).(syncConflictDetailsOutput); ok {
		out.syncConflictDetailsOutput = &conflict
	}
	return out
}
