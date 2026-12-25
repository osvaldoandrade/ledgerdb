package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/go-git/go-git/v5/storage"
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
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

type ErrorKind string

const (
	KindInternal   ErrorKind = "internal"
	KindValidation ErrorKind = "validation"
	KindNotFound   ErrorKind = "not_found"
	KindConflict   ErrorKind = "conflict"
)

const (
	ExitInternal = 1
	ExitInvalid  = 2
	ExitNotFound = 3
	ExitConflict = 4
)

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

func (e ExitError) Error() string {
	return errorMessage(e)
}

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

	switch {
	case errors.Is(err, docapp.ErrDocNotFound),
		errors.Is(err, docapp.ErrDocDeleted),
		errors.Is(err, docapp.ErrTxNotFound),
		errors.Is(err, inspectapp.ErrBlobNotFound):
		return ExitError{Code: ExitNotFound, Kind: KindNotFound, Err: err}
	case errors.Is(err, domain.ErrHeadChanged),
		errors.Is(err, domain.ErrRemoteChanged),
		errors.Is(err, storage.ErrReferenceHasChanged),
		errors.Is(err, gitrepo.ErrRepoBusy):
		return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err, Retryable: true}
	case errors.Is(err, domain.ErrSyncConflict):
		return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err, Details: syncConflictDetails(err)}
	case errors.Is(err, indexapp.ErrCommitNotFound),
		errors.Is(err, indexapp.ErrMissingDocument),
		errors.Is(err, drapp.ErrIntegrityFailed):
		return ExitError{Code: ExitConflict, Kind: KindConflict, Err: err}
	case errors.Is(err, paths.ErrRepoPathRequired),
		errors.Is(err, repoapp.ErrRepoURLRequired),
		errors.Is(err, repoapp.ErrClonePathRequired),
		errors.Is(err, collectionapp.ErrCollectionRequired),
		errors.Is(err, collectionapp.ErrSchemaPathRequired),
		errors.Is(err, collectionapp.ErrInvalidCollectionName),
		errors.Is(err, collectionapp.ErrSchemaInvalidJSON),
		errors.Is(err, docapp.ErrCollectionRequired),
		errors.Is(err, docapp.ErrInvalidCollection),
		errors.Is(err, docapp.ErrDocIDRequired),
		errors.Is(err, docapp.ErrPayloadRequired),
		errors.Is(err, docapp.ErrTxReferenceRequired),
		errors.Is(err, docapp.ErrTxReferenceAmbiguous),
		errors.Is(err, inspectapp.ErrHashRequired),
		errors.Is(err, inspectapp.ErrInvalidHash),
		errors.Is(err, maintenanceapp.ErrInvalidThreshold),
		errors.Is(err, maintenanceapp.ErrInvalidMax),
		errors.Is(err, indexapp.ErrMergeCommitUnsupported),
		errors.Is(err, indexapp.ErrPatchUnsupported),
		errors.Is(err, indexapp.ErrInvalidInterval),
		errors.Is(err, indexapp.ErrInvalidJitter),
		errors.Is(err, statsapp.ErrRefRequired),
		errors.Is(err, statsapp.ErrInvalidLimit),
		errors.Is(err, domain.ErrTxIDRequired),
		errors.Is(err, domain.ErrTimestampRequired),
		errors.Is(err, domain.ErrCollectionRequired),
		errors.Is(err, domain.ErrDocIDRequired),
		errors.Is(err, domain.ErrInvalidOp),
		errors.Is(err, domain.ErrMissingPayload),
		errors.Is(err, domain.ErrUnexpectedPayload),
		errors.Is(err, domain.ErrMultiplePayloads),
		errors.Is(err, migrateapp.ErrInvalidMigrationName),
		errors.Is(err, migrateapp.ErrTargetNotFound),
		errors.Is(err, migrateapp.ErrAppliedMissing),
		errors.Is(err, ErrScaffoldFileExists),
		errors.Is(err, ErrInvalidScaffoldName),
		errors.Is(err, drapp.ErrInvalidBackup),
		errors.Is(err, drapp.ErrTruncateThresholdRequired),
		errors.Is(err, drapp.ErrTruncateConfirmation),
		errors.Is(err, drapp.ErrInvalidThreshold),
		errors.Is(err, domain.ErrInvalidConflictPolicy),
		errors.Is(err, docapp.ErrSchemaViolation),
		errors.Is(err, docapp.ErrInvalidJSON),
		errors.Is(err, docapp.ErrInvalidPatch),
		errors.Is(err, gitrepo.ErrInvalidDurability),
		errors.Is(err, gitrepo.ErrInvalidPrune),
		errors.Is(err, gitrepo.ErrFormatAmbiguous),
		errors.Is(err, drapp.ErrSidecarPathRequired):
		return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
	case isUsageError(err):
		return ExitError{Code: ExitInvalid, Kind: KindValidation, Err: err}
	default:
		return ExitError{Code: ExitInternal, Kind: KindInternal, Err: err}
	}
}

func ExitCode(err error) int {
	if err == nil {
		return 0
	}
	return NormalizeError(err).Code
}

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

type syncConflictOutput struct {
	Collection string `json:"collection,omitempty"`
	DocID      string `json:"doc_id,omitempty"`
	Stream     string `json:"stream"`
}

func toSyncConflictOutputs(conflicts []domain.SyncConflict) []syncConflictOutput {
	out := make([]syncConflictOutput, 0, len(conflicts))
	for _, c := range conflicts {
		out = append(out, syncConflictOutput{Collection: c.Collection, DocID: c.DocID, Stream: c.Stream})
	}
	return out
}

// syncConflictDetails returns nil (no "details" key) for conflicts without
// per-document data, such as a rejected push.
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
