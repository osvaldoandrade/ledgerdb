package integrity

import (
	"context"
	"errors"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// The ports of VerifyService and the vocabulary of its results. The git
// adapter implements the store, bound to the repository the service is
// bound to, so none of its methods takes a repository path; the codecs come
// in a chain.Codecs that the composition root builds once per process. The
// store is called from the goroutine that runs Verify only; the codecs are
// called from several workers at once and must be safe for that.

// Store is what a verify reads and records through: a single pass over one
// snapshot of main that reads every stream (or only the streams changed
// since a commit), and the refs that record the last verified commit
// (refs/ledgerdb/*).
type Store interface {
	// ScanStreams calls fn once per stream, in any order, and returns what
	// it scanned. fn runs while the store holds the repository handle and
	// must not call back into the store; it may block (VerifyService hands
	// streams to a worker pool through it). fn's error ends the scan and is
	// returned as it is.
	ScanStreams(ctx context.Context, opts ScanOptions, fn func(StreamData) error) (ScanResult, error)
	// ReadLedgerRef returns the commit a refs/ledgerdb/* ref points to, or ""
	// when it does not exist.
	ReadLedgerRef(ctx context.Context, name string) (string, error)
	// UpdateLedgerRef moves the ref from expected ("" = must not exist) to
	// next. It returns false without error when another writer moved it
	// first.
	UpdateLedgerRef(ctx context.Context, name, expected, next string) (bool, error)
}

// ScanOptions selects the streams a scan delivers.
type ScanOptions struct {
	// Since restricts the scan to streams whose documents/ subtree (and, with
	// IncludeState, state/ subtree) differs between this commit and main.
	// Streams are content addressed, so an unchanged subtree is still valid.
	// Empty scans every stream. Unresolvable commits fail with an error
	// wrapping ErrBaseCommitNotFound.
	Since string
	// IncludeState also reads each stream's state/ entry.
	IncludeState bool
}

// ScanResult identifies what a scan read.
type ScanResult struct {
	// Commit is the main commit that was scanned ("" for an empty repository).
	Commit string
	// Since is the resolved base commit of an incremental scan.
	Since string
}

// StreamData is everything verification needs about one stream. Read failures
// are reported per stream so one unreadable stream never hides the others.
type StreamData struct {
	// Path is the stream's path, e.g. "documents/users/DOC_<hash>".
	Path string
	// HeadHash is the content hash of the tx HEAD points to; empty when the
	// stream has no HEAD.
	HeadHash string
	// HeadErr is why HEAD could not be read; it becomes a
	// chain.IssueHeadRead.
	HeadErr error
	// Txs are the transaction files of the stream.
	Txs []chain.TxBlob
	// TxsErr is why they could not be read; it becomes a chain.IssueTxRead.
	TxsErr error
	// State is the tx the state/ HEAD points to; nil when the document has no
	// state entry or the scan did not include state.
	State *chain.TxBlob
	// StateErr is why the state entry could not be read; a deep verify
	// reports it as a chain.IssueStateMismatch.
	StateErr error
}

// Verification modes reported in VerifyResult.Mode. They are values of the
// JSON output of `integrity verify`, so they never change.
const (
	// ModeFull: every stream was verified.
	ModeFull = "full"
	// ModeIncremental: the streams changed since VerifiedRef (or
	// VerifiedDeepRef) were verified, every stream on a first run.
	ModeIncremental = "incremental"
	// ModeSince: the streams changed since VerifyOptions.Since were verified.
	ModeSince = "since"
)

// Refs recording the last commit an incremental verify proved valid. Shallow
// and deep runs keep separate refs so a shallow run never lets a later deep
// run skip streams that were never rebuilt.
const (
	VerifiedRef     = "refs/ledgerdb/verified"
	VerifiedDeepRef = "refs/ledgerdb/verified-deep"
)

// The errors of Verify a caller can match with errors.Is.
var (
	// ErrBaseCommitNotFound reports a Since commit that cannot be resolved.
	// The CLI reports it as a usage error; an incremental verify recovers
	// from it by verifying everything.
	ErrBaseCommitNotFound = errors.New("base commit not found")
	// ErrIncrementalUnsupported reports a store that cannot select the
	// streams changed since a commit, or keep the verified refs, returned as
	// it is or wrapped by Verify. No production store returns it: the git
	// store scans and keeps refs. It stays because the tests' adapter of a
	// plain store returns it, and TestVerifyOptionValidation pins it.
	ErrIncrementalUnsupported = errors.New("store does not support incremental verification")
	// ErrConflictingOptions reports Incremental combined with Since.
	ErrConflictingOptions = errors.New("incremental and since cannot be combined")
	// ErrWorkerPanic reports that verifying a stream panicked: a defect of
	// this program or of a codec, never the state of the repository. Verify
	// returns it wrapped, followed by the stream, the value of the panic
	// (which errors.Is and errors.As reach when it is an error) and the
	// stack of the worker, instead of letting the panic end the process.
	ErrWorkerPanic = errors.New("verify worker panicked")
)

// VerifyOptions controls VerifyService.Verify.
type VerifyOptions struct {
	// Deep replays every patch and compares the rebuilt head document with
	// the state/ snapshot.
	Deep bool
	// Incremental verifies only the streams changed since the commit recorded
	// in VerifiedRef (VerifiedDeepRef with Deep) and advances that ref when no
	// issue is found. Without a recorded commit it verifies everything.
	Incremental bool
	// Since verifies only the streams changed since this commit and leaves
	// the verified refs untouched. Blanks around it are ignored.
	Since string
	// Workers bounds the goroutines that decode, hash and rebuild streams.
	// Zero or less uses GOMAXPROCS.
	Workers int
}

// Validate checks that the options ask for one scope: a full verify, an
// incremental one or one since a commit. Verify calls it first, and a
// driver that words the mistake for its user (the CLI names its flags)
// calls it before.
//
// Errors: ErrConflictingOptions, itself, for Incremental together with a
// Since that is not blank.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(1), where n is the length of Since.
func (o VerifyOptions) Validate() error {
	if o.Incremental && strings.TrimSpace(o.Since) != "" {
		return ErrConflictingOptions
	}
	return nil
}

// VerifyResult is the report of VerifyService.Verify. Every verified stream
// counts once in Streams, and either in Valid or with its issues in Issues.
type VerifyResult struct {
	// Streams is the number of streams verified: every stream of a full
	// verify, the changed ones otherwise.
	Streams int
	// Valid is the number of streams without issue.
	Valid int
	// Issues lists the issues found, ordered by stream path; the issues of
	// one stream keep the order of the checks. A stream gets at most one of
	// the codes chain.IssueHeadRead to chain.IssueChain, the first that
	// applies in that order, and then nothing else;
	// chain.IssueStreamMismatch, chain.IssueOrphanTx, chain.IssueRehydrate
	// and chain.IssueStateMismatch add up, each at most once, in that
	// order.
	Issues []chain.Issue
	// Mode is ModeFull, ModeIncremental or ModeSince.
	Mode string
	// BaseCommit is the commit changes were computed from (empty for a full
	// verify, including the first incremental run).
	BaseCommit string
	// Commit is the main commit that was verified.
	Commit string
	// VerifiedRef is the ref an incremental verify read and advances.
	VerifiedRef string
	// RefUpdated reports that VerifiedRef was moved to Commit by this run.
	RefUpdated bool
}
