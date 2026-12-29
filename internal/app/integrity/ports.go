package integrity

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The ports of VerifyService and the vocabulary of its results. The git
// adapter implements the stores and their optional capabilities
// (StreamScanner, RefStore, LoadHeadTx), internal/infra the codecs. The
// stores are bound to the repository the service is bound to, so none of
// their methods takes a repository path. The stores are called from the
// goroutine that runs Verify only; the codecs are called from several
// workers at once and must be safe for that.

// StreamLister lists the document streams of its repository.
type StreamLister interface {
	// ListDocStreams returns the path of every document stream on the main
	// branch (e.g. "documents/users/DOC_<hash>"); an empty repository has
	// none.
	ListDocStreams(ctx context.Context) ([]string, error)
}

// ReadStore reads one document stream of its repository.
type ReadStore interface {
	// LoadStreamHead returns the content hash of the transaction the stream's
	// HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// LoadStreamTxs returns every transaction file of the stream.
	LoadStreamTxs(ctx context.Context, streamPath string) ([]doc.TxBlob, error)
}

// StreamScanner is an optional store capability: read every stream (or only
// the streams changed since a commit) in a single pass over one snapshot of
// main. VerifyService uses it when the store passed as ReadStore (or
// StreamLister) implements it; other stores are read stream by stream with
// ListDocStreams + LoadStreamHead + LoadStreamTxs, which cannot verify
// incrementally.
type StreamScanner interface {
	// ScanStreams calls fn once per stream, in any order, and returns what
	// it scanned. fn runs while the store holds the repository handle and
	// must not call back into the store; it may block (VerifyService hands
	// streams to a worker pool through it). fn's error ends the scan and is
	// returned as it is.
	ScanStreams(ctx context.Context, opts ScanOptions, fn func(StreamData) error) (ScanResult, error)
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
	// HeadErr is why HEAD could not be read; it becomes an IssueHeadRead.
	HeadErr error
	// Txs are the transaction files of the stream.
	Txs []doc.TxBlob
	// TxsErr is why they could not be read; it becomes an IssueTxRead.
	TxsErr error
	// State is the tx the state/ HEAD points to; nil when the document has no
	// state entry or the scan did not include state.
	State *doc.TxBlob
	// StateErr is why the state entry could not be read; a deep verify
	// reports it as an IssueStateMismatch.
	StateErr error
}

// RefStore is an optional store capability that persists the last verified
// commit (refs/ledgerdb/*), required by incremental verification.
type RefStore interface {
	// ReadLedgerRef returns the commit a refs/ledgerdb/* ref points to, or ""
	// when it does not exist.
	ReadLedgerRef(ctx context.Context, name string) (string, error)
	// UpdateLedgerRef moves the ref from expected ("" = must not exist) to
	// next. It returns false without error when another writer moved it first.
	UpdateLedgerRef(ctx context.Context, name, expected, next string) (bool, error)
}

// Decoder turns stored transaction bytes (TxV3) back into a transaction.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

// Hasher returns the content hash that links a transaction to its parent
// (hex SHA-256).
type Hasher interface {
	SumHex(data []byte) string
}

// Patcher applies a JSON patch to a document; only a deep verify uses it.
type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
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
	// ErrIncrementalUnsupported reports a store without StreamScanner/RefStore.
	ErrIncrementalUnsupported = errors.New("store does not support incremental verification")
	// ErrConflictingOptions reports Incremental combined with Since.
	ErrConflictingOptions = errors.New("incremental and since cannot be combined")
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

// VerifyResult is the report of VerifyService.Verify. Every verified stream
// counts once in Streams, and either in Valid or with its issues in Issues.
type VerifyResult struct {
	// Streams is the number of streams verified: every stream of a full
	// verify, the changed ones otherwise.
	Streams int
	// Valid is the number of streams without issue.
	Valid int
	// Issues lists the issues found, ordered by stream path; the issues of
	// one stream keep the order of the checks.
	Issues []Issue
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

// Issue reports one problem of one stream; the verify goes on with the next
// stream.
type Issue struct {
	// StreamPath is the path of the stream.
	StreamPath string
	// Code is one of the Issue* constants.
	Code string
	// Message is the text of the cause, as the CLI prints it.
	Message string
}

// Issue codes, one per way a stream can fail verification. They are values
// of the output of `integrity verify` and of a failed restore, so they never
// change. A stream gets at most one of the codes up to IssueChain, the first
// that applies in this order, and then nothing else; IssueOrphanTx,
// IssueRehydrate and IssueStateMismatch add up.
const (
	// IssueHeadRead: the stream's HEAD could not be read.
	IssueHeadRead = "head_read"
	// IssueHeadMissing: the stream has no HEAD ("HEAD not found").
	IssueHeadMissing = "head_missing"
	// IssueTxRead: the stream's transaction files could not be read.
	IssueTxRead = "tx_read"
	// IssueTxMissing: HEAD exists but the stream holds no transaction file
	// ("no tx blobs found").
	IssueTxMissing = "tx_missing"
	// IssueTxDecode: a transaction file does not decode.
	IssueTxDecode = "tx_decode"
	// IssueTxInvalid: a transaction decodes but fails validation.
	IssueTxInvalid = "tx_invalid"
	// IssueChain: the transactions do not link from HEAD back to a root: two
	// files with one content, a cycle, or a missing parent (or HEAD target).
	IssueChain = "chain_invalid"
	// IssueOrphanTx: transactions the chain from HEAD does not reach ("<n>
	// orphan tx(s)").
	IssueOrphanTx = "orphan_tx"
	// IssueRehydrate: deep only; a patch of the chain does not apply.
	IssueRehydrate = "rehydrate_failed"
	// IssueStateMismatch: deep only; the state/ entry cannot be read, or does
	// not hold the document rebuilt from the stream.
	IssueStateMismatch = "state_mismatch"
)
