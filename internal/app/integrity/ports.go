package integrity

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type StreamLister interface {
	ListDocStreams(ctx context.Context, repoPath string) ([]string, error)
}

type ReadStore interface {
	LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error)
	LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]doc.TxBlob, error)
}

// StreamScanner is an optional store capability: read every stream (or only
// the streams changed since a commit) in a single pass over one snapshot of
// main. VerifyService uses it when the store passed as ReadStore (or
// StreamLister) implements it; other stores are read stream by stream with
// ListDocStreams + LoadStreamHead + LoadStreamTxs, which cannot verify
// incrementally.
type StreamScanner interface {
	// ScanStreams calls fn once per stream. fn runs while the store holds the
	// repository handle and must not call back into the store; it may block
	// (VerifyService hands streams to a worker pool through it).
	ScanStreams(ctx context.Context, repoPath string, opts ScanOptions, fn func(StreamData) error) (ScanResult, error)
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
	Path string
	// HeadHash is the content hash of the tx HEAD points to; empty when the
	// stream has no HEAD.
	HeadHash string
	HeadErr  error
	Txs      []doc.TxBlob
	TxsErr   error
	// State is the tx the state/ HEAD points to; nil when the document has no
	// state entry or the scan did not include state.
	State    *doc.TxBlob
	StateErr error
}

// RefStore is an optional store capability that persists the last verified
// commit (refs/ledgerdb/*), required by incremental verification.
type RefStore interface {
	// ReadLedgerRef returns the commit a refs/ledgerdb/* ref points to, or ""
	// when it does not exist.
	ReadLedgerRef(ctx context.Context, repoPath, name string) (string, error)
	// UpdateLedgerRef moves the ref from expected ("" = must not exist) to
	// next. It returns false without error when another writer moved it first.
	UpdateLedgerRef(ctx context.Context, repoPath, name, expected, next string) (bool, error)
}

type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}

type Hasher interface {
	SumHex(data []byte) string
}

type Patcher interface {
	Apply(ctx context.Context, doc, patch []byte) ([]byte, error)
}

// Verification modes reported in VerifyResult.Mode.
const (
	ModeFull        = "full"
	ModeIncremental = "incremental"
	ModeSince       = "since"
)

// Refs recording the last commit an incremental verify proved valid. Shallow
// and deep runs keep separate refs so a shallow run never lets a later deep
// run skip streams that were never rebuilt.
const (
	VerifiedRef     = "refs/ledgerdb/verified"
	VerifiedDeepRef = "refs/ledgerdb/verified-deep"
)

var (
	// ErrBaseCommitNotFound reports a Since commit that cannot be resolved.
	ErrBaseCommitNotFound = errors.New("base commit not found")
	// ErrIncrementalUnsupported reports a store without StreamScanner/RefStore.
	ErrIncrementalUnsupported = errors.New("store does not support incremental verification")
	// ErrConflictingOptions reports Incremental combined with Since.
	ErrConflictingOptions = errors.New("incremental and since cannot be combined")
)

type VerifyOptions struct {
	// Deep replays every patch and compares the rebuilt head document with
	// the state/ snapshot.
	Deep bool
	// Incremental verifies only the streams changed since the commit recorded
	// in VerifiedRef (VerifiedDeepRef with Deep) and advances that ref when no
	// issue is found. Without a recorded commit it verifies everything.
	Incremental bool
	// Since verifies only the streams changed since this commit and leaves
	// the verified refs untouched.
	Since string
	// Workers bounds the goroutines that decode, hash and rebuild streams.
	// Zero or less uses GOMAXPROCS.
	Workers int
}

type VerifyResult struct {
	Streams int
	Valid   int
	Issues  []Issue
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

type Issue struct {
	StreamPath string
	Code       string
	Message    string
}
