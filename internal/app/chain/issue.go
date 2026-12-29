package chain

import (
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Issue codes, one per way a stream can fail a check of the use cases that
// read every stream: integrity verify (internal/app/integrity), and the
// snapshot run of maintenance (internal/app/maintenance). They are values of
// the JSON output of `integrity verify`, of a failed restore and of
// `maintenance snapshot`, so they never change.
const (
	// IssueHeadRead: the stream's HEAD could not be read. Integrity reports
	// it; a snapshot run reports any failure to read a stream as IssueTxRead.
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
	// IssueStreamMismatch (integrity): the chain links, but transactions of
	// the stream belong to another document than the one its directory is
	// named for: a stream filed under another document's hash or
	// collection, or a chain that mixes documents ("<n> of <m> tx(s) belong
	// to another document: <tx file> is of <collection>/<doc id>"). A read
	// by key would serve them as the history of the wrong document.
	IssueStreamMismatch = "stream_mismatch"
	// IssueOrphanTx (integrity): transactions the chain from HEAD does not
	// reach ("<n> orphan tx(s)").
	IssueOrphanTx = "orphan_tx"
	// IssueRehydrate: the chain links but the document cannot be rebuilt (a
	// patch that does not apply, a document never written).
	IssueRehydrate = "rehydrate_failed"
	// IssueStateMismatch (integrity, deep only): the state/ entry cannot be
	// read, or does not hold the document rebuilt from the stream.
	IssueStateMismatch = "state_mismatch"
	// IssueCanonicalize (snapshot): the rebuilt document cannot be made
	// canonical JSON.
	IssueCanonicalize = "canonicalize_failed"
	// IssueWriteSnapshot (snapshot): the snapshot transaction could not be
	// built or written, also when the stream moved after it was read.
	IssueWriteSnapshot = "write_failed"
)

// Issue reports one problem of one stream; the use case that found it goes
// on with the next stream.
//
// Invariants: the CLI and the SDK convert it to their output field by field,
// so the fields keep their names, types and order.
// Concurrency: a plain value; every copy is independent.
type Issue struct {
	// StreamPath is the path of the stream.
	StreamPath string
	// Code is one of the Issue* constants.
	Code string
	// Message is the text of the cause, as the CLI prints it.
	Message string
}

// issueKinds names the issue of each kind of failure to load or link a
// stream, tested in order; message, when set, replaces the error's text. Two
// errors mean "no HEAD": ErrStreamNotFound from a full load, and
// domain.ErrDocNotFound from the store (a walk of a stream without HEAD
// returns it); both read "HEAD not found", as they always have. A failure of
// no listed kind is IssueChain when IsStructural says so, and IssueTxRead
// otherwise (see IssueOf). Read-only.
var issueKinds = [...]struct {
	kind    error
	code    string
	message string
}{
	{ErrStreamNotFound, IssueHeadMissing, "HEAD not found"},
	{domain.ErrDocNotFound, IssueHeadMissing, "HEAD not found"},
	{ErrNoTxs, IssueTxMissing, ""},
	{ErrDecode, IssueTxDecode, ""},
	{ErrInvalidTx, IssueTxInvalid, ""},
}

// NewIssue returns the issue of the stream at streamPath with the given code
// and text.
//
// Concurrency: pure; safe from any goroutine.
func NewIssue(streamPath, code, message string) Issue {
	return Issue{StreamPath: streamPath, Code: code, Message: message}
}

// IssueOf returns the issue of the stream at streamPath for err, a failure
// of Load, Index.Add or Index.Chain (see issueKinds): the one table both
// integrity and maintenance classify with, so a stream that fails the same
// way gets the same code from both.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(K·w + m) | Space: O(m), where K is the number of kinds, w the
// length of err's chain of wrapped errors and m the length of its text.
func IssueOf(streamPath string, err error) Issue {
	for _, k := range issueKinds {
		if !errors.Is(err, k.kind) {
			continue
		}
		if k.message != "" {
			return NewIssue(streamPath, k.code, k.message)
		}
		return NewIssue(streamPath, k.code, err.Error())
	}
	if IsStructural(err) {
		return NewIssue(streamPath, IssueChain, err.Error())
	}
	return NewIssue(streamPath, IssueTxRead, err.Error())
}
