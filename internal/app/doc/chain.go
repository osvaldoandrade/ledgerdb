package doc

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// rebuild replays the stream at streamPath into the document at its head:
// it loads the chain from the head down to the newest self-contained
// transaction, lazily, and replays it. head pins the expected head hash;
// empty takes the transaction the HEAD names.
//
// Guarantees: the document and the head's entry.
// Errors: those of chain.Load through mapChainErr (domain.ErrDocNotFound for
// a stream without HEAD; the structural errors of package chain and the
// store's, as they are), then those of rehydrateHead.
// Concurrency: as the store.
// Why only the suffix is loaded: nothing older than a self-contained
// transaction can change the document, so a snapshot bounds the cost of a
// read.
//
// Time: O(b + k·d) | Space: O(b + d), where k is the number of transactions
// replayed (those since the newest self-contained one), b the bytes loaded
// (those k when the walk links the chain, the whole stream otherwise) and d
// the size of the document.
func rebuild(ctx context.Context, store chain.StreamStore, decoder chain.Decoder, hasher chain.Hasher, patcher chain.Patcher, streamPath, head string) ([]byte, chain.Entry, error) {
	entries, err := chain.Load(ctx, chain.NewStreamSource(store, streamPath), decoder, hasher, chain.LoadOptions{Head: head})
	if err != nil {
		return nil, chain.Entry{}, mapChainErr(err)
	}
	return rehydrateHead(ctx, entries, patcher)
}

// rehydrateHead turns a newest-first chain into the document at its head,
// replayed from the chain's newest self-contained entry.
//
// Requires: entries is newest first, each entry the parent of the one before
// (what chain.Load, chain.Follow and chain.Index.Chain return).
// Guarantees: the document and the head's entry.
// Errors: those of chain.Rehydrate through mapChainErr; ErrDocDeleted when
// the head state is a tombstone; domain.ErrDocNotFound when no entry carries
// the document (a PUT without snapshot).
// Concurrency: as the patcher.
//
// Time: O(k·d) | Space: O(d), where k is the number of entries replayed and
// d the size of the document.
func rehydrateHead(ctx context.Context, entries []chain.Entry, patcher chain.Patcher) ([]byte, chain.Entry, error) {
	state, err := chain.Rehydrate(ctx, entries, patcher)
	switch {
	case err != nil:
		return nil, chain.Entry{}, mapChainErr(err)
	case state.Deleted:
		return nil, chain.Entry{}, ErrDocDeleted
	case state.Doc == nil:
		return nil, chain.Entry{}, domain.ErrDocNotFound
	}
	return state.Doc, state.Head, nil
}

// loadStream reads every transaction of the stream at streamPath into an
// index keyed by content hash, once the stream is known to have a HEAD, and
// returns it with the head's hash. It is the reference path that log pages
// and reverts fall back to when a walk cannot serve them, and the only one
// that sees transactions off the head chain.
//
// Errors: the store's, as they are; domain.ErrDocNotFound for a stream
// without HEAD; those of chain.IndexBlobs: chain.ErrDecode for a
// transaction that does not decode, chain.ErrDuplicateHash for two files
// with one content.
// Concurrency: as the store; the index belongs to the caller.
//
// Time: O(b) | Space: O(b), where b is the bytes of the stream's
// transactions.
func loadStream(ctx context.Context, store chain.StreamReader, decoder chain.Decoder, hasher chain.Hasher, streamPath string) (*chain.Index, string, error) {
	head, err := store.LoadStreamHead(ctx, streamPath)
	if err != nil {
		return nil, "", err
	}
	if head == "" {
		return nil, "", domain.ErrDocNotFound
	}
	blobs, err := store.LoadStreamTxs(ctx, streamPath)
	if err != nil {
		return nil, "", err
	}
	index, err := chain.IndexBlobs(blobs, decoder, hasher, chain.IndexOptions{})
	if err != nil {
		return nil, "", err
	}
	return index, head, nil
}

// walkChain walks the stream at streamPath newest first, from opts.From when
// it is set, hands every blob to f until f has linked its chain or the
// blobs run out, and reports whether f linked it (chain.Follow.Linked, the
// rule chain.Load ends its walk with too): when it did not and err is nil,
// the caller reads the whole stream instead.
//
// Errors: the walker's (domain.ErrDocNotFound for a stream without HEAD)
// and f's (a transaction that does not decode, a cycle), as they are. A
// walker that cannot walk (chain.ErrWalkUnsupported) is no error: it linked
// nothing.
// Concurrency: f belongs to the caller; the walker holds the repository
// while it runs.
//
// Time: O(b) | Space: O(b), where b is the bytes of the blobs visited.
func walkChain(ctx context.Context, walker chain.StreamWalker, streamPath string, opts chain.WalkOptions, f *chain.Follow) (bool, error) {
	return f.Linked(walker.WalkStreamTxs(ctx, streamPath, opts, func(blob chain.TxBlob) (bool, error) {
		return f.Visit(blob.Path, blob.Bytes)
	}))
}

// chainErrors renames the errors of package chain that the doc use cases
// report as their own, tested in order. With text, the doc sentinel wraps
// and the cause stays in the message only ("patch operations not supported:
// <cause>"); without, the sentinel itself replaces the cause. Read-only.
//
// Why the cause leaves the chain of wrapped errors: the CLI turns the domain
// validation errors into "invalid input", and a stored chain that cannot be
// replayed is not the caller's input.
var chainErrors = [...]struct {
	cause, as error
	text      bool
}{
	{chain.ErrStreamNotFound, domain.ErrDocNotFound, false},
	{chain.ErrPatchAfterDelete, ErrDocDeleted, false},
	{chain.ErrPatcherRequired, ErrPatchUnsupported, true},
	{chain.ErrPatchWithoutBase, ErrPatchUnsupported, true},
	{chain.ErrMergeWithoutBase, ErrPatchUnsupported, true},
	{domain.ErrMissingPayload, ErrPatchUnsupported, true},
	{domain.ErrInvalidOp, ErrPatchUnsupported, true},
}

// mapChainErr returns err as the doc use cases report it: an error that
// chainErrors lists becomes the doc sentinel of its row, which the CLI's
// error kinds and exit codes are tied to. Any other error, nil included,
// passes through as it is.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(K·w) | Space: O(m), where K is the number of rows of chainErrors,
// w the length of err's chain of wrapped errors and m the length of its
// text.
func mapChainErr(err error) error {
	if err == nil {
		return nil
	}
	for _, r := range chainErrors {
		if !errors.Is(err, r.cause) {
			continue
		}
		if r.text {
			return fmt.Errorf("%w: %v", r.as, err) //nolint:errorlint // the cause stays text: wrapped, it would change the CLI's exit code (see chainErrors)
		}
		return r.as
	}
	return err
}
