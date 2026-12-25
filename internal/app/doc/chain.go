package doc

import (
	"context"
	"errors"
	"fmt"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ChainStore is the part of a read store the chain loader needs. ReadStore and
// the read ports of maintenance, integrity and dr all satisfy it.
type ChainStore interface {
	// LoadStreamHead is ReadStore.LoadStreamHead.
	LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error)
	// LoadStreamTxs is ReadStore.LoadStreamTxs.
	LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]TxBlob, error)
}

// NewChainSource adapts store to chain.Source for one stream. The lazy walk is
// used when store also implements StreamWalker; otherwise chain.Load reads the
// whole stream.
//
// Concurrency: the source keeps only its arguments, so it is as safe for
// concurrent use as store.
func NewChainSource(store ChainStore, repoPath, streamPath string) chain.Source {
	return chainSource{store: store, repoPath: repoPath, streamPath: streamPath}
}

// chainSource is the chain.Source of the stream at streamPath of a store.
type chainSource struct {
	store      ChainStore
	repoPath   string
	streamPath string
}

// Walk visits the stream's blobs newest first from the transaction its HEAD
// names, until visit asks to stop.
//
// Errors: chain.ErrWalkUnsupported for a store that cannot walk, so that
// chain.Load reads the whole stream instead; otherwise the walker's and
// visit's, as they are (ErrDocNotFound for a stream without HEAD).
//
// Time: O(b) | Space: O(1), plus what the store reads, where b is the bytes
// of the blobs visited.
func (c chainSource) Walk(ctx context.Context, visit func(path string, data []byte) (bool, error)) error {
	walker, ok := c.store.(StreamWalker)
	if !ok {
		return chain.ErrWalkUnsupported
	}
	return walker.WalkStreamTxs(ctx, c.repoPath, c.streamPath, WalkOptions{}, func(blob TxBlob) (bool, error) {
		return visit(blob.Path, blob.Bytes)
	})
}

// Head returns the content hash of the transaction the stream's HEAD names,
// "" when there is none, or the store's error as it is.
func (c chainSource) Head(ctx context.Context) (string, error) {
	return c.store.LoadStreamHead(ctx, c.repoPath, c.streamPath)
}

// All visits every transaction of the stream in the store's order, and stops
// at the first error, visit's or the store's, which it returns as it is.
//
// Time: O(b) | Space: O(b), where b is the bytes of the stream's
// transactions, which the store loads at once.
func (c chainSource) All(ctx context.Context, visit func(path string, data []byte) error) error {
	blobs, err := c.store.LoadStreamTxs(ctx, c.repoPath, c.streamPath)
	if err != nil {
		return err
	}
	for _, blob := range blobs {
		if err := visit(blob.Path, blob.Bytes); err != nil {
			return err
		}
	}
	return nil
}

// rebuild replays the stream at streamPath into the document at its head:
// it loads the chain from the head down to the newest self-contained
// transaction (lazily when the store can walk) and replays it. head pins the
// expected head hash; empty takes the transaction the HEAD names.
//
// Guarantees: the document and the head's entry.
// Errors: those of chain.Load through mapChainErr (ErrDocNotFound for a
// stream without HEAD; the structural errors of package chain and the
// store's, as they are), then those of rehydrateHead.
// Concurrency: as the store.
// Why only the suffix is loaded: nothing older than a self-contained
// transaction can change the document, so a snapshot bounds the cost of a
// read.
//
// Time: O(b + k·d) | Space: O(b + d), where k is the number of transactions
// replayed (those since the newest self-contained one), b the bytes loaded
// (those k when the store can walk, the whole stream otherwise) and d the
// size of the document.
func rebuild(ctx context.Context, store ChainStore, decoder Decoder, hasher Hasher, patcher Patcher, repoPath, streamPath, head string) ([]byte, chain.Entry, error) {
	entries, err := chain.Load(ctx, NewChainSource(store, repoPath, streamPath), decoder, hasher, chain.LoadOptions{Head: head})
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
// the head state is a tombstone; ErrDocNotFound when no entry carries the
// document (a PUT without snapshot).
// Concurrency: as the patcher.
//
// Time: O(k·d) | Space: O(d), where k is the number of entries replayed and
// d the size of the document.
func rehydrateHead(ctx context.Context, entries []chain.Entry, patcher Patcher) ([]byte, chain.Entry, error) {
	state, err := chain.Rehydrate(ctx, entries, patcher)
	switch {
	case err != nil:
		return nil, chain.Entry{}, mapChainErr(err)
	case state.Deleted:
		return nil, chain.Entry{}, ErrDocDeleted
	case state.Doc == nil:
		return nil, chain.Entry{}, ErrDocNotFound
	}
	return state.Doc, state.Head, nil
}

// loadStream reads every transaction of the stream at streamPath into an
// index keyed by content hash, once the stream is known to have a HEAD, and
// returns it with the head's hash. It is the reference path that log pages
// and reverts fall back to when a walk cannot serve them, and the only one
// that sees transactions off the head chain.
//
// Errors: the store's, as they are; ErrDocNotFound for a stream without
// HEAD; chain.ErrDecode for a transaction that does not decode;
// chain.ErrDuplicateHash for two files with one content.
// Concurrency: as the store; the index belongs to the caller.
//
// Time: O(b) | Space: O(b), where b is the bytes of the stream's
// transactions.
func loadStream(ctx context.Context, store ChainStore, decoder Decoder, hasher Hasher, repoPath, streamPath string) (*chain.Index, string, error) {
	head, err := store.LoadStreamHead(ctx, repoPath, streamPath)
	if err != nil {
		return nil, "", err
	}
	if head == "" {
		return nil, "", ErrDocNotFound
	}
	blobs, err := store.LoadStreamTxs(ctx, repoPath, streamPath)
	if err != nil {
		return nil, "", err
	}
	index := chain.NewIndex(decoder, hasher, chain.IndexOptions{})
	for _, blob := range blobs {
		if _, err := index.Add(blob.Path, blob.Bytes); err != nil {
			return nil, "", err
		}
	}
	return index, head, nil
}

// walkChain walks the stream at streamPath newest first, from opts.From when
// it is set, and hands every blob to f until f has linked its chain or the
// blobs run out.
//
// Errors: the walker's (ErrDocNotFound for a stream without HEAD) and f's (a
// transaction that does not decode, a cycle), as they are.
// Concurrency: f belongs to the caller; the walker holds the repository
// while it runs.
//
// Time: O(b) | Space: O(b), where b is the bytes of the blobs visited.
func walkChain(ctx context.Context, walker StreamWalker, repoPath, streamPath string, opts WalkOptions, f *chain.Follow) error {
	return walker.WalkStreamTxs(ctx, repoPath, streamPath, opts, func(blob TxBlob) (bool, error) {
		return f.Visit(blob.Path, blob.Bytes)
	})
}

// chainErrors renames the errors of package chain that the doc use cases
// report as their own, tested in order. With text, the doc sentinel wraps
// and the cause stays in the message only ("patch operations not supported:
// <cause>"); without, the doc sentinel itself replaces the cause. Read-only.
//
// Why the cause leaves the chain of wrapped errors: the CLI turns the domain
// validation errors into "invalid input", and a stored chain that cannot be
// replayed is not the caller's input.
var chainErrors = [...]struct {
	cause, as error
	text      bool
}{
	{chain.ErrStreamNotFound, ErrDocNotFound, false},
	{chain.ErrPatchAfterDelete, ErrDocDeleted, false},
	{chain.ErrPatcherRequired, ErrPatchUnsupported, true},
	{chain.ErrPatchWithoutBase, ErrPatchUnsupported, true},
	{chain.ErrMergeWithoutBase, ErrPatchUnsupported, true},
	{domain.ErrMissingPayload, ErrPatchUnsupported, true},
	{domain.ErrInvalidOp, ErrPatchUnsupported, true},
}

// mapChainErr keeps the errors the doc services returned before the chain
// logic moved to package chain, so CLI error kinds and exit codes are stable
// (see chainErrors). Any other error, nil included, passes through as it is.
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
			return fmt.Errorf("%w: %v", r.as, err)
		}
		return r.as
	}
	return err
}
