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
	LoadStreamHead(ctx context.Context, repoPath, streamPath string) (string, error)
	LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]TxBlob, error)
}

// NewChainSource adapts store to chain.Source for one stream. The lazy walk is
// used when store also implements StreamWalker; otherwise chain.Load reads the
// whole stream.
func NewChainSource(store ChainStore, repoPath, streamPath string) chain.Source {
	return chainSource{store: store, repoPath: repoPath, streamPath: streamPath}
}

type chainSource struct {
	store      ChainStore
	repoPath   string
	streamPath string
}

func (c chainSource) Walk(ctx context.Context, visit func(path string, data []byte) (bool, error)) error {
	walker, ok := c.store.(StreamWalker)
	if !ok {
		return chain.ErrWalkUnsupported
	}
	return walker.WalkStreamTxs(ctx, c.repoPath, c.streamPath, WalkOptions{}, func(blob TxBlob) (bool, error) {
		return visit(blob.Path, blob.Bytes)
	})
}

func (c chainSource) Head(ctx context.Context) (string, error) {
	return c.store.LoadStreamHead(ctx, c.repoPath, c.streamPath)
}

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

// loadHeadChain returns the head chain down to the newest self-contained tx,
// which is all rehydrateHead needs. headHash pins the expected head; empty
// uses whatever HEAD points to.
func loadHeadChain(ctx context.Context, store ChainStore, decoder Decoder, hasher Hasher, repoPath, streamPath, headHash string) ([]chain.Entry, error) {
	entries, err := chain.Load(ctx, NewChainSource(store, repoPath, streamPath), decoder, hasher, chain.LoadOptions{Head: headHash})
	if err != nil {
		return nil, mapChainErr(err)
	}
	return entries, nil
}

// loadFullChain reads every tx of the stream and links the chain from the
// current head to the root. It is the reference path the lazy readers fall
// back to.
func loadFullChain(ctx context.Context, store ChainStore, decoder Decoder, hasher Hasher, repoPath, streamPath string) ([]chain.Entry, error) {
	headHash, err := store.LoadStreamHead(ctx, repoPath, streamPath)
	if err != nil {
		return nil, err
	}
	if headHash == "" {
		return nil, ErrDocNotFound
	}
	index, err := loadIndex(ctx, store, decoder, hasher, repoPath, streamPath)
	if err != nil {
		return nil, err
	}
	return index.Chain(headHash)
}

func loadIndex(ctx context.Context, store ChainStore, decoder Decoder, hasher Hasher, repoPath, streamPath string) (*chain.Index, error) {
	blobs, err := store.LoadStreamTxs(ctx, repoPath, streamPath)
	if err != nil {
		return nil, err
	}
	index := chain.NewIndex(decoder, hasher, chain.IndexOptions{})
	for _, blob := range blobs {
		if _, err := index.Add(blob.Path, blob.Bytes); err != nil {
			return nil, err
		}
	}
	return index, nil
}

// rehydrateHead turns a newest-first chain into the document at its head.
func rehydrateHead(ctx context.Context, entries []chain.Entry, patcher Patcher) ([]byte, chain.Entry, error) {
	state, err := chain.Rehydrate(ctx, entries, patcher)
	if err != nil {
		return nil, chain.Entry{}, mapChainErr(err)
	}
	if state.Deleted {
		return nil, chain.Entry{}, ErrDocDeleted
	}
	if state.Doc == nil {
		return nil, chain.Entry{}, ErrDocNotFound
	}
	return state.Doc, state.Head, nil
}

// mapChainErr keeps the errors the doc services returned before the chain
// logic moved to package chain, so CLI error kinds and exit codes are stable:
// a stream without HEAD is ErrDocNotFound, a patch on a tombstone is
// ErrDocDeleted, and a chain that cannot be replayed is ErrPatchUnsupported
// (the cause stays in the message, not in the error chain, so domain
// validation errors do not turn a corrupt chain into a "validation" error).
func mapChainErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, chain.ErrStreamNotFound):
		return ErrDocNotFound
	case errors.Is(err, chain.ErrPatchAfterDelete):
		return ErrDocDeleted
	case errors.Is(err, chain.ErrPatcherRequired),
		errors.Is(err, chain.ErrPatchWithoutBase),
		errors.Is(err, chain.ErrMergeWithoutBase),
		errors.Is(err, domain.ErrMissingPayload),
		errors.Is(err, domain.ErrInvalidOp):
		return fmt.Errorf("%w: %v", ErrPatchUnsupported, err)
	default:
		return err
	}
}
