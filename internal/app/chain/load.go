package chain

import "context"

// LoadOptions selects how much of the chain Load returns.
//
// Concurrency: a plain value; Until is called from Load's goroutine.
type LoadOptions struct {
	// Head is the expected head hash. Empty uses the tx HEAD points to.
	Head string
	// Until ends the chain at the first entry for which it returns true (see
	// FollowOptions.Until). Nil stops at the newest self-contained entry,
	// which is all Rehydrate needs.
	Until func(entries []Entry) bool
	// Validate runs domain.Transaction.Validate on the loaded entries.
	Validate bool
}

// Load returns the chain of the stream at streamPath of store from the head,
// newest first, up to the entry for which Until fires or up to the root.
//
// It first walks the stream lazily (reading only the needed suffix) and falls
// back to reading every transaction when the walk did not link the chain,
// as Follow.Linked rules: the store cannot walk, or the walk ended first.
// Both paths return the same entries for any stream the full path can load:
// every link is verified by content hash. The full path cannot load a
// stream the walk can: one with two files of the same content, or with a
// file off the chain that does not decode (see loadAll).
//
// Requires: the bytes store hands to the walk stay unchanged afterwards: a
// Follow keeps the blobs it cannot link yet, and a decoder may keep slices
// of them in the transaction.
// Errors: a walk that failed (Follow.Linked: any error but
// ErrWalkUnsupported, the error of a blob the walk linked among them) comes
// back as it is and is not retried by the full read. The full read returns
// the store's errors as they are, ErrStreamNotFound for a stream without
// HEAD (an expected head spares that read), ErrNoTxs for a HEAD without tx
// files, and the errors of IndexBlobs and Index.Chain.
// Concurrency: no state of its own; as safe as store and decoder, which it
// calls one at a time, from its caller's goroutine.
// Why the store itself and no adapter of it: the store is the one boundary
// between a chain and its files, so a second interface over it would only
// forward, and cost every read a value for the stream it names.
//
// Time: O(k·b) when the walk resolves the chain, O(n·b) otherwise | Space:
// the same, where k is the number of blobs the walk delivered, n the number
// of transactions of the stream and b their size, with an Until of constant
// cost.
func Load(ctx context.Context, store StreamStore, streamPath string, decoder Decoder, opts LoadOptions) ([]Entry, error) {
	if opts.Until == nil {
		opts.Until = StopAtSelfContained
	}
	follow := NewFollow(decoder, FollowOptions(opts))
	linked, err := follow.Linked(store.WalkStreamTxs(ctx, streamPath, WalkOptions{}, func(blob TxBlob) (bool, error) {
		return follow.Visit(blob.Path, blob.Bytes)
	}))
	switch {
	case err != nil:
		return nil, err
	case linked:
		return follow.Entries(), nil
	}
	return loadAll(ctx, store, streamPath, decoder, opts)
}

// loadAll is the full read Load falls back to: it indexes every transaction
// of the stream, links the chain from the head (opts.Head, or the one HEAD
// names) and trims it where opts.Until fires, which is what a lazy walk
// would have returned.
//
// Requires: opts.Until is not nil.
// Errors: as the full read of Load.
// Concurrency: as Load.
//
// Time: O(n·b) | Space: O(n·b), where n is the number of transactions of the
// stream and b their size, with an Until of constant cost.
func loadAll(ctx context.Context, store StreamStore, streamPath string, decoder Decoder, opts LoadOptions) ([]Entry, error) {
	head := opts.Head
	if head == "" {
		var err error
		head, _, err = store.LoadStreamHead(ctx, streamPath)
		if err != nil {
			return nil, err
		}
		if head == "" {
			return nil, ErrStreamNotFound
		}
	}

	blobs, err := store.LoadStreamTxs(ctx, streamPath)
	if err != nil {
		return nil, err
	}
	index, err := IndexBlobs(blobs, decoder, IndexOptions{Validate: opts.Validate})
	if err != nil {
		return nil, err
	}
	if index.Len() == 0 {
		return nil, ErrNoTxs
	}

	full, err := index.Chain(head)
	if err != nil {
		return nil, err
	}
	return Trim(full, opts.Until), nil
}

// Trim cuts a newest-first chain right after the first entry for which until
// fires, mirroring what a lazy walk would have returned; the whole chain when
// it never fires.
//
// Guarantees: the result is a prefix of chain, sharing its array.
// Concurrency: pure, given a pure until; safe from any goroutine.
//
// Time: O(c·u) | Space: O(1), where c is len(chain) and u the cost of one
// call of until.
func Trim(chain []Entry, until func([]Entry) bool) []Entry {
	for i := range chain {
		if until(chain[:i+1]) {
			return chain[:i+1]
		}
	}
	return chain
}
