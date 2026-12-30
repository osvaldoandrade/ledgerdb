package chain

import "context"

// Source is the storage of one stream as seen by Load. Calling packages adapt
// their store ports to it.
//
// Requires: the bytes a method hands to visit stay unchanged afterwards: a
// Follow keeps the blobs it cannot link yet, and a decoder may keep slices of
// them in the transaction.
// Concurrency: Load calls one method at a time, from its caller's goroutine.
type Source interface {
	// Walk visits the stream's tx blobs newest first, starting with the tx
	// HEAD points to, until visit returns stop=true. It returns
	// ErrWalkUnsupported when the store cannot walk lazily, and visit's error
	// as it is.
	Walk(ctx context.Context, visit func(path string, data []byte) (stop bool, err error)) error
	// Head returns the content hash of the tx HEAD points to, or "" when the
	// stream has no HEAD.
	Head(ctx context.Context) (string, error)
	// All visits every tx blob of the stream, and returns visit's error as it
	// is.
	All(ctx context.Context, visit func(path string, data []byte) error) error
}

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

// Load returns the chain from the head, newest first, up to the entry for
// which Until fires or up to the root.
//
// It first walks the stream lazily (reading only the needed suffix) and falls
// back to reading every transaction when the walk did not link the chain,
// as Follow.Linked rules: the source cannot walk, or the walk ended first.
// Both paths return the same entries for any stream the full path can load:
// every link is verified by content hash. The full path cannot load a
// stream the walk can: one with two files of the same content, or with a
// file off the chain that does not decode (see loadAll).
//
// Errors: a walk that failed (Follow.Linked: any error but
// ErrWalkUnsupported, the error of a blob the walk linked among them) comes
// back as it is and is not retried by the full read. The full read returns
// the source's errors as they are, ErrStreamNotFound for a stream without
// HEAD (an expected head spares that read), ErrNoTxs for a HEAD without tx
// files, and the errors of Index.Add and Index.Chain.
// Concurrency: no state of its own; as safe as src and the codecs.
//
// Time: O(k·b) when the walk resolves the chain, O(n·b) otherwise | Space:
// the same, where k is the number of blobs the walk delivered, n the number
// of transactions of the stream and b their size, with an Until of constant
// cost.
func Load(ctx context.Context, src Source, decoder Decoder, hasher Hasher, opts LoadOptions) ([]Entry, error) {
	if opts.Until == nil {
		opts.Until = StopAtSelfContained
	}
	follow := NewFollow(decoder, hasher, FollowOptions(opts))
	linked, err := follow.Linked(src.Walk(ctx, follow.Visit))
	switch {
	case err != nil:
		return nil, err
	case linked:
		return follow.Entries(), nil
	}
	return loadAll(ctx, src, decoder, hasher, opts)
}

// loadAll is the full read Load falls back to: it indexes every transaction
// of the stream, links the chain from the head (opts.Head, or the one HEAD
// names) and trims it where opts.Until fires, which is what a lazy walk
// would have returned.
//
// Requires: opts.Until is not nil.
// Errors: as the full read of Load.
// Concurrency: as Load.
// Why the blobs go to Index.Add one by one, and not to IndexBlobs: a Source
// hands them to a visitor, so that it need not hold the stream; collecting
// them only to index them would cost a slice per full read, and would
// report a read that fails late before a blob that does not decode.
//
// Time: O(n·b) | Space: O(n·b), where n is the number of transactions of the
// stream and b their size, with an Until of constant cost.
func loadAll(ctx context.Context, src Source, decoder Decoder, hasher Hasher, opts LoadOptions) ([]Entry, error) {
	head := opts.Head
	if head == "" {
		var err error
		head, err = src.Head(ctx)
		if err != nil {
			return nil, err
		}
		if head == "" {
			return nil, ErrStreamNotFound
		}
	}

	index := NewIndex(decoder, hasher, IndexOptions{Validate: opts.Validate})
	err := src.All(ctx, func(path string, data []byte) error {
		_, err := index.Add(path, data)
		return err
	})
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
