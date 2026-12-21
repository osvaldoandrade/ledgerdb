package chain

import (
	"context"
	"errors"
)

// Source is the storage of one stream as seen by Load. Calling packages adapt
// their store ports to it.
type Source interface {
	// Walk visits the stream's tx blobs newest first, starting with the tx
	// HEAD points to, until visit returns stop=true. It returns
	// ErrWalkUnsupported when the store cannot walk lazily.
	Walk(ctx context.Context, visit func(path string, data []byte) (stop bool, err error)) error
	// Head returns the content hash of the tx HEAD points to, or "" when the
	// stream has no HEAD.
	Head(ctx context.Context) (string, error)
	// All visits every tx blob of the stream.
	All(ctx context.Context, visit func(path string, data []byte) error) error
}

// LoadOptions selects how much of the chain Load returns.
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
// back to reading every transaction when the source cannot walk or the walk
// ends without linking the chain. Both paths return the same entries for any
// stream the full path can load: every link is verified by content hash.
func Load(ctx context.Context, src Source, decoder Decoder, hasher Hasher, opts LoadOptions) ([]Entry, error) {
	until := opts.Until
	if until == nil {
		until = StopAtSelfContained
	}

	follow := NewFollow(decoder, hasher, FollowOptions{Head: opts.Head, Until: until, Validate: opts.Validate})
	err := src.Walk(ctx, follow.Visit)
	switch {
	case err == nil:
		if follow.Complete() {
			return follow.Entries(), nil
		}
	case errors.Is(err, ErrWalkUnsupported):
	default:
		return nil, err
	}
	return loadAll(ctx, src, decoder, hasher, opts.Head, until, opts.Validate)
}

func loadAll(ctx context.Context, src Source, decoder Decoder, hasher Hasher, head string, until func([]Entry) bool, validate bool) ([]Entry, error) {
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

	index := NewIndex(decoder, hasher, IndexOptions{Validate: validate})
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
	return Trim(full, until), nil
}

// Trim cuts a newest-first chain right after the first entry for which until
// fires, mirroring what a lazy walk would have returned.
func Trim(chain []Entry, until func([]Entry) bool) []Entry {
	for i := range chain {
		if until(chain[:i+1]) {
			return chain[:i+1]
		}
	}
	return chain
}
