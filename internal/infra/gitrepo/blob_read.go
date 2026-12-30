package gitrepo

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
)

// ReadBlob returns the content of the blob objectHash names in the
// repository of s, packed or loose, for `ledgerdb inspect blob`.
//
// Errors: ctx.Err() before anything is read; inspect.ErrInvalidHash when
// objectHash is not 40 hex digits; the errors of acquireRepo;
// inspect.ErrBlobNotFound when no blob of that id is stored (an object of
// another type included); "read blob: ..." wrapping any other error.
// Concurrency: holds the handle of the repository for the read.
//
// Time: O(p + b) | Space: O(b), where p is the cost of taking the handle
// (see acquireRepo: one stat while objects/pack is quiet, its files listed
// otherwise) and b the size of the blob.
func (s *Store) ReadBlob(ctx context.Context, objectHash string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !plumbing.IsHash(objectHash) {
		return nil, inspectapp.ErrInvalidHash
	}

	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

	hash := plumbing.NewHash(objectHash)
	blob, err := repo.BlobObject(hash)
	if err != nil {
		if errors.Is(err, plumbing.ErrObjectNotFound) || errors.Is(err, object.ErrFileNotFound) {
			return nil, inspectapp.ErrBlobNotFound
		}
		return nil, fmt.Errorf("read blob: %w", err)
	}

	data, err := blobBytes(blob)
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}
	return data, nil
}
