package inspect

import "context"

// BlobReader reads one git object of the repository it is bound to as blob
// bytes; the git adapter's store implements it.
//
// Errors: ErrBlobNotFound when no blob has that id, ErrInvalidHash for a
// malformed id, the context's error, or the adapter's own; InspectBlob
// returns them unchanged.
// Concurrency: Service calls it from the caller's goroutine; an
// implementation shared by concurrent calls must allow that.
type BlobReader interface {
	ReadBlob(ctx context.Context, objectHash string) ([]byte, error)
}
