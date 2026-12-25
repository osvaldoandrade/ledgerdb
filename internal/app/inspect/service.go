package inspect

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
)

// Service decodes stored transaction blobs for `ledgerdb inspect blob`.
//
// Invariants: built by NewService; it holds its three ports and nothing
// else.
// Concurrency: safe for concurrent use when its ports are; it adds no lock.
type Service struct {
	reader  BlobReader
	decoder Decoder
	hasher  Hasher
}

// NewService returns a Service over the given ports.
//
// Requires: reader, decoder and hasher are not nil; they are not checked
// here, so a nil port panics at the first call that needs it.
// Concurrency: safe from any goroutine.
func NewService(reader BlobReader, decoder Decoder, hasher Hasher) *Service {
	return &Service{
		reader:  reader,
		decoder: decoder,
		hasher:  hasher,
	}
}

// InspectBlob reads the blob objectHash names in the repository at
// repoPath, decodes it as a transaction and returns it with its tx hash, the
// SHA-256 of the blob bytes that a child's ParentHash names.
//
// Guarantees: the checks run in a fixed order, the object id before the
// repository path and both before any read, so a caller with several
// mistakes always sees the first one. The object id is trimmed and kept in
// the case it was typed; it must be a full SHA-1 id (40 hex digits), so
// abbreviated and SHA-256 ids are refused.
// Errors: ErrHashRequired, ErrInvalidHash, then paths.ErrRepoPathRequired or
// the path resolution error; the reader's error unchanged (ErrBlobNotFound
// keeps its identity); a decoder error wrapped as "decode tx: <cause>". The
// result is the zero value with any error.
// Concurrency: as safe as the ports; it keeps no state.
//
// Time: O(b) | Space: O(b), where b is the size of the blob.
func (s *Service) InspectBlob(ctx context.Context, repoPath, objectHash string) (BlobResult, error) {
	objectHash = strings.TrimSpace(objectHash)
	if objectHash == "" {
		return BlobResult{}, ErrHashRequired
	}
	if _, err := hex.DecodeString(objectHash); err != nil || len(objectHash) != 40 {
		return BlobResult{}, ErrInvalidHash
	}
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return BlobResult{}, err
	}
	data, err := s.reader.ReadBlob(ctx, absRepoPath, objectHash)
	if err != nil {
		return BlobResult{}, err
	}
	tx, err := s.decoder.Decode(data)
	if err != nil {
		return BlobResult{}, fmt.Errorf("decode tx: %w", err)
	}
	return BlobResult{ObjectHash: objectHash, TxHash: s.hasher.SumHex(data), Tx: tx}, nil
}
