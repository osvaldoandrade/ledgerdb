package inspect

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Service decodes stored transaction blobs for `ledgerdb inspect blob`.
//
// Invariants: built by NewService; it holds the repository path it is bound
// to, which the driver resolved, its reader, bound to the same repository,
// and the decoder and hasher of its codecs; nothing else.
// Concurrency: safe for concurrent use when its ports are; it adds no lock.
type Service struct {
	repoPath string
	reader   BlobReader
	decoder  chain.Decoder
	hasher   chain.Hasher
}

// NewService returns a Service bound to the repository at repoPath, over
// reader and the codecs (decoder, hasher).
//
// Requires: reader, codecs.Decoder and codecs.Hasher are not nil; they are
// not checked here, so a nil port panics at the first call that needs it.
// reader is bound to the repository at repoPath.
// Concurrency: safe from any goroutine.
func NewService(repoPath string, reader BlobReader, codecs chain.Codecs) *Service {
	return &Service{repoPath: repoPath, reader: reader, decoder: codecs.Decoder, hasher: codecs.Hasher}
}

// InspectBlob reads the blob objectHash names in the repository the service
// is bound to, decodes it as a transaction and returns it with its tx hash,
// the SHA-256 of the blob bytes that a child's ParentHash names.
//
// Guarantees: the checks run in a fixed order, the object id before the
// repository path and both before any read, so a caller with several
// mistakes always sees the first one. The object id is trimmed and kept in
// the case it was typed; it must be a full SHA-1 id (40 hex digits), so
// abbreviated and SHA-256 ids are refused.
// Errors: ErrHashRequired, ErrInvalidHash, then domain.ErrRepoPathRequired
// for a blank bound path; the reader's error unchanged (ErrBlobNotFound
// keeps its identity); the decoder's error, wrapped, which names the failed
// step. The result is the zero value with any error.
// Concurrency: as safe as the ports; it keeps no state.
//
// Time: O(b) | Space: O(b), where b is the size of the blob.
func (s *Service) InspectBlob(ctx context.Context, objectHash string) (BlobResult, error) {
	objectHash = strings.TrimSpace(objectHash)
	if objectHash == "" {
		return BlobResult{}, ErrHashRequired
	}
	if _, err := hex.DecodeString(objectHash); err != nil || len(objectHash) != 40 {
		return BlobResult{}, ErrInvalidHash
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return BlobResult{}, err
	}
	data, err := s.reader.ReadBlob(ctx, objectHash)
	if err != nil {
		return BlobResult{}, err
	}
	tx, err := s.decoder.Decode(data)
	if err != nil {
		return BlobResult{}, fmt.Errorf("decode tx: %w", err)
	}
	return BlobResult{ObjectHash: objectHash, TxHash: s.hasher.SumHex(data), Tx: tx}, nil
}
