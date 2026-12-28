package maintenance

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// GCService runs `git gc` on the repository it is bound to through its
// executor, which is bound to the same repository.
//
// Concurrency: the fields are set by NewGCService and never change, and the
// executor serializes gc with LedgerDB writers (it holds the repository lock
// exclusively), so GC may be called from any goroutine.
type GCService struct {
	repoPath string
	executor GCExecutor
}

// NewGCService builds a GCService bound to the repository at repoPath, over
// an executor bound to the same repository. A blank repoPath is kept as it
// is and refused by GC.
func NewGCService(repoPath string, executor GCExecutor) *GCService {
	return &GCService{repoPath: repoPath, executor: executor}
}

// GC runs git garbage collection on the repository the service is bound to,
// with opts.Prune as the expiry of unreachable objects.
//
// Requires: the bound path is not blank.
// Guarantees: the executor gets the trimmed expiry.
// Errors: domain.ErrRepoPathRequired for a blank bound path, before the
// executor is called; otherwise the executor's error as it is
// (domain.ErrRepoBusy when writers keep the lock, domain.ErrInvalidPrune for
// an expiry git does not read as a date): the CLI prints its text, which a
// wrapper would change.
// Concurrency: see GCService.
// Why a blank expiry is kept blank: it leaves git's default (gc.pruneExpire,
// two weeks), which protects objects written by tools that do not take the
// LedgerDB repository lock; "now" prunes at once.
//
// Time: O(p + q) here, plus git's walk of every object | Space: O(1), where
// p is the length of the bound path and q that of opts.Prune.
func (s *GCService) GC(ctx context.Context, opts GCOptions) error {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return err
	}
	return s.executor.RunGC(ctx, strings.TrimSpace(opts.Prune))
}
