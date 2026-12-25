package maintenance

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
)

// GCService runs `git gc` on a repository through its executor.
//
// Concurrency: the executor is set by NewGCService and never changes, and it
// serializes gc with LedgerDB writers (it holds the repository lock
// exclusively), so GC may be called from any goroutine.
type GCService struct {
	executor GCExecutor
}

// NewGCService builds a GCService over executor.
func NewGCService(executor GCExecutor) *GCService {
	return &GCService{executor: executor}
}

// GC runs git garbage collection on repoPath, with opts.Prune as the expiry
// of unreachable objects.
//
// Requires: repoPath is not blank.
// Guarantees: the executor gets the absolute path and the trimmed expiry.
// Errors: paths.ErrRepoPathRequired before the executor is called; otherwise
// the executor's error as it is (domain.ErrRepoBusy when writers keep the
// lock, domain.ErrInvalidPrune for an expiry git does not read as a date):
// the CLI prints its text, which a wrapper would change.
// Concurrency: see GCService.
// Why a blank expiry is kept blank: it leaves git's default (gc.pruneExpire,
// two weeks), which protects objects written by tools that do not take the
// LedgerDB repository lock; "now" prunes at once.
//
// Time: O(p) here, plus git's walk of every object | Space: O(p), where p is
// the length of repoPath.
func (s *GCService) GC(ctx context.Context, repoPath string, opts GCOptions) error {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return err
	}
	return s.executor.RunGC(ctx, absRepoPath, strings.TrimSpace(opts.Prune))
}
