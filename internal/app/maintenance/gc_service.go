package maintenance

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
)

type GCService struct {
	executor GCExecutor
}

func NewGCService(executor GCExecutor) *GCService {
	return &GCService{executor: executor}
}

// GC runs git garbage collection. An empty opts.Prune keeps git's default
// expiry for unreachable objects (gc.pruneExpire, two weeks), which protects
// objects written by tools that do not take the LedgerDB repository lock;
// "now" prunes immediately. The executor serializes gc with LedgerDB writers.
func (s *GCService) GC(ctx context.Context, repoPath string, opts GCOptions) error {
	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return err
	}

	prune := strings.TrimSpace(opts.Prune)
	return s.executor.RunGC(ctx, absRepoPath, prune)
}
