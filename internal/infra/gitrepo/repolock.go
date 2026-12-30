package gitrepo

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// LockRepoShared takes the repository lock of repoPath shared, as a writer
// does: it is objstore.LockRepoShared, kept importable from this package
// under its name for the code outside the adapter that takes the writers' lock
// (the tests of the CLI hold it to keep maintenance waiting). The adapter
// itself calls objstore.
//
// Errors, concurrency and cost: those of objstore.LockRepoShared.
func LockRepoShared(ctx context.Context, repoPath string, timeout time.Duration) (*objstore.RepoLock, error) {
	return objstore.LockRepoShared(ctx, repoPath, timeout)
}
