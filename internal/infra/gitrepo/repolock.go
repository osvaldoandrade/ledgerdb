package gitrepo

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// LockRepoShared takes the repository lock of repoPath shared, as a writer
// does: it is objstore.LockRepoShared under the name of this package. Only
// tests call it: those of the CLI hold the writers' lock with it to keep
// maintenance waiting (TestCharacterizationBusyRepository,
// TestMaintenanceRunIgnoresBrokenManifestAndReportsBusy). The adapter
// itself calls objstore.
//
// Errors, concurrency and cost: those of objstore.LockRepoShared.
func LockRepoShared(ctx context.Context, repoPath string, timeout time.Duration) (*objstore.RepoLock, error) {
	return objstore.LockRepoShared(ctx, repoPath, timeout)
}
