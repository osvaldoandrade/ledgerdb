package gitrepo

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/maint"
)

// ReadRecord loads the last maintenance record of the repository of m; ok
// is false when maintenance never ran. See maint.ReadRecord.
//
// Errors: ctx.Err() itself, before anything is read; requireGitDir's;
// maint.ReadRecord's.
//
// Time: O(s) | Space: O(s), with s as in maint.ReadRecord.
func (m *Maintainer) ReadRecord(ctx context.Context) (domain.MaintenanceRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return domain.MaintenanceRecord{}, false, err
	}
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return domain.MaintenanceRecord{}, false, err
	}
	return maint.ReadRecord(gitDir)
}

// WriteRecord replaces the maintenance record of the repository of m with
// record, atomically; see maint.WriteRecord, which writes it.
//
// Guarantees: those of maint.WriteRecord. The file is flushed before the
// rename and the git directory after it, the second on a best-effort
// basis, at every durability (Runtime.persistFile).
// Errors: ctx.Err() itself, before anything is written (a maintenance run
// records how it ended with a context that is not canceled, so that an
// interrupted run is still recorded); requireGitDir's; maint.WriteRecord's.
// Concurrency: two writers race and the last rename wins, whole.
//
// Time: O(1) | Space: O(1): the record has a bounded size.
func (m *Maintainer) WriteRecord(ctx context.Context, record domain.MaintenanceRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	gitDir, err := requireGitDir(m.repoPath)
	if err != nil {
		return err
	}
	return maint.WriteRecord(gitDir, record, m.rt.persistFile(true))
}
