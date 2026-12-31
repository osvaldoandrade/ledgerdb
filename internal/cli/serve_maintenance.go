package cli

import (
	"context"
	"fmt"
	"runtime/debug"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
)

// maybeMaintain runs maintenance between requests when the due policy of the
// maintenance use case says so (maintenanceapp.DuePolicy): enabled, outside
// the backoff of earlier failures, and with enough objects written since the
// last run. It counts the objects of the serve repository through
// Resident.ObjectStats and runs `maintenance run` on it, with the sidecar of
// --index-db, through the use case of Maintenance.RunService, which gives
// up on the repository lock after autoMaintenanceLockTimeout.
//
// Guarantees: a count that cannot be read skips the period, without telling
// the policy. A skipped check is logged at debug level, a failure as a
// warning with the wait before the next attempt, a success as info. A panic
// of the count or of the run is logged as an error with its stack, counts
// for the policy as a run that failed, so that the next idle periods wait
// as they do after any failure, and ends the period only: the loop goes on
// answering requests, where the panic used to end the process, with every
// request after it.
//
// Time: O(1) | Space: O(1), plus the count and the maintenance run.
func (s *server) maybeMaintain(ctx context.Context) {
	if !s.due.Ready() {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			wait := s.due.Ran(maintenanceapp.RunResult{}, fmt.Errorf("internal error: %v", recovered))
			s.log.Error("serve: auto-maintenance panicked", "repo", s.cfg.RepoPath, "panic", recovered, "stack", string(debug.Stack()), "retry_in", wait)
		}
	}()
	stats, err := s.deps.Resident.ObjectStats(ctx, s.cfg)
	if err != nil {
		s.log.Debug("serve: auto-maintenance check skipped", "repo", s.cfg.RepoPath, "error", err)
		return
	}
	if !s.due.Due(stats) {
		return
	}
	result, err := s.deps.Maintenance.RunService(s.cfg).Run(ctx, maintenanceapp.RunOptions{
		DBPath:      s.indexDB,
		LockTimeout: autoMaintenanceLockTimeout,
	})
	if wait := s.due.Ran(result, err); err != nil {
		s.log.Warn("serve: auto-maintenance failed", "repo", s.cfg.RepoPath, "error", err, "retry_in", wait)
		return
	}
	s.log.Info("serve: auto-maintenance complete", "repo", s.cfg.RepoPath, "strategy", result.Strategy,
		"pending_before", result.Before.PendingObjects, "pending_after", result.After.PendingObjects,
		"duration", result.Duration())
}
