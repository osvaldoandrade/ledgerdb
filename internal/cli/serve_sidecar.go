package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// writeThrough brings --index-db to main when the request that ended with
// request may have left it behind, and returns the outcome for the response:
// nil when there was nothing to do. Whether it may be behind, and whether a
// sync that failed is tried again, is the decision of the write-through
// policy of the index use case (indexapp.WriteThroughPolicy), which is asked
// with the head of main after the request and with whether the request ran
// a command that changes what the index reads (wrote); serve reads main,
// runs the sync and reports.
//
// Guarantees: a failure never fails the request: it is reported in the
// response, and logged as a warning. After one, a request that changed
// nothing does not run the same sync again before the backoff of the policy
// is over: its response repeats the failure.
//
// Time: O(p) | Space: O(p), plus a read of the main ref and the sync, where
// p is the length of the repository paths.
func (s *server) writeThrough(ctx context.Context, request invocationResult) *serveIndexSync {
	// An unreadable main counts as no commit: nothing to bring the sidecar to.
	head, err := s.deps.Resident.MainHead(ctx, s.cfg)
	if err != nil {
		head = ""
	}
	due, failed := s.through.Due(head, s.wrote(request))
	switch {
	case due:
	case failed != nil:
		return &serveIndexSync{Error: failed.Error()}
	default:
		return nil
	}
	result, err := s.syncIndex(ctx, request)
	s.through.Ran(head, result, err)
	if err != nil {
		s.log.Warn("serve: index write-through failed", "db", s.indexDB, "error", err.Error())
		return &serveIndexSync{Error: err.Error()}
	}
	return &serveIndexSync{OK: true, LastCommit: result.LastCommit}
}

// wrote reports whether the request that ended with result ran, on the serve
// repository, a command that changes what the index reads (roleMutating),
// however it ended.
//
// Guarantees: false for a request that panicked, whose result names no
// command.
// Why the exit code is not asked: a write that committed and could not say
// whether it is durable exits 1, and a command that changed the index specs
// of a collection may fail after it wrote them; the sidecar is behind all
// the same. A sync after a command that wrote nothing finds nothing to
// apply.
//
// Time: O(p) | Space: O(p), where p is the length of the repository paths.
func (s *server) wrote(result invocationResult) bool {
	return result.Cmd != nil && serveRoleOf(result.Cmd) == roleMutating && sameDir(result.Options.RepoFlag, s.cfg.RepoPath)
}

// sameDir reports whether the paths a and b, trimmed and made absolute, name
// the same directory; a path that cannot be made absolute names none.
//
// Time: O(p) | Space: O(p), where p is the length of the paths.
func sameDir(a, b string) bool {
	absA, errA := filepath.Abs(strings.TrimSpace(a))
	absB, errB := filepath.Abs(strings.TrimSpace(b))
	return errA == nil && errB == nil && absA == absB
}

// syncIndex brings --index-db to main with the index sync use case, as
// `index sync --mode state --fetch=false --fast --batch-commits 200` runs
// it, after the request that ended with request, and survives a panic of
// the sync.
//
// Guarantees: a panic of the sync is logged with its stack, under a message
// of its own ("serve: index write-through panicked": the request it follows
// did not panic, and may have succeeded), and returned as the error
// "internal error: <value>", like the panic of a request.
// Errors: those of runIndexSync.
//
// Time: O(1) | Space: O(1), plus the index sync.
func (s *server) syncIndex(ctx context.Context, request invocationResult) (result indexapp.SyncResult, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.log.Error("serve: index write-through panicked", "panic", recovered, "stack", string(debug.Stack()))
			result, err = indexapp.SyncResult{}, fmt.Errorf("internal error: %v", recovered)
		}
	}()
	return s.runIndexSync(ctx, request)
}

// runIndexSync is one state sync of --index-db from the serve repository,
// without a fetch and with relaxed SQLite durability, on the sidecar serve
// keeps open: it opens it when it is not open (the first write-through, and
// the one after a sync that failed), and syncs.
//
// Guarantees: a sync that succeeds leaves the sidecar open for the next
// one; one that fails or panics closes it, so that the next write-through
// starts from a sidecar it opened and checked itself. A sidecar whose file
// was removed, or replaced by another, since serve opened it is closed and
// opened again at its path, where it is rebuilt, as every write-through did
// when each opened the sidecar itself (sidecarMoved). The history mode of
// the repository, which says whether a sidecar whose commit vanished is
// rebuilt, is as fresh as the request (format).
// Errors: those of format, of opening the sidecar and of the sync, as they
// are; the error of closing the sidecar after a sync that failed, joined to
// the error of the sync; the error of closing a sidecar whose file moved,
// before anything is synced.
// Why the sidecar stays open: opening it costs a connection, its settings,
// the check of its schema and, in the first transaction of every
// collection, a scan of every row for the duplicates of its unique indexes,
// which a sidecar that stayed open vouches for; and closing it copies its
// log into the database. Every write of serve paid all of it.
//
// Time: O(1) | Space: O(1), plus format, the opening of the sidecar when it
// is not open, and the sync.
func (s *server) runIndexSync(ctx context.Context, request invocationResult) (result indexapp.SyncResult, err error) {
	cfg := s.cfg
	if cfg.StreamLayout, cfg.HistoryMode, err = s.format(ctx, request); err != nil {
		return indexapp.SyncResult{}, err
	}
	if s.syncer != nil && s.sidecarMoved() {
		if err := s.closeSidecar(); err != nil {
			return indexapp.SyncResult{}, err
		}
	}
	if s.syncer == nil {
		sidecar, err := s.deps.Index.IndexSync(ctx, cfg, s.indexDB, true)
		if err != nil {
			return indexapp.SyncResult{}, err
		}
		s.sidecar, s.syncer = sidecar, sidecar.New(nil)
		// nil when the file cannot be looked at: every sync then opens it.
		s.sidecarFile, _ = os.Stat(s.indexDB)
	}
	synced := false
	defer func() {
		if !synced {
			// Also on the way out of a panic, whose value syncIndex reports.
			err = errors.Join(err, s.closeSidecar())
		}
	}()
	result, err = s.syncer.Sync(ctx, indexapp.SyncOptions{
		Mode:           indexapp.ModeState,
		AllowReset:     indexapp.ResetAllowed(cfg.HistoryMode),
		BatchCommits:   writeThroughBatch,
		StateBatchSize: indexapp.DefaultStateBatchSize,
	})
	synced = err == nil
	return result, err
}

// format returns the stream layout and the history mode of the serve
// repository for the write-through after the request that ended with
// request: the ones the pre-run of that request read from its manifest,
// when the request worked on the serve repository and loaded it; else the
// ones of the manifest, loaded now.
//
// Guarantees: never older than the request. serve keeps no manifest: a
// request reads the manifest of its repository in its own pre-run, as the
// same command does in a process of its own, so the write-through after it
// needs no second read, and a manifest that a command of serve or another
// process wrote in between is read by the next request like any other. The
// load here is left to a write-through after a request that read none of
// the serve repository: one that names another repository or none
// (version), one whose command works without the manifest (init, doctor,
// maintenance run, repair manifest, restore), and one whose pre-run failed.
// Errors: those of Repository.LoadManifest, as they are.
//
// Time: O(1) | Space: O(1), plus the load of the manifest when the request
// read none.
func (s *server) format(ctx context.Context, request invocationResult) (domain.StreamLayout, domain.HistoryMode, error) {
	if o := request.Options; o != nil && o.manifest && o.RepoPath == s.cfg.RepoPath {
		return o.StreamLayout, o.HistoryMode, nil
	}
	manifest, err := s.deps.Repo.LoadManifest(ctx, s.cfg, s.cfg.RepoPath)
	return manifest.StreamLayout, manifest.HistoryMode, err
}

// sidecarMoved reports whether --index-db no longer names the file serve
// holds open: the file was removed, or another one took its name.
//
// Guarantees: true when the path cannot be looked at, and when the file
// could not be looked at as it was opened.
// Why serve looks, one stat for every sync: an open file outlives its name,
// so serve would go on syncing into a sidecar nobody can open, and report
// each sync as a success; removing the sidecar is how its rebuild is asked
// for. On Windows the file serve holds cannot be removed or renamed, and
// the look finds it where it was.
//
// Time: O(1) | Space: O(1): one stat of the path (on Windows, of the file
// too, the first time).
func (s *server) sidecarMoved() bool {
	now, err := os.Stat(s.indexDB)
	return err != nil || !os.SameFile(s.sidecarFile, now)
}

// closeSidecar closes the sidecar serve keeps open, if it does, and forgets
// it: the next write-through opens it again.
//
// Guarantees: serve holds no sidecar when it returns, also when the close
// failed or panicked.
// Errors: the error of closing the sidecar, as it is.
//
// Time: O(1) | Space: O(1), plus the close of the sidecar, which copies its
// log into the database.
func (s *server) closeSidecar() error {
	if s.syncer == nil {
		return nil
	}
	sidecar := s.sidecar
	s.sidecar, s.syncer, s.sidecarFile = Sidecar{}, nil, nil
	return sidecar.Close()
}

// closeIndex closes the sidecar serve still holds open when its loop ends
// (closeSidecar). A failure is logged as a warning: the loop has no
// response left to report it in, and the next sync of the sidecar, by serve
// or by index sync, starts from what the sidecar recorded.
//
// Time: see closeSidecar.
func (s *server) closeIndex() {
	if err := s.closeSidecar(); err != nil {
		s.log.Warn("serve: index close failed", "db", s.indexDB, "error", err.Error())
	}
}
