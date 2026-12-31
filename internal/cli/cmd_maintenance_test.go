package cli

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of `maintenance gc` on a fake store. The command runs git gc
// through the store itself, where a use case (maintenanceapp.GCService)
// stood between the two: these are the tests of that use case, each under
// the name it had, asserting at the command what it asserted there.

// gcMaintenance is a Maintenance whose `maintenance gc` runs on itself: it
// keeps the expiry of the last RunGC and fails with err. A test presets
// prune to a sentinel to see whether, and with what, it was called. Like
// the store it stands for, it is bound to the repository of the invocation,
// so no call names one.
//
// Invariants: the embedded Maintenance is nil, so any other command panics.
// Concurrency: one command at a time.
type gcMaintenance struct {
	Maintenance // nil: only GarbageCollector is called

	prune string
	err   error
}

// GarbageCollector returns m as the store `maintenance gc` runs on.
func (m *gcMaintenance) GarbageCollector(Config) GarbageCollector { return m }

// RunGC keeps its expiry and returns err.
func (m *gcMaintenance) RunGC(_ context.Context, prune string) error {
	m.prune = prune
	return m.err
}

// runGC runs `maintenance gc` with args on store, in the repository at
// repo, through invoke, and returns how it ended.
func runGC(t *testing.T, store *gcMaintenance, repo string, args ...string) cliRun {
	t.Helper()
	args = append([]string{"--repo", repo, "maintenance", "gc"}, args...)
	return invoke(context.Background(), invocation{Args: args, Deps: Deps{Repo: portsRepo{}, Maintenance: store}})
}

// TestGCServiceRunsGC checks that gc hands the store the trimmed expiry;
// the store is bound to the repository of the invocation, by whoever
// builds both.
func TestGCServiceRunsGC(t *testing.T) {
	t.Parallel()
	store := &gcMaintenance{}

	if run := runGC(t, store, t.TempDir(), "--prune", " now "); run.Err != nil {
		t.Fatalf("GC returned error: %v", run.Err)
	}

	if store.prune != "now" {
		t.Fatalf("expected prune 'now', got %q", store.prune)
	}
}

// TestGCServiceKeepsGitDefaultPruneWhenUnset checks that a blank expiry
// reaches the store as "", which keeps git's default of two weeks: a
// default of "now" would prune objects that tools which do not take the
// repository lock may still be writing.
func TestGCServiceKeepsGitDefaultPruneWhenUnset(t *testing.T) {
	t.Parallel()
	for _, prune := range []string{"", "   "} {
		store := &gcMaintenance{prune: "sentinel"}
		if run := runGC(t, store, t.TempDir(), "--prune", prune); run.Err != nil {
			t.Fatalf("GC returned error: %v", run.Err)
		}
		if store.prune != "" {
			t.Fatalf("prune %q: expected the store to get \"\" (git default), got %q", prune, store.prune)
		}
	}
}

// TestGCServicePropagatesExecutorErrors checks that the store's error
// reaches the caller and still matches its cause (a busy repository).
func TestGCServicePropagatesExecutorErrors(t *testing.T) {
	t.Parallel()
	busy := errors.New("repository is busy")
	run := runGC(t, &gcMaintenance{err: busy}, t.TempDir())
	if !errors.Is(run.Err, busy) {
		t.Fatalf("expected the store's error, got %v", run.Err)
	}
}

// TestCharGCErrors pins that gc stops on a blank repository before the
// store is called and that the store's error is returned as it is: the CLI
// maps the adapter's "repository busy" and usage errors to exit codes by
// identity, so a wrapper added here would change them.
func TestCharGCErrors(t *testing.T) {
	t.Parallel()
	store := &gcMaintenance{prune: "untouched"}
	for _, repoPath := range []string{"", " \t"} {
		if run := runGC(t, store, repoPath, "--prune", "now"); run.Err != domain.ErrRepoPathRequired {
			t.Fatalf("path %q: error %v", repoPath, run.Err)
		}
	}
	if store.prune != "untouched" {
		t.Fatalf("the store was called with the expiry %q", store.prune)
	}

	busy := errors.New("repository is busy")
	if run := runGC(t, &gcMaintenance{err: busy}, t.TempDir()); run.Err != busy {
		t.Fatalf("error %v, want the store's error itself", run.Err)
	}
}
