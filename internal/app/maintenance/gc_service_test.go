package maintenance

import (
	"context"
	"errors"
	"testing"
)

// fakeGCExecutor is a GCExecutor that keeps the expiry of the last RunGC and
// fails with err. A test presets prune to a sentinel to see whether, and
// with what, it was called. Like the git adapter's, it stands for an
// executor bound to the repository of the service, so no call names one.
type fakeGCExecutor struct {
	prune string
	err   error
}

// RunGC keeps its expiry and returns err.
func (f *fakeGCExecutor) RunGC(ctx context.Context, prune string) error {
	f.prune = prune
	return f.err
}

// TestGCServiceRunsGC checks that GC hands the executor the trimmed expiry;
// the executor is bound to the repository the service is bound to, by
// whoever builds both.
func TestGCServiceRunsGC(t *testing.T) {
	executor := &fakeGCExecutor{}
	service := NewGCService(t.TempDir(), executor)

	if err := service.GC(context.Background(), GCOptions{Prune: " now "}); err != nil {
		t.Fatalf("GC returned error: %v", err)
	}

	if executor.prune != "now" {
		t.Fatalf("expected prune 'now', got %q", executor.prune)
	}
}

// TestGCServiceKeepsGitDefaultPruneWhenUnset checks that a blank expiry
// reaches the executor as "", which keeps git's default of two weeks: a
// default of "now" would prune objects that tools which do not take the
// repository lock may still be writing.
func TestGCServiceKeepsGitDefaultPruneWhenUnset(t *testing.T) {
	for _, prune := range []string{"", "   "} {
		executor := &fakeGCExecutor{prune: "sentinel"}
		if err := NewGCService(t.TempDir(), executor).GC(context.Background(), GCOptions{Prune: prune}); err != nil {
			t.Fatalf("GC returned error: %v", err)
		}
		if executor.prune != "" {
			t.Fatalf("prune %q: expected the executor to get \"\" (git default), got %q", prune, executor.prune)
		}
	}
}

// TestGCServicePropagatesExecutorErrors checks that the executor's error
// reaches the caller and still matches its cause (a busy repository).
func TestGCServicePropagatesExecutorErrors(t *testing.T) {
	busy := errors.New("repository is busy")
	err := NewGCService(t.TempDir(), &fakeGCExecutor{err: busy}).GC(context.Background(), GCOptions{})
	if !errors.Is(err, busy) {
		t.Fatalf("expected the executor error, got %v", err)
	}
}
