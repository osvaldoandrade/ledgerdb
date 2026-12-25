package maintenance

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

// fakeGCExecutor is a GCExecutor that keeps the path and the expiry of the
// last RunGC and fails with err. A test presets repo or prune to a
// sentinel to see whether, and with what, it was called.
type fakeGCExecutor struct {
	repo  string
	prune string
	err   error
}

// RunGC keeps its arguments and returns err.
func (f *fakeGCExecutor) RunGC(ctx context.Context, repoPath, prune string) error {
	f.repo = repoPath
	f.prune = prune
	return f.err
}

// TestGCServiceRunsGC checks that GC hands the executor the absolute
// repository path and the trimmed expiry.
func TestGCServiceRunsGC(t *testing.T) {
	repoDir := t.TempDir()
	executor := &fakeGCExecutor{}
	service := NewGCService(executor)

	if err := service.GC(context.Background(), repoDir, GCOptions{Prune: " now "}); err != nil {
		t.Fatalf("GC returned error: %v", err)
	}

	expected, err := filepath.Abs(repoDir)
	if err != nil {
		t.Fatalf("Abs returned error: %v", err)
	}

	if executor.repo != expected {
		t.Fatalf("expected repo %s, got %s", expected, executor.repo)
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
		if err := NewGCService(executor).GC(context.Background(), t.TempDir(), GCOptions{Prune: prune}); err != nil {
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
	err := NewGCService(&fakeGCExecutor{err: busy}).GC(context.Background(), t.TempDir(), GCOptions{})
	if !errors.Is(err, busy) {
		t.Fatalf("expected the executor error, got %v", err)
	}
}
