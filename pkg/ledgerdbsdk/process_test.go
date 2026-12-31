package ledgerdbsdk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// hostTestRepo returns a host of its own, as a process has one, and the
// configuration of a client of a new, empty repository made through it,
// without remote and with relaxed durability. The pack files the host keeps
// open are closed when the test ends, before its directories are removed.
func hostTestRepo(t *testing.T) (*host, Config) {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	h := newHost()
	t.Cleanup(h.Close)
	if err := h.Git.NewStore(repo, gitrepo.StoreOptions{}).Init(context.Background()); err != nil {
		t.Fatalf("init repo: %v", err)
	}
	cfg := offlineTestConfig(repo)
	cfg.Durability = DurabilityRelaxed
	return h, cfg
}

// hostTestOpen returns how many clients h counts as open, and whether the
// timer that closes its pack files was ever started.
func hostTestOpen(h *host) (open int, timer bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.open, h.idle != nil
}

// TestAHostCountsItsClientsFromNewToTheirFirstClose checks the count that
// decides when a process stops holding its pack files: a client counts from
// New to its first Close, once, whatever is called on it afterwards; a New
// that fails counts nothing; and the timer of the host exists only once
// the count has come back to zero. A count that a second Close lowered
// again would close the files under the clients that are still open, and
// one that a failed New raised would keep them open for good.
func TestAHostCountsItsClientsFromNewToTheirFirstClose(t *testing.T) {
	ctx := context.Background()
	h, cfg := hostTestRepo(t)
	want := func(when string, open int, timer bool) {
		t.Helper()
		if got, started := hostTestOpen(h); got != open || started != timer {
			t.Fatalf("%s: %d clients open, timer started %v; want %d and %v", when, got, started, open, timer)
		}
	}
	want("a new host", 0, false)

	bad := cfg
	bad.Durability = "fast"
	if _, err := newClient(h, bad); err == nil {
		t.Fatal("New with an invalid durability succeeded")
	}
	want("after a New that failed", 0, false)

	first, err := newClient(h, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	second, err := newClient(h, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	want("two clients", 2, false)
	for range 3 {
		if err := first.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		want("the first closed", 1, false)
	}
	// A closed client still works, and opens its sidecar again: neither
	// counts it in again.
	if _, err := first.Put(ctx, "users", "u1", []byte(`{"a":1}`)); err != nil {
		t.Fatalf("Put through a closed client: %v", err)
	}
	if err := first.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex of a closed client: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	want("the first closed again", 1, false)
	if err := second.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	want("both closed", 0, true)

	third, err := newClient(h, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	want("a client after the last one closed", 1, true)
	if err := third.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	want("closed again", 0, true)
}

// TestOpenThatFailsLeavesNoClientCounted checks the two ways Open fails
// after New made its client: a sidecar that does not open, and a watch that
// does not start (AutoWatch with an interval the watch refuses). Each
// returns its error and no client, leaves the process with as many open
// clients as before, and, for the watch, leaves the sidecar it had opened
// closed: its -wal and -shm files are gone, as they are when the last
// connection to a sidecar closes. No test made Open fail.
func TestOpenThatFailsLeavesNoClientCounted(t *testing.T) {
	ctx := context.Background()
	repo := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	before, _ := hostTestOpen(process())

	cfg := offlineTestConfig(repo)
	cfg.Index.DBPath = filepath.Join(t.TempDir(), "what?.db")
	client, err := Open(ctx, cfg)
	if want := "sqlite path must not contain '?': " + cfg.Index.DBPath; client != nil || err == nil || err.Error() != want {
		t.Fatalf("Open with a sidecar path that cannot be opened = %v, %v; want no client and %q", client, err, want)
	}

	cfg = offlineTestConfig(repo)
	cfg.Index.DBPath = filepath.Join(t.TempDir(), "index.db")
	cfg.AutoWatch, cfg.Index.Interval = true, -time.Second
	client, err = Open(ctx, cfg)
	if client != nil || err == nil || err.Error() != "index watch interval must be > 0" {
		t.Fatalf("Open with a watch that cannot start = %v, %v; want no client and the refusal of the interval", client, err)
	}
	if _, err := os.Stat(cfg.Index.DBPath); err != nil {
		t.Fatalf("the sidecar Open created before the watch failed: %v", err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(cfg.Index.DBPath + suffix); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s%s is still there (stat error: %v): Open left the sidecar open", cfg.Index.DBPath, suffix, err)
		}
	}

	if after, _ := hostTestOpen(process()); after != before {
		t.Fatalf("%d clients open after two failed Open calls, %d before", after, before)
	}
}
