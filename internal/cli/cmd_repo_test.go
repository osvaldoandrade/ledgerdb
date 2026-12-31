package cli

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of `status` on a fake store. The command reads the repository
// through its store itself, where a use case (repoapp.StatusService) stood
// between the two: these are the tests of that use case, each under the
// name it had, asserting at the command what it asserted there.

// statusRepo is a Repository whose manifest loads and whose status is read
// from itself: it counts the reads and answers with the scripted status and
// err. Like the store it stands for, it is bound to one repository, so no
// read names one.
//
// Invariants: the embedded Repository is nil, so any other command panics.
// Concurrency: one command at a time.
type statusRepo struct {
	Repository // nil: only LoadManifest and StatusReader are called

	calls  int
	status domain.RepoStatus
	err    error
}

// LoadManifest returns the zero manifest, so that the pre-run of the root
// passes whatever --repo is.
func (*statusRepo) LoadManifest(context.Context, Config, string) (domain.Manifest, error) {
	return domain.Manifest{}, nil
}

// StatusReader returns r as the store `status` reads.
func (r *statusRepo) StatusReader(Config) StatusReader { return r }

// LoadStatus counts the read and returns the scripted status and err.
func (r *statusRepo) LoadStatus(context.Context) (domain.RepoStatus, error) {
	r.calls++
	return r.status, r.err
}

// runStatus runs `status --json` on store with --repo as given, through
// invoke, and returns how it ended.
func runStatus(store *statusRepo, repo string) cliRun {
	return invoke(context.Background(), invocation{Args: []string{"--repo", repo, "--json", "status"}, Deps: Deps{Repo: store}})
}

// TestStatusRequiresPath checks that status on a blank repository refuses
// it with domain.ErrRepoPathRequired, a validation error, without asking
// the store.
func TestStatusRequiresPath(t *testing.T) {
	t.Parallel()
	store := &statusRepo{}
	run := runStatus(store, " ")
	if !errors.Is(run.Err, domain.ErrRepoPathRequired) || run.Code != ExitInvalid {
		t.Fatalf("expected ErrRepoPathRequired and exit %d, got %v and exit %d", ExitInvalid, run.Err, run.Code)
	}
	if store.calls != 0 {
		t.Fatalf("the store was asked %d time(s) about a blank repository", store.calls)
	}
}

// TestStatusNormalizesPath checks that the status names the absolute path
// the driver made of "repo", whatever the store said, and that the store is
// asked once. (The name is kept from when the use case resolved the path
// itself; the pre-run resolves it now, and binds the command to it.)
func TestStatusNormalizesPath(t *testing.T) {
	t.Parallel()
	store := &statusRepo{status: domain.RepoStatus{Path: "from the store"}}
	expected, err := filepath.Abs("repo")
	if err != nil {
		t.Fatalf("failed to build abs path: %v", err)
	}

	run := runStatus(store, "repo")
	if run.Err != nil {
		t.Fatalf("status returned error: %v", run.Err)
	}
	status := decodeJSON[statusOutput](t, run.Stdout)
	if status.Path != expected || store.calls != 1 {
		t.Fatalf("expected path %q from one store call, got %q from %d", expected, status.Path, store.calls)
	}
}

// TestCharStatusResult pins that status prints the store's status unchanged
// except for the path, which is always the path the command is bound to
// (the absolute path the pre-run makes of --repo), that a store error comes
// back as it is with nothing printed, and that a blank repository is
// refused with domain.ErrRepoPathRequired itself.
func TestCharStatusResult(t *testing.T) {
	t.Parallel()
	created := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	stored := domain.RepoStatus{
		Path:        "/somewhere/else",
		IsBare:      true,
		HasHead:     true,
		HeadHash:    "0123456789abcdef0123456789abcdef01234567",
		HasManifest: true,
		Manifest:    domain.Manifest{Version: 2, Name: "shop", CreatedAt: created, StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend, AppliedMigrations: []string{"0001_init"}},
	}
	target, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &statusRepo{status: stored}

	run := runStatus(store, target)
	if run.Err != nil {
		t.Fatalf("status: %v", run.Err)
	}
	want := statusOutput{
		Path: target, Bare: true, Head: stored.HeadHash,
		Manifest: &manifestOutput{Version: 2, Name: "shop", StreamLayout: "flat", HistoryMode: "amend", CreatedAt: "2025-01-02T03:04:05Z"},
	}
	if got := decodeJSON[statusOutput](t, run.Stdout); !reflect.DeepEqual(got, want) || store.calls != 1 {
		t.Fatalf("status\n got %+v (manifest %+v)\nwant %+v (manifest %+v)\n(store asked %d times)", got, got.Manifest, want, want.Manifest, store.calls)
	}

	boom := errors.New("not a git repository")
	run = runStatus(&statusRepo{status: stored, err: boom}, target)
	if run.Err != boom || run.Stdout != "" {
		t.Fatalf("store error: stdout %q, err %v", run.Stdout, run.Err)
	}

	run = runStatus(store, "")
	if run.Err != domain.ErrRepoPathRequired || run.Stdout != "" {
		t.Fatalf("blank path: stdout %q, err %v", run.Stdout, run.Err)
	}
}
