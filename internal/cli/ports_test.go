package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of the ports of the commands: each family of Deps hands a command
// its use case as the small interface the command declares, so these tests
// run commands on fakes, without git and without a sidecar.

// portsRepo is a Repository whose manifest is an amend, flat one, so that a
// test can tell the Config of the invocation carries it to the families.
//
// Invariants: the embedded Repository is nil; a command that called any
// other method would panic.
type portsRepo struct {
	Repository // nil: only LoadManifest is called
}

// LoadManifest returns the manifest of portsRepo.
func (portsRepo) LoadManifest(context.Context, Config, string) (domain.Manifest, error) {
	return domain.Manifest{StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend}, nil
}

// portsDocs is a Documents whose `doc get` is itself: it records the Config
// it was asked for and the document it was asked to read, and answers with
// result and err.
//
// Invariants: the embedded Documents is nil, so any other doc command
// panics. Concurrency: one command at a time.
type portsDocs struct {
	Documents // nil: only GetService is called

	cfg               Config // the Config of the last GetService
	collection, docID string // the arguments of the last Get
	result            docapp.GetResult
	err               error
}

// GetService records cfg and returns d as the use case of `doc get`.
func (d *portsDocs) GetService(cfg Config) DocGetter {
	d.cfg = cfg
	return d
}

// Get records its arguments and returns the result and the error held.
func (d *portsDocs) Get(_ context.Context, collection, docID string) (docapp.GetResult, error) {
	d.collection, d.docID = collection, docID
	return d.result, d.err
}

// TestACommandRunsOnAFakeUseCase checks what the ports of the commands are
// for: `doc get` runs on a use case a test wrote, which a family of Deps
// hands it as cli.DocGetter. The command asks the family with the Config of
// its invocation (the repository the pre-run resolved, the format of the
// manifest), calls the use case with its arguments, prints its result, and
// classifies its error by the sentinel it matches.
func TestACommandRunsOnAFakeUseCase(t *testing.T) {
	isolateCLIEnv(t)
	repo := filepath.Join(t.TempDir(), "repo")
	docs := &portsDocs{result: docapp.GetResult{Payload: []byte(`{"a":1}`), TxHash: "h1", TxID: "t1", Op: domain.TxOpPut}}
	run := func() (int, string, string) {
		var stdout, stderr bytes.Buffer
		code := runInvocation(context.Background(), invocation{
			Args:   []string{"--repo", repo, "--json", "doc", "get", "users", "u1"},
			Stdout: &stdout, Stderr: &stderr, Deps: Deps{Repo: portsRepo{}, Docs: docs, Logging: plainLogging{}},
		}).Code
		return code, stdout.String(), stderr.String()
	}

	code, stdout, stderr := run()
	if code != 0 || stderr != "" {
		t.Fatalf("doc get on a fake use case: exit %d, stderr %q", code, stderr)
	}
	for _, want := range []string{`"a": 1`, `"tx_hash": "h1"`, `"tx_id": "t1"`, `"op": "put"`} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout %q does not hold %s", stdout, want)
		}
	}
	if docs.collection != "users" || docs.docID != "u1" {
		t.Errorf("the use case read %q/%q, want users/u1", docs.collection, docs.docID)
	}
	if docs.cfg.RepoPath != repo || docs.cfg.StreamLayout != domain.StreamLayoutFlat || docs.cfg.HistoryMode != domain.HistoryModeAmend {
		t.Errorf("the family was asked with %+v; want the repository %s and the format of the manifest (flat, amend)", docs.cfg, repo)
	}

	docs.err = fmt.Errorf("read users/u1: %w", domain.ErrDocNotFound)
	code, stdout, stderr = run()
	if code != ExitNotFound || stdout != "" || !strings.Contains(stderr, `"kind": "not_found"`) || !strings.Contains(stderr, "read users/u1: ") {
		t.Fatalf("doc get whose use case fails: exit %d, stdout %q, stderr %q; want exit %d and the error of the use case as not_found", code, stdout, stderr, ExitNotFound)
	}
}

// portsIndex is an Index whose IndexSync is open, so that a test decides how
// the opening of the sidecar ends.
//
// Invariants: the embedded Index is nil, so a command that reached the
// metrics, the audit log or query explain would panic.
type portsIndex struct {
	Index // nil: only IndexSync is called

	open func(ctx context.Context) (func(indexapp.Observer) IndexSyncer, io.Closer, error)
}

// IndexSync returns what open returns for ctx.
func (i portsIndex) IndexSync(ctx context.Context, _ Config, _ string, _ bool) (func(indexapp.Observer) IndexSyncer, io.Closer, error) {
	return i.open(ctx)
}

// TestIndexWatchEndsCleanlyWhenItsContextEndsWhileTheSidecarOpens checks the
// promise of index watch that a signal ends it with exit code 0, now that
// the opening of the sidecar runs under the context of the command: when the
// context ends while the sidecar opens, the opening fails with the error of
// the context, and the watch must end as it does when a signal interrupts a
// sync, without an error. An opening that fails for another reason is still
// the error of the command.
func TestIndexWatchEndsCleanlyWhenItsContextEndsWhileTheSidecarOpens(t *testing.T) {
	isolateCLIEnv(t)
	repo := filepath.Join(t.TempDir(), "repo")
	args := []string{"--repo", repo, "index", "watch", "--db", filepath.Join(t.TempDir(), "index.db"), "--interval", "1ms"}
	run := func(ctx context.Context, index Index) (int, string) {
		var stderr bytes.Buffer
		code := runInvocation(ctx, invocation{Args: args, Stdout: io.Discard, Stderr: &stderr, Deps: Deps{Repo: portsRepo{}, Index: index, Logging: plainLogging{}}}).Code
		return code, stderr.String()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	interrupted := portsIndex{open: func(ctx context.Context) (func(indexapp.Observer) IndexSyncer, io.Closer, error) {
		cancel() // the signal arrives while the sidecar opens
		<-ctx.Done()
		return nil, nil, fmt.Errorf("open sqlite index: %w", ctx.Err())
	}}
	if code, stderr := run(ctx, interrupted); code != 0 || stderr != "" {
		t.Errorf("a watch interrupted while its sidecar opens: exit %d, stderr %q; want exit 0 and no error", code, stderr)
	}

	broken := errors.New("open sqlite index: file is not a database")
	failing := portsIndex{open: func(context.Context) (func(indexapp.Observer) IndexSyncer, io.Closer, error) {
		return nil, nil, broken
	}}
	if code, stderr := run(context.Background(), failing); code != ExitInternal || !strings.Contains(stderr, broken.Error()) {
		t.Errorf("a watch whose sidecar does not open: exit %d, stderr %q; want exit %d and the error", code, stderr, ExitInternal)
	}
}
