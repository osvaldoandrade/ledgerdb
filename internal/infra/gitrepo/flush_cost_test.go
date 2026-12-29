package gitrepo

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// flushLog records, in order, every flush a runtime performs, by the
// primitive that performed it: of a write, "write out <file>", "barrier
// <file>", "write out dir <directory>", "write out object <file>" and "flush
// dir <directory>" (durabilityOps); of the small files next to a
// repository, "flush file <file>" and "flush dir <directory>"
// (platform.FileWriter). Safe for concurrent use.
type flushLog struct {
	mu     sync.Mutex
	events []string
}

// install makes rt record its flushes in l, each still done by the
// primitive it had.
func (l *flushLog) install(rt *Runtime) {
	note := func(kind, path string) {
		l.mu.Lock()
		l.events = append(l.events, kind+" "+path)
		l.mu.Unlock()
	}
	file := func(kind string, flush func(*os.File) error) func(*os.File) error {
		return func(f *os.File) error { note(kind, f.Name()); return flush(f) }
	}
	path := func(kind string, flush func(string) error) func(string) error {
		return func(p string) error { note(kind, p); return flush(p) }
	}
	ops := &rt.durability
	ops.writeout = file("write out", ops.writeout)
	ops.barrier = path("barrier", ops.barrier)
	ops.dir = path("write out dir", ops.dir)
	ops.external = path("write out object", ops.external)
	ops.fullDir = path("flush dir", ops.fullDir)
	rt.files.SyncFile = file("flush file", (*os.File).Sync)
	rt.files.SyncDir = path("flush dir", platformDurabilityOps.fullDir)
}

// take returns what was recorded since the last take, with root, the
// repository of the test, written as ".", every number as "*" (the random
// part of the name of a temporary file) and "/" between the elements of a
// path.
func (l *flushLog) take(root string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.events))
	for _, event := range l.events {
		event = filepath.ToSlash(strings.ReplaceAll(event, root, "."))
		out = append(out, regexp.MustCompile(`[0-9]+`).ReplaceAllString(event, "*"))
	}
	l.events = l.events[:0]
	return out
}

// TestConfigurationWritesFlushWhatTheyAlwaysDid pins what the writes of the
// configuration of a repository cost in flushes, each of which waits for
// the device (milliseconds on a laptop, the whole run time of the command
// several times over). The store calls of `ledgerdb init` (Init and
// WriteManifest), of `collection apply` (WriteSchema) and of `migrate apply`
// (WriteSchema, then WriteManifest over the file that is there) flush
// nothing, at any durability: db.yaml, schema.json and indexes.json are
// replaced by a rename and never flushed, as the in-place write they
// replace never flushed them. The files that always were a new file renamed
// into place keep the flushes their writers had, no more: the policy of
// `collection apply --enforce-schema` is flushed before its rename and its
// directory is not; the maintenance record and the db.yaml of `repair
// manifest` are flushed before the rename and their directory after it. A
// flush added to any of them shows here before it shows in a timing.
func TestConfigurationWritesFlushWhatTheyAlwaysDid(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	schema := []byte(`{"type":"object"}`)
	indexes := []domain.IndexSpec{{Name: "name", Fields: []string{"name"}}}
	for _, durability := range []domain.Durability{domain.DurabilityFull, domain.DurabilityOrdered, domain.DurabilityRelaxed} {
		t.Run(string(durability), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			var log flushLog
			log.install(rt)
			repo := filepath.Join(t.TempDir(), "repo")
			store := rt.NewStore(repo, StoreOptions{Durability: durability})
			manifest := domain.NewManifest("repo", time.Unix(1700000000, 0))
			applied := manifest
			applied.AppliedMigrations = []string{"0001_users.json"}

			for _, step := range []struct {
				name string
				run  func() error
				want []string
			}{
				{"init: the repository", func() error { return store.Init(ctx) }, nil},
				{"init: db.yaml", func() error { return store.WriteManifest(ctx, manifest) }, nil},
				{"collection apply: new files", func() error { return store.WriteSchema(ctx, "users", schema, indexes) }, nil},
				{"collection apply: the files that are there", func() error { return store.WriteSchema(ctx, "users", schema, indexes) }, nil},
				{"collection apply: no index", func() error { return store.WriteSchema(ctx, "users", schema, nil) }, nil},
				{"migrate apply: the collection", func() error { return store.WriteSchema(ctx, "orders", schema, indexes) }, nil},
				{"migrate apply: db.yaml", func() error { return store.WriteManifest(ctx, applied) }, nil},
				{"collection apply --enforce-schema", func() error {
					return store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{EnforceSchema: true})
				}, []string{"flush file ./collections/users/.policy-*.json"}},
				{"maintenance record", func() error {
					return rt.NewMaintainer(repo).WriteRecord(ctx, domain.MaintenanceRecord{Version: 1, Status: "ok"})
				}, []string{"flush file ./.ledgerdb-maintenance.json.*.tmp", "flush dir ."}},
				{"repair manifest", func() error { return rt.NewManifestRepair(repo).ReplaceManifest(ctx, manifest) },
					[]string{"flush file ./db.yaml.tmp-*", "flush dir ."}},
			} {
				if err := step.run(); err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
				if got := log.take(repo); !slices.Equal(got, step.want) {
					t.Fatalf("%s flushed %q, want %q", step.name, got, step.want)
				}
			}
			// The steps did write: the log was empty because nothing was
			// flushed, not because nothing happened.
			if got, err := store.LoadManifest(ctx); err != nil || !slices.Equal(got.AppliedMigrations, manifest.AppliedMigrations) {
				t.Fatalf("db.yaml after the repair = %+v, %v", got, err)
			}
			if got, err := store.ReadCollectionPolicy(ctx, "users"); err != nil || !got.EnforceSchema {
				t.Fatalf("the policy written = %+v, %v", got, err)
			}
		})
	}
}

// TestTruncateFlushesItsTwoBranchesOnly pins the flushes of `truncate
// --yes`: each of its two branches moves as any ref does outside a write
// (the lock written out and ordered, then the device flushed through
// refs/heads), and nothing else is flushed. The plan commit in particular,
// a loose object git writes in between, is not: neither is git asked to
// flush it (the git of the test records its arguments, then runs the real
// one) nor does the store flush it, so the command costs two device
// flushes, as it always did, and the plan branch is not safe from a power
// loss (see Store.Truncate).
func TestTruncateFlushesItsTwoBranchesOnly(t *testing.T) {
	t.Parallel()
	requireGitOnPath(t)
	rt, record := fakeGit(t, `exec git "$@"`)
	gitSetenv(rt, gitIsolatedEnv...)
	store, repo := charRepoWithDocs(t, rt, "a")
	var log flushLog
	log.install(rt)

	execution, err := store.Truncate(context.Background(), charTruncatePlan(), truncateapp.TruncateOptions{Yes: true})
	if err != nil || !plumbing.IsHash(execution.PlanCommit) {
		t.Fatalf("Truncate = %+v, %v", execution, err)
	}
	// The handle names the git directory with its links resolved.
	gitDir, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, branch := range []string{execution.BackupBranch, execution.NewBranch} {
		lock := "./" + regexp.MustCompile(`[0-9]+`).ReplaceAllString(branch, "*") + ".lock"
		want = append(want, "write out "+lock, "barrier "+lock, "flush dir ./refs/heads")
	}
	charEqualStrings(t, "flushes of a truncate", log.take(gitDir), want)
	args, err := os.ReadFile(record)
	if err != nil || !strings.Contains(string(args), "commit-tree\n") || strings.Contains(string(args), "fsync") {
		t.Fatalf("git was run with %q (%v); want a commit-tree that is not asked to flush", args, err)
	}
}

// TestCloneFlushesItsManifestOnly pins the flushes of a clone: db.yaml,
// which the clone writes last, is flushed before its rename and the
// directory after it, as its writer always did, and nothing of what go-git
// copied is flushed, as it never was. A clone is therefore not safe from a
// power loss (see Runtime.Clone), and costs no flush per file copied.
func TestCloneFlushesItsManifestOnly(t *testing.T) {
	ctx := context.Background()
	rt := charRequireGitForSync(t)
	remote, _, _ := syncTestSeededPair(t, rt, StoreOptions{Durability: domain.DurabilityRelaxed}, domain.HistoryModeAppend)

	var log flushLog
	log.install(rt)
	clone := filepath.Join(t.TempDir(), "clone")
	if err := rt.Clone(ctx, remote, clone); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	charEqualStrings(t, "flushes of a clone", log.take(clone), []string{"flush file ./db.yaml.tmp-*", "flush dir ."})
}
