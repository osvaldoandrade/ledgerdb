package gitrepo

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// flushLog records, in order, every flush a runtime performs, by the
// primitive that performed it: of a write, "write out <file>", "barrier
// <file>", "write out dir <directory>", "write out object <file>" and "flush
// dir <directory>" (objstore.Ops); of the small files that are flushed to
// the device before their rename, "flush file <file>" (Runtime.syncFile).
// The two that start with "flush" empty the cache of the device, which is
// what a write waits for. Safe for concurrent use.
type flushLog struct {
	mu     sync.Mutex
	events []string
	// state, when set, is asked at each flush, and its answer recorded
	// after the event: a test says there whether a rename has happened yet.
	state func() string
	// dry records the flushes without performing them: for the tests that
	// pin which flushes a call asks for, and in which order, and would
	// only wait for a device they cannot observe.
	dry bool
}

// install makes rt record its flushes in l, each still done by the
// primitive it had unless l is dry.
func (l *flushLog) install(rt *Runtime) {
	note := func(kind, path string) {
		l.mu.Lock()
		if l.state != nil {
			path += " " + l.state()
		}
		l.events = append(l.events, kind+" "+path)
		l.mu.Unlock()
	}
	file := func(kind string, flush func(*os.File) error) func(*os.File) error {
		return func(f *os.File) error {
			if note(kind, f.Name()); l.dry {
				return nil
			}
			return flush(f)
		}
	}
	path := func(kind string, flush func(string) error) func(string) error {
		return func(p string) error {
			if note(kind, p); l.dry {
				return nil
			}
			return flush(p)
		}
	}
	ops := &rt.durability
	ops.Writeout = file("write out", ops.Writeout)
	ops.Barrier = path("barrier", ops.Barrier)
	ops.Dir = path("write out dir", ops.Dir)
	ops.External = path("write out object", ops.External)
	ops.FullDir = path("flush dir", ops.FullDir)
	device := rt.syncFile
	if device == nil {
		device = (*os.File).Sync
	}
	rt.syncFile = file("flush file", device)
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

// deviceFlushes counts the events of a flushLog that empty the cache of the
// device: the ones a command waits milliseconds for.
func deviceFlushes(events []string) int {
	count := 0
	for _, event := range events {
		if strings.HasPrefix(event, "flush ") {
			count++
		}
	}
	return count
}

// TestConfigurationWritesFlushAsTheirDurabilitySays pins what the writes of
// the configuration of a repository flush at each durability, call by call
// of the store, for the commands that write it: `ledgerdb init` (Init, then
// WriteManifest), `collection apply` (WriteSchema: creating a collection,
// changing nothing, one of its two files, both, removing the index list,
// and with --enforce-schema, WriteCollectionPolicy after it) and `migrate
// apply` (WriteSchema, then WriteManifest over the file that is there).
//
// Under full durability each call that changes something writes its new
// files out, orders them with one barrier, renames them, and flushes the
// device once, through the directory: one device flush a call, whether it
// replaces one file or two, with the directories it created written out
// before it. Under ordered it stops after the barrier: nothing flushes the
// device. Under relaxed it flushes nothing. A call that changes nothing
// flushes nothing at any level. The policy is flushed to the device before
// its rename below full, as it always was, and takes the protocol of the
// others under full. The maintenance record and the db.yaml of `repair
// manifest` are flushed before the rename and their directory after it, at
// every level, as they always were.
//
// Each event says whether the file of its step was already renamed: every
// flush of the data comes before the rename, the flush of the directory
// after it. A flush added to any of these calls shows here before it shows
// in a timing.
func TestConfigurationWritesFlushAsTheirDurabilitySays(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	indexes := []domain.IndexSpec{{Name: "name", Fields: []string{"name"}}}
	wider := []domain.IndexSpec{{Name: "name", Fields: []string{"name"}}, {Name: "age", Fields: []string{"age"}}}
	const users, orders = "./collections/users", "./collections/orders"
	// The flushes of one call under full durability: each file written out,
	// the barrier through the last of them, the directories that got a new
	// entry written out, and the device flushed through the directory.
	full := func(dir string, entered []string, temps ...string) []string {
		var out []string
		for _, temp := range temps {
			out = append(out, "write out "+dir+"/"+temp+" before")
		}
		if len(temps) > 0 {
			out = append(out, "barrier "+dir+"/"+temps[len(temps)-1]+" before")
		}
		for _, parent := range entered {
			out = append(out, "write out dir "+parent+" after")
		}
		return append(out, "flush dir "+dir+" after")
	}
	// Under ordered durability: the same without anything after the barrier.
	ordered := func(events []string) []string {
		var out []string
		for _, event := range events {
			if strings.HasSuffix(event, " before") {
				out = append(out, event)
			}
		}
		return out
	}
	const schemaTemp, indexesTemp, manifestTemp = ".schema.json.*.tmp", ".indexes.json.*.tmp", ".db.yaml.*.tmp"
	for _, durability := range []domain.Durability{"", domain.DurabilityFull, domain.DurabilityOrdered, domain.DurabilityRelaxed} {
		t.Run("durability "+string(durability), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			log := flushLog{dry: true}
			log.install(rt)
			repo := filepath.Join(t.TempDir(), "repo")
			store := rt.NewStore(repo, StoreOptions{Durability: durability})
			manifest := domain.NewManifest("repo", time.Unix(1700000000, 0))
			applied := manifest
			applied.AppliedMigrations = []string{"0001_orders.json"}
			// renamed reports whether the file at name, below the
			// repository, holds content (or, for nil, is gone).
			renamed := func(name string, content []byte) func() string {
				return func() string {
					data, err := os.ReadFile(filepath.Join(repo, filepath.FromSlash(name)))
					if (content == nil && err != nil) || (content != nil && err == nil && string(data) == string(content)) {
						return "after"
					}
					return "before"
				}
			}
			policy := func() error {
				return store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{EnforceSchema: true})
			}
			s1, s2, s3 := []byte(`{"type":"object"}`), []byte(`{"type":"object","title":"a"}`), []byte(`{"type":"object","title":"b"}`)
			widerJSON, err := json.MarshalIndent(wider, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			widerJSON = append(widerJSON, '\n')
			for _, step := range []struct {
				name  string
				state func() string
				run   func() error
				full  []string
				below []string // what ordered and relaxed flush, when it is not the part of full before the rename
			}{
				{"init: the repository", nil, func() error { return store.Init(ctx) }, nil, nil},
				{"init: db.yaml", renamed("db.yaml", []byte(renderManifest(manifest))),
					func() error { return store.WriteManifest(ctx, manifest) }, full(".", nil, manifestTemp), nil},
				{"init again: the db.yaml that is there", nil, func() error { return store.WriteManifest(ctx, manifest) }, nil, nil},
				{"collection apply: a new collection, schema and indexes", renamed("collections/users/schema.json", s1),
					func() error { return store.WriteSchema(ctx, "users", s1, indexes) },
					full(users, []string{"./collections", "."}, schemaTemp, indexesTemp), nil},
				{"collection apply: nothing changes", nil, func() error { return store.WriteSchema(ctx, "users", s1, indexes) }, nil, nil},
				{"collection apply: the schema changes", renamed("collections/users/schema.json", s2),
					func() error { return store.WriteSchema(ctx, "users", s2, indexes) }, full(users, nil, schemaTemp), nil},
				{"collection apply: the indexes change", renamed("collections/users/indexes.json", widerJSON),
					func() error { return store.WriteSchema(ctx, "users", s2, wider) }, full(users, nil, indexesTemp), nil},
				{"collection apply: both change", renamed("collections/users/schema.json", s3),
					func() error { return store.WriteSchema(ctx, "users", s3, indexes) }, full(users, nil, schemaTemp, indexesTemp), nil},
				{"collection apply: the index list goes", renamed("collections/users/indexes.json", nil),
					func() error { return store.WriteSchema(ctx, "users", s3, nil) }, full(users, nil), nil},
				{"collection apply: no index list, again", nil, func() error { return store.WriteSchema(ctx, "users", s3, nil) }, nil, nil},
				{"collection apply --enforce-schema: the policy", func() string {
					if _, err := os.Stat(filepath.Join(repo, "collections", "users", "policy.json")); err == nil {
						return "after"
					}
					return "before"
				}, policy, full(users, nil, ".policy-*.json"), []string{"flush file " + users + "/.policy-*.json before"}},
				{"migrate apply: the collection of a migration, new", renamed("collections/orders/schema.json", s1),
					func() error { return store.WriteSchema(ctx, "orders", s1, indexes) },
					full(orders, []string{"./collections"}, schemaTemp, indexesTemp), nil},
				{"migrate apply: db.yaml records it", renamed("db.yaml", []byte(renderManifest(applied))),
					func() error { return store.WriteManifest(ctx, applied) }, full(".", nil, manifestTemp), nil},
				{"maintenance record", nil, func() error {
					return rt.NewMaintainer(repo).WriteRecord(ctx, domain.MaintenanceRecord{Version: 1, Status: "ok"})
				}, []string{"flush file ./.ledgerdb-maintenance.json.*.tmp", "flush dir ."}, []string{"flush file ./.ledgerdb-maintenance.json.*.tmp", "flush dir ."}},
				{"repair manifest", nil, func() error { return rt.NewManifestRepair(repo).ReplaceManifest(ctx, manifest) },
					[]string{"flush file ./db.yaml.tmp-*", "flush dir ."}, []string{"flush file ./db.yaml.tmp-*", "flush dir ."}},
			} {
				log.state = step.state
				if err := step.run(); err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
				want := step.full
				switch {
				case durability != "" && durability != domain.DurabilityFull && step.below != nil:
					want = step.below
				case durability == domain.DurabilityOrdered:
					want = ordered(step.full)
				case durability == domain.DurabilityRelaxed:
					want = nil
				}
				got := log.take(repo)
				if !slices.Equal(got, want) {
					t.Fatalf("%s flushed\n %q, want\n %q", step.name, got, want)
				}
				// One flush of the device a call at most, whatever the
				// call writes; the record and the repair, which always
				// flushed twice, apart.
				if n := deviceFlushes(got); n > 1 && step.state != nil {
					t.Fatalf("%s flushed the device %d times: %q", step.name, n, got)
				}
			}
			// The steps did write.
			if got, err := store.LoadManifest(ctx); err != nil || got.Name != "repo" {
				t.Fatalf("db.yaml after the repair = %+v, %v", got, err)
			}
			if got, err := store.ReadCollectionPolicy(ctx, "users"); err != nil || !got.EnforceSchema {
				t.Fatalf("the policy written = %+v, %v", got, err)
			}
		})
	}
}

// TestConfigurationWriteThatCannotBeFlushedSaysSo checks the failures of the
// flushes a configuration write performs. A flush of the data that fails,
// or the barrier after it, fails the call before any file is renamed: the
// files keep what they held, no temporary file stays, and the error wraps
// the cause behind the text of the call. That holds under full and under
// ordered durability, which both flush the data. A flush of the device
// that fails, under full durability, comes after the renames: the call
// fails all the same, since it may not promise a durability it did not
// get, and the files are the new ones. Under relaxed durability nothing is
// flushed, so nothing fails.
func TestConfigurationWriteThatCannotBeFlushedSaysSo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	failed := errors.New("the device said no")
	indexes := []domain.IndexSpec{{Name: "name", Fields: []string{"name"}}}
	for _, tc := range []struct {
		durability domain.Durability
		breaks     string
		fails      bool
		replaced   bool
	}{
		{domain.DurabilityFull, "writeout", true, false},
		{domain.DurabilityFull, "barrier", true, false},
		{domain.DurabilityFull, "device", true, true},
		{domain.DurabilityOrdered, "writeout", true, false},
		{domain.DurabilityOrdered, "barrier", true, false},
		{domain.DurabilityOrdered, "device", false, true},
		{domain.DurabilityRelaxed, "writeout", false, true},
		{domain.DurabilityRelaxed, "barrier", false, true},
		{domain.DurabilityRelaxed, "device", false, true},
	} {
		t.Run(string(tc.durability)+", "+tc.breaks+" fails", func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			// No flush of the test reaches the device: the one that fails
			// is put in below, the others only count.
			(&flushLog{dry: true}).install(rt)
			repo := filepath.Join(t.TempDir(), "repo")
			store := rt.NewStore(repo, StoreOptions{Durability: tc.durability})
			old, next := domain.Manifest{Version: 2, Name: "old"}, domain.Manifest{Version: 2, Name: "new"}
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			if err := store.WriteManifest(ctx, old); err != nil {
				t.Fatal(err)
			}
			if err := store.WriteSchema(ctx, "users", []byte(`{"title":"old"}`), indexes); err != nil {
				t.Fatal(err)
			}
			switch tc.breaks {
			case "writeout":
				rt.durability.Writeout = func(*os.File) error { return failed }
			case "barrier":
				rt.durability.Barrier = func(string) error { return failed }
			case "device":
				rt.durability.FullDir = func(string) error { return failed }
			}
			check := func(call string, err error, prefix string, files map[string][2]string) {
				t.Helper()
				if tc.fails != (err != nil) || (err != nil && (!errors.Is(err, failed) || !strings.HasPrefix(err.Error(), prefix))) {
					t.Fatalf("%s: %v; want an error: %v, wrapping the cause behind %q", call, err, tc.fails, prefix)
				}
				for name, content := range files {
					want := content[0]
					if tc.replaced {
						want = content[1]
					}
					if got := charReadFile(t, repo, name); got != want {
						t.Fatalf("%s left %s as %q, want %q", call, name, got, want)
					}
				}
			}
			texts := map[string]string{"writeout": "write manifest: sync ", "barrier": "write manifest: sync ", "device": "write manifest: sync "}
			check("WriteManifest", store.WriteManifest(ctx, next), texts[tc.breaks],
				map[string][2]string{"db.yaml": {renderManifest(old), renderManifest(next)}})
			texts = map[string]string{"writeout": "write schema: sync ", "barrier": "write indexes: sync ", "device": "sync collection dir: sync "}
			wider := append(slices.Clone(indexes), domain.IndexSpec{Name: "age", Fields: []string{"age"}})
			before, after := charReadFile(t, repo, "collections/users/indexes.json"), ""
			err := store.WriteSchema(ctx, "users", []byte(`{"title":"new"}`), wider)
			if tc.replaced {
				after = charReadFile(t, repo, "collections/users/indexes.json")
				if after == before {
					t.Fatalf("WriteSchema did not replace the index list: %q", after)
				}
			}
			check("WriteSchema", err, texts[tc.breaks], map[string][2]string{
				"collections/users/schema.json":  {`{"title":"old"}`, `{"title":"new"}`},
				"collections/users/indexes.json": {before, after},
			})
			var left []string
			for _, name := range charListing(t, repo) {
				if strings.Contains(name, ".tmp") {
					left = append(left, name)
				}
			}
			if len(left) > 0 {
				t.Fatalf("temporary files stayed behind: %q", left)
			}
		})
	}
}

// TestConfigurationWritesRefuseADurabilityThatDoesNotExist checks that the
// writes of the configuration, which now flush as the durability of their
// store says, refuse a durability nobody can read, as a document write
// does: a level that was never checked would write with a guarantee the
// caller did not ask for. Init refuses it before it creates anything, so
// that `ledgerdb init` does not leave a repository without its manifest;
// in a repository that exists, the manifest, the schema and the policy stay
// as they were.
func TestConfigurationWritesRefuseADurabilityThatDoesNotExist(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	const text = `invalid durability "fsync-always": expected "full", "ordered" or "relaxed"`
	refused := func(call string, err error) {
		t.Helper()
		if !errors.Is(err, domain.ErrInvalidDurability) || err.Error() != text {
			t.Fatalf("%s through a store with a durability that does not exist: %v; want %q", call, err, text)
		}
	}
	fresh := filepath.Join(t.TempDir(), "repo")
	refused("Init", rt.NewStore(fresh, StoreOptions{Durability: "fsync-always"}).Init(ctx))
	if _, err := os.Stat(fresh); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Init created %s before it refused (%v)", fresh, err)
	}

	repo := filepath.Join(t.TempDir(), "repo")
	good := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := good.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if err := good.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "kept"}); err != nil {
		t.Fatal(err)
	}
	before := charListing(t, repo)
	bad := rt.NewStore(repo, StoreOptions{Durability: "fsync-always"})
	refused("WriteManifest", bad.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "other"}))
	refused("WriteSchema", bad.WriteSchema(ctx, "users", []byte(`{}`), nil))
	refused("WriteCollectionPolicy", bad.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{EnforceSchema: true}))
	gittest.EqualStrings(t, "files of the repository after the refused writes", charListing(t, repo), before)
	if got := charReadFile(t, repo, "db.yaml"); !strings.Contains(got, "kept") {
		t.Fatalf("db.yaml after the refused write: %q", got)
	}
}

// TestTruncateFlushesTheDeviceTwice pins the flushes of `truncate --yes`:
// each of its two branches moves as any ref does outside a write (the lock
// written out and ordered, then the device flushed through refs/heads), and
// between the two the plan commit, a loose object git writes, is written
// out with the two directories that name it: git is asked to flush the
// object it writes (the git of the test records its arguments, then runs
// the real one), and the store writes it out again where it can. Nothing
// else is flushed, so the command flushes the device twice, as it always
// did, and the plan branch never names a commit a power loss took (see
// Store.Truncate).
//
// It was TestTruncateFlushesItsTwoBranchesOnly while the plan commit was
// not flushed at all, and pinned that: the owner of the project decided
// that it is (2026-12-29), so the three writeouts are in the list and git
// is asked to flush.
func TestTruncateFlushesTheDeviceTwice(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	rt, record := fakeGit(t, `exec git "$@"`)
	gitSetenv(rt, testutil.IsolatedGitEnv...)
	store, repo := charRepoWithDocs(t, rt, "a")
	var log flushLog
	log.install(rt)

	execution, err := store.Truncate(context.Background(), charTruncatePlan(), "")
	if err != nil || !plumbing.IsHash(execution.PlanCommit) {
		t.Fatalf("Truncate = %+v, %v", execution, err)
	}
	// The handle names the git directory with its links resolved.
	gitDir, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	// take writes every number of an event as "*".
	starred := func(name string) string { return regexp.MustCompile(`[0-9]+`).ReplaceAllString(name, "*") }
	branch := func(name string) []string {
		lock := "./" + starred(name) + ".lock"
		return []string{"write out " + lock, "barrier " + lock, "flush dir ./refs/heads"}
	}
	id := execution.PlanCommit
	want := branch(execution.BackupBranch)
	want = append(want, "write out object ./objects/"+starred(id[:2]+"/"+id[2:]), "write out dir ./objects/"+starred(id[:2]), "write out dir ./objects")
	want = append(want, branch(execution.NewBranch)...)
	got := log.take(gitDir)
	gittest.EqualStrings(t, "flushes of a truncate", got, want)
	if n := deviceFlushes(got); n != 2 {
		t.Fatalf("a truncate flushed the device %d times, want 2: %q", n, got)
	}
	args, err := os.ReadFile(record)
	if err != nil || !strings.Contains(string(args), "commit-tree\n") || !strings.Contains(string(args), "core.fsync=loose-object\n") {
		t.Fatalf("git was run with %q (%v); want a commit-tree that is asked to flush the object it writes", args, err)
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
	gittest.EqualStrings(t, "flushes of a clone", log.take(clone), []string{"flush file ./db.yaml.tmp-*", "flush dir ."})
}
