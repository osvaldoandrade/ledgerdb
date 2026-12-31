package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestConfigurationFilesAreReplacedNotRewritten checks that db.yaml,
// schema.json, indexes.json and policy.json are each replaced by a rename:
// a second name of the file as it was keeps the old bytes, so a reader that
// had it open, and a crash in the middle of the write, find the old file or
// the new one, never part of each. No temporary file stays behind.
//
// Init and every migration step used to write db.yaml in place, and a
// collection's schema and index list were rewritten in place too: a crash
// could tear them, and the schema validator of every write could read half
// a schema.
func TestConfigurationFilesAreReplacedNotRewritten(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime)
	write := func(n int) {
		t.Helper()
		if err := store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: fmt.Sprintf("ledger %d", n)}); err != nil {
			t.Fatalf("WriteManifest: %v", err)
		}
		indexes := []domain.IndexSpec{{Name: fmt.Sprintf("by_n_%d", n), Fields: []string{"n"}}}
		if err := store.WriteSchema(ctx, "users", []byte(fmt.Sprintf(`{"title":"schema %d"}`, n)), indexes); err != nil {
			t.Fatalf("WriteSchema: %v", err)
		}
		if err := store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{EnforceSchema: n%2 == 0}); err != nil {
			t.Fatalf("WriteCollectionPolicy: %v", err)
		}
	}
	files := []string{"db.yaml", "collections/users/schema.json", "collections/users/indexes.json", "collections/users/policy.json"}

	write(1)
	first := map[string]string{}
	for _, name := range files {
		path := filepath.Join(repo, filepath.FromSlash(name))
		first[name] = charReadFile(t, repo, name)
		// A second name of the file as it is now: the one an in-place
		// write would change.
		if err := os.Link(path, path+".first"); err != nil {
			t.Fatal(err)
		}
	}
	write(2)
	for _, name := range files {
		if got := charReadFile(t, repo, name+".first"); got != first[name] {
			t.Errorf("%s was rewritten in place: its first version now reads %q, want %q", name, got, first[name])
		}
		if got := charReadFile(t, repo, name); got == first[name] {
			t.Errorf("%s still holds its first version %q", name, got)
		}
	}
	var left []string
	for _, name := range charListing(t, repo) {
		if name == "db.yaml" || name == "db.yaml.first" || (strings.HasPrefix(name, "collections/users/") && !strings.HasSuffix(name, "/")) {
			left = append(left, name)
		}
	}
	var want []string
	for _, name := range files {
		want = append(want, name, name+".first")
	}
	sort.Strings(want)
	gittest.EqualStrings(t, "configuration files after two writes", left, want)
}

// TestApplyingWhatIsAlreadyThereWritesNothing checks the call a client
// application makes at every start: `collection apply` with the schema and
// the indexes the collection already has, and the manifest written with
// what it already says. Neither db.yaml nor schema.json nor indexes.json is
// touched: each stays the same file, with the modification time it had,
// where the replacement of a file costs a new file and its rename. A schema
// that does change replaces schema.json and leaves the index list, which
// did not change, alone; a manifest that changes (a migration applied)
// replaces db.yaml.
func TestApplyingWhatIsAlreadyThereWritesNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	rt := newTestRuntime(t)
	repo := filepath.Join(t.TempDir(), "repo")
	store := rt.NewStore(repo, StoreOptions{})
	manifest := domain.Manifest{Version: 2, Name: "ledger"}
	schema := []byte(`{"type":"object"}`)
	indexes := []domain.IndexSpec{{Name: "by_name", Fields: []string{"name"}}}
	apply := func(manifest domain.Manifest, schema []byte) {
		t.Helper()
		if err := store.WriteManifest(ctx, manifest); err != nil {
			t.Fatalf("WriteManifest: %v", err)
		}
		if err := store.WriteSchema(ctx, "users", schema, indexes); err != nil {
			t.Fatalf("WriteSchema: %v", err)
		}
	}
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	apply(manifest, schema)

	old := time.Unix(1700000000, 0)
	files := []string{"db.yaml", "collections/users/schema.json", "collections/users/indexes.json"}
	stat := func(name string) os.FileInfo {
		t.Helper()
		info, err := os.Stat(filepath.Join(repo, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	was := map[string]os.FileInfo{}
	for _, name := range files {
		if err := os.Chtimes(filepath.Join(repo, filepath.FromSlash(name)), old, old); err != nil {
			t.Fatal(err)
		}
		was[name] = stat(name)
	}
	// untouched reports whether name is still the file it was, unwritten.
	untouched := func(name string) bool {
		now := stat(name)
		return os.SameFile(was[name], now) && now.ModTime().Equal(old)
	}

	apply(manifest, schema)
	for _, name := range files {
		if !untouched(name) {
			t.Errorf("%s was written again with the bytes it already held (modification time %v, it was %v)", name, stat(name).ModTime(), old)
		}
	}

	applied := manifest
	applied.AppliedMigrations = []string{"0001_users.json"}
	apply(applied, []byte(`{"type":"object","title":"users"}`))
	for name, want := range map[string]bool{"db.yaml": false, "collections/users/schema.json": false, "collections/users/indexes.json": true} {
		if got := untouched(name); got != want {
			t.Errorf("after a manifest and a schema that changed and an index list that did not, %s untouched: %v, want %v", name, got, want)
		}
	}
	if got := charReadFile(t, repo, "collections/users/schema.json"); got != `{"type":"object","title":"users"}` {
		t.Errorf("schema.json holds %q, want the new schema", got)
	}
}

// TestRewrittenFilesKeepWhatAnInPlaceWriteGave checks, for the three files
// that used to be written in place (db.yaml through Store.WriteManifest,
// schema.json and indexes.json through Store.WriteSchema), the three things
// such a write gave them and an atomic replacement must not take away:
//
//   - a file that exists keeps its permission bits;
//   - a symbolic link in the place of the file stays, and the file it names
//     is the one written;
//   - a file the process may not write is an error, the one the plain write
//     gave ("<what>: open <path>: permission denied"), found before anything
//     is written.
//
// An operator who made db.yaml private, or who keeps the collection files in
// a shared directory behind links, would otherwise find the mode widened to
// 0644, or the link silently replaced by a private copy.
func TestRewrittenFilesKeepWhatAnInPlaceWriteGave(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// files returns the three files of a new repository, each written once,
	// with the call that writes it again and the words its error starts with.
	type rewritten struct {
		rel, words string
		write      func() error
	}
	files := func(t *testing.T) (string, []rewritten) {
		t.Helper()
		store, repo := charRepoWithDocs(t, testRuntime)
		n := 0
		manifest := func() error {
			n++
			return store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: fmt.Sprintf("ledger %d", n)})
		}
		schema := func() error {
			n++
			indexes := []domain.IndexSpec{{Name: fmt.Sprintf("by_n_%d", n), Fields: []string{"n"}}}
			return store.WriteSchema(ctx, "users", []byte(fmt.Sprintf(`{"title":"schema %d"}`, n)), indexes)
		}
		for _, write := range []func() error{manifest, schema} {
			if err := write(); err != nil {
				t.Fatal(err)
			}
		}
		return repo, []rewritten{
			{"db.yaml", "write manifest: ", manifest},
			{"collections/users/schema.json", "write schema: ", schema},
			{"collections/users/indexes.json", "write indexes: ", schema},
		}
	}

	t.Run("mode", func(t *testing.T) {
		t.Parallel()
		if runtime.GOOS == "windows" {
			t.Skip("Windows has no permission bits")
		}
		repo, all := files(t)
		for _, file := range all {
			path := filepath.Join(repo, filepath.FromSlash(file.rel))
			// 0600: private, which 0644 would open to every user. 0664: a
			// mode no create under a usual umask gives.
			for _, mode := range []os.FileMode{0o600, 0o664} {
				before := charReadFile(t, repo, file.rel)
				if err := os.Chmod(path, mode); err != nil {
					t.Fatal(err)
				}
				if err := file.write(); err != nil {
					t.Fatalf("rewrite %s with mode %v: %v", file.rel, mode, err)
				}
				if got := charFileMode(t, repo, file.rel); got != mode || charReadFile(t, repo, file.rel) == before {
					t.Fatalf("%s has mode %v after it was rewritten (content changed: %v), want its mode %v kept and new content",
						file.rel, got, charReadFile(t, repo, file.rel) != before, mode)
				}
			}
		}
	})

	t.Run("symbolic link", func(t *testing.T) {
		t.Parallel()
		repo, all := files(t)
		shared := t.TempDir()
		for _, file := range all {
			path := filepath.Join(repo, filepath.FromSlash(file.rel))
			target := filepath.Join(shared, filepath.Base(path))
			if err := os.Rename(path, target); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				t.Skipf("symbolic links cannot be made here: %v", err)
			}
		}
		for _, file := range all {
			path := filepath.Join(repo, filepath.FromSlash(file.rel))
			target := filepath.Join(shared, filepath.Base(path))
			before := charReadFile(t, shared, filepath.Base(path))
			if err := file.write(); err != nil {
				t.Fatalf("rewrite %s through a link: %v", file.rel, err)
			}
			if got, err := os.Readlink(path); err != nil || got != target {
				t.Fatalf("%s is no longer the link to %s (%q, %v)", file.rel, target, got, err)
			}
			if got := charReadFile(t, shared, filepath.Base(path)); got == before || got != charReadFile(t, repo, file.rel) {
				t.Fatalf("the file %s links to holds %q, want the new content", file.rel, got)
			}
		}
		gittest.EqualStrings(t, "directory of the files the links name", charListing(t, shared), []string{"db.yaml", "indexes.json", "schema.json"})
	})

	t.Run("directory that does not exist", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "missing", "db.yaml")
		// What the plain write failed with: it names db.yaml itself.
		want := "write manifest: " + os.WriteFile(path, nil, 0o644).Error()
		err := testRuntime.NewStore(filepath.Dir(path), StoreOptions{}).WriteManifest(ctx, domain.Manifest{Version: 2, Name: "nowhere"})
		if err == nil || err.Error() != want || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("WriteManifest where there is no directory: %v; want %q", err, want)
		}
	})

	t.Run("file that may not be written", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() == 0 {
			t.Skip("the super-user may write any file")
		}
		repo, all := files(t)
		for _, file := range all {
			path := filepath.Join(repo, filepath.FromSlash(file.rel))
			before, listing := charReadFile(t, repo, file.rel), charListing(t, repo)
			if err := os.Chmod(path, 0o444); err != nil {
				t.Fatal(err)
			}
			// What the plain write failed with: the error of opening the
			// file for writing.
			_, refused := os.OpenFile(path, os.O_WRONLY, 0)
			if refused == nil {
				t.Fatalf("%s opens for writing although it is read-only", file.rel)
			}
			err := file.write()
			if want := file.words + refused.Error(); err == nil || err.Error() != want || !errors.Is(err, os.ErrPermission) {
				t.Fatalf("rewrite of a read-only %s: %v; want %q", file.rel, err, want)
			}
			if got := charReadFile(t, repo, file.rel); got != before {
				t.Fatalf("the read-only %s holds %q after the refused write, want %q", file.rel, got, before)
			}
			gittest.EqualStrings(t, "repository directory after the refused write of "+file.rel, charListing(t, repo), listing)
			// Writable again, for the files after it and for the cleanup.
			if err := os.Chmod(path, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// TestAtomicWritersKeepTheirTemporaryNames pins the name each writer that
// always was a temporary file and a rename gives that file, which a caller
// reads in the error of a write that fails: .policy-<number>.json for the
// policy, db.yaml.tmp-<random> for a repaired or cloned db.yaml and
// .ledgerdb-maintenance.json.<number>.tmp for the maintenance record, each
// behind the words its writer always used. One writer serves them all now,
// and each must still read as it did.
func TestAtomicWritersKeepTheirTemporaryNames(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory the process may not write to")
	}
	ctx := context.Background()
	store, repo := charRepoWithDocs(t, testRuntime)
	if err := store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{}); err != nil {
		t.Fatal(err)
	}
	readOnly := func(dir string) {
		t.Helper()
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	}
	// The policy first: its directory is below the repository, which is made
	// read-only for the two others.
	collection := filepath.Join(repo, "collections", "users")
	readOnly(collection)
	for _, tc := range []struct {
		what, dir, pattern string
		write              func() error
	}{
		{"policy.json", collection, `write collection policy: open %s/\.policy-[0-9]+\.json: permission denied`,
			func() error {
				return store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{EnforceSchema: true})
			}},
		{"db.yaml of a repair", repo, `write manifest: open %s/db\.yaml\.tmp-[0-9a-f]+: permission denied`,
			func() error { return WriteManifestFile(repo, domain.Manifest{Version: 2, Name: "repaired"}, true) }},
		{"maintenance record", repo, `create temp file: open %s/\.ledgerdb-maintenance\.json\.[0-9]+\.tmp: permission denied`,
			func() error {
				return testRuntime.NewMaintainer(repo).WriteRecord(ctx, domain.MaintenanceRecord{Version: 1, Status: "ok"})
			}},
	} {
		readOnly(tc.dir)
		want := regexp.MustCompile("^" + fmt.Sprintf(tc.pattern, regexp.QuoteMeta(tc.dir)) + "$")
		if err := tc.write(); err == nil || !want.MatchString(err.Error()) || !errors.Is(err, os.ErrPermission) {
			t.Errorf("write of %s into a read-only directory: %v; want %s", tc.what, err, want)
		}
	}
}
