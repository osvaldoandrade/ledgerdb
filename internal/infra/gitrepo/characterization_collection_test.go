package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// charFileMode returns the permission bits of the slash separated path rel
// below root, and fails the test when it cannot stat it.
//
// Time: O(1) | Space: O(1): one stat call.
func charFileMode(t *testing.T, root, rel string) os.FileMode {
	t.Helper()
	info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("stat %s: %v", rel, err)
	}
	return info.Mode().Perm()
}

// charModeOf returns the permission bits a new file gets in this process when
// it is created with mode, that is, mode without the bits of the umask. It
// probes by creating an empty file in a temporary directory of t, so the
// expected modes follow the umask of the machine that runs the tests.
//
// Time: O(1) | Space: O(1): one file created and one stat call.
func charModeOf(t *testing.T, mode os.FileMode) os.FileMode {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "probe"), nil, mode); err != nil {
		t.Fatal(err)
	}
	return charFileMode(t, dir, "probe")
}

// TestCharacterizationCollectionFiles pins the files a collection has next
// to the repository (they are not in git): their names and location, the
// bytes written for a schema, an index list and a policy, and what reading
// them back returns.
//
//   - collections/<name>/schema.json holds the schema bytes as given, with
//     no newline added.
//   - collections/<name>/indexes.json is the index list as JSON indented by
//     two spaces, with a final newline, "unique" left out when false. Writing
//     a schema with no index removes the file, and reading then gives nil.
//   - collections/<name>/policy.json is {"enforce_schema": <bool>}, indented
//     the same way, written through a temporary file that is not left behind.
//
// Looks like a bug, pinned: policy.json is created owner-only (0600, the
// mode of the temporary file it is renamed from) while schema.json and
// indexes.json are created 0644, so another user who can read the schema of
// a collection cannot read its policy.
//
// These files are configuration other releases and other tools read: a
// refactor breaks them by changing the encoder, its indentation or the final
// newline, or by writing them somewhere else.
func TestCharacterizationCollectionFiles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// The directory does not exist yet: writing a schema creates it.
	repo := filepath.Join(t.TempDir(), "repo")
	store := NewStore(repo)
	schema := []byte("{\n  \"type\": \"object\",\n  \"required\": [\"email\"]\n}")
	indexes := []domain.IndexSpec{
		{Name: "email", Fields: []string{"email"}, Unique: true},
		{Name: "by_name_age", Fields: []string{"name", "age"}},
	}

	if err := store.WriteSchema(ctx, "users", schema, indexes); err != nil {
		t.Fatalf("WriteSchema: %v", err)
	}
	if err := store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{EnforceSchema: true}); err != nil {
		t.Fatalf("WriteCollectionPolicy: %v", err)
	}
	gittest.EqualStrings(t, "files of the collection", charListing(t, repo), []string{
		"collections/",
		"collections/users/",
		"collections/users/indexes.json",
		"collections/users/policy.json",
		"collections/users/schema.json",
	})
	if got := charReadFile(t, repo, "collections/users/schema.json"); got != string(schema) {
		t.Fatalf("schema.json holds %q, want the bytes given", got)
	}
	const wantIndexes = `[
  {
    "name": "email",
    "fields": [
      "email"
    ],
    "unique": true
  },
  {
    "name": "by_name_age",
    "fields": [
      "name",
      "age"
    ]
  }
]
`
	if got := charReadFile(t, repo, "collections/users/indexes.json"); got != wantIndexes {
		t.Fatalf("indexes.json holds %q, want %q", got, wantIndexes)
	}
	if got := charReadFile(t, repo, "collections/users/policy.json"); got != "{\n  \"enforce_schema\": true\n}\n" {
		t.Fatalf("policy.json holds %q", got)
	}
	if runtime.GOOS != "windows" {
		shared, ownerOnly := charModeOf(t, 0o644), charModeOf(t, 0o600)
		for name, want := range map[string]os.FileMode{"schema.json": shared, "indexes.json": shared, "policy.json": ownerOnly} {
			if got := charFileMode(t, repo, "collections/users/"+name); got != want {
				t.Errorf("%s has mode %v, want %v", name, got, want)
			}
		}
	}

	gotSchema, err := store.ReadCollectionSchema(ctx, "users")
	if err != nil || string(gotSchema) != string(schema) {
		t.Fatalf("ReadCollectionSchema = %q, %v", gotSchema, err)
	}
	gotIndexes, err := store.ReadCollectionIndexes(ctx, "users")
	if err != nil || !reflect.DeepEqual(gotIndexes, indexes) {
		t.Fatalf("ReadCollectionIndexes = %+v, %v; want %+v", gotIndexes, err, indexes)
	}
	gotPolicy, err := store.ReadCollectionPolicy(ctx, "users")
	if err != nil || gotPolicy != (domain.CollectionPolicy{EnforceSchema: true}) {
		t.Fatalf("ReadCollectionPolicy = %+v, %v", gotPolicy, err)
	}

	// A new schema replaces the old one; no index (nil or empty) removes
	// indexes.json; the policy is left alone.
	for _, none := range [][]domain.IndexSpec{nil, {}} {
		if err := store.WriteSchema(ctx, "users", []byte(`{}`), indexes); err != nil {
			t.Fatalf("WriteSchema: %v", err)
		}
		if err := store.WriteSchema(ctx, "users", []byte(`{}`), none); err != nil {
			t.Fatalf("WriteSchema without indexes: %v", err)
		}
		gittest.EqualStrings(t, "files of the collection without indexes", charListing(t, repo), []string{
			"collections/",
			"collections/users/",
			"collections/users/policy.json",
			"collections/users/schema.json",
		})
		gotIndexes, err := store.ReadCollectionIndexes(ctx, "users")
		if err != nil || gotIndexes != nil {
			t.Fatalf("ReadCollectionIndexes without indexes.json = %#v, %v; want nil", gotIndexes, err)
		}
	}
	if got := charReadFile(t, repo, "collections/users/schema.json"); got != "{}" {
		t.Fatalf("schema.json holds %q after the second WriteSchema", got)
	}
	if err := store.WriteCollectionPolicy(ctx, "users", domain.CollectionPolicy{}); err != nil {
		t.Fatalf("WriteCollectionPolicy: %v", err)
	}
	if got := charReadFile(t, repo, "collections/users/policy.json"); got != "{\n  \"enforce_schema\": false\n}\n" {
		t.Fatalf("policy.json holds %q", got)
	}

	// The collection name is a path below collections/, used as it is given:
	// the adapter does not check it.
	if err := store.WriteSchema(ctx, "audit/2026", []byte(`{}`), nil); err != nil {
		t.Fatalf("WriteSchema of a name with a slash: %v", err)
	}
	if got := charReadFile(t, repo, "collections/audit/2026/schema.json"); got != "{}" {
		t.Fatalf("collections/audit/2026/schema.json holds %q", got)
	}
}

// TestCharacterizationCollectionFilesReadLeniently pins how collection files
// that are missing, older or damaged are read.
//
//   - No policy file is the zero policy and no index file is no index, both
//     without error; no schema file is an error that wraps os.ErrNotExist.
//   - indexes.json may be the older list of field names, or mix names and
//     objects; a name becomes a one-field index named after the field.
//   - Unknown members of policy.json are ignored.
//   - A file that is not the expected JSON is an error whose text starts with
//     what was being decoded.
//
// Collections written by every earlier release are read by this code: a
// stricter or differently worded reader is a behaviour change.
func TestCharacterizationCollectionFilesReadLeniently(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := t.TempDir()
	store := NewStore(repo)
	write := func(name, content string) {
		t.Helper()
		path := filepath.Join(repo, "collections", "users", name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if policy, err := store.ReadCollectionPolicy(ctx, "users"); err != nil || policy != (domain.CollectionPolicy{}) {
		t.Fatalf("ReadCollectionPolicy without file = %+v, %v", policy, err)
	}
	if indexes, err := store.ReadCollectionIndexes(ctx, "users"); err != nil || indexes != nil {
		t.Fatalf("ReadCollectionIndexes without file = %#v, %v", indexes, err)
	}
	schema, err := store.ReadCollectionSchema(ctx, "users")
	if schema != nil || !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "read collection schema: ") {
		t.Fatalf("ReadCollectionSchema without file = %q, %v", schema, err)
	}

	write("indexes.json", `["email", {"name": "by_name_age", "fields": ["name", "age"], "unique": true}, " city "]`)
	indexes, err := store.ReadCollectionIndexes(ctx, "users")
	want := []domain.IndexSpec{
		{Name: "email", Fields: []string{"email"}},
		{Name: "by_name_age", Fields: []string{"name", "age"}, Unique: true},
		{Name: "city", Fields: []string{"city"}},
	}
	if err != nil || !reflect.DeepEqual(indexes, want) {
		t.Fatalf("ReadCollectionIndexes of the older form = %+v, %v; want %+v", indexes, err, want)
	}
	write("indexes.json", `{"email": true}`)
	if indexes, err := store.ReadCollectionIndexes(ctx, "users"); indexes != nil || err == nil || !strings.HasPrefix(err.Error(), "decode indexes: ") {
		t.Fatalf("ReadCollectionIndexes of an object = %+v, %v", indexes, err)
	}
	write("indexes.json", `["email", ""]`)
	if indexes, err := store.ReadCollectionIndexes(ctx, "users"); indexes != nil || err == nil || err.Error() != "index[1]: empty field" {
		t.Fatalf("ReadCollectionIndexes with an empty name = %+v, %v", indexes, err)
	}

	write("policy.json", `{"enforce_schema": true, "added_by_a_later_release": 1}`)
	if policy, err := store.ReadCollectionPolicy(ctx, "users"); err != nil || !policy.EnforceSchema {
		t.Fatalf("ReadCollectionPolicy with an unknown member = %+v, %v", policy, err)
	}
	write("policy.json", `{bad`)
	policy, err := store.ReadCollectionPolicy(ctx, "users")
	if policy != (domain.CollectionPolicy{}) || err == nil || !strings.HasPrefix(err.Error(), "decode collection policy users: ") {
		t.Fatalf("ReadCollectionPolicy of a damaged file = %+v, %v", policy, err)
	}

	// A cancelled context stops every one of them before it touches a file.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	other := filepath.Join(t.TempDir(), "untouched")
	untouched := NewStore(other)
	for name, call := range map[string]func() error{
		"WriteSchema":           func() error { return untouched.WriteSchema(cancelled, "users", []byte(`{}`), nil) },
		"WriteCollectionPolicy": func() error { return untouched.WriteCollectionPolicy(cancelled, "users", domain.CollectionPolicy{}) },
		"ReadCollectionSchema":  func() error { _, err := store.ReadCollectionSchema(cancelled, "users"); return err },
		"ReadCollectionIndexes": func() error { _, err := store.ReadCollectionIndexes(cancelled, "users"); return err },
		"ReadCollectionPolicy":  func() error { _, err := store.ReadCollectionPolicy(cancelled, "users"); return err },
	} {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Fatalf("%s with a cancelled context: %v", name, err)
		}
	}
	if _, err := os.Stat(other); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a cancelled write created %s: %v", other, err)
	}
}
