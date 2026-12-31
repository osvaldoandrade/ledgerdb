package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// charSameManifest compares two manifests field by field. Dates must be the
// same instant, and a date of got that is set must be in UTC; a nil list of
// migrations differs from an empty one.
//
// Time: O(m) | Space: O(1), where m is the number of migrations.
func charSameManifest(got, want domain.Manifest) bool {
	if _, offset := got.CreatedAt.Zone(); !got.CreatedAt.IsZero() && offset != 0 {
		return false
	}
	return got.Version == want.Version && got.Name == want.Name &&
		got.StreamLayout == want.StreamLayout && got.HistoryMode == want.HistoryMode &&
		got.CreatedAt.Equal(want.CreatedAt) && reflect.DeepEqual(got.AppliedMigrations, want.AppliedMigrations)
}

// charProblems checks the problems of a manifest file: one per wanted text,
// in order, each starting with it. Texts of this package are given whole;
// those that end with an error of the standard library are given up to it.
// A missing, extra or different problem fails the test.
//
// Time: O(n·l) | Space: O(n·l), where n is len(got) and l the length of
// the longest text.
func charProblems(t *testing.T, got []error, want []string) {
	t.Helper()
	texts := make([]string, 0, len(got))
	for _, problem := range got {
		texts = append(texts, problem.Error())
	}
	if len(texts) != len(want) {
		t.Fatalf("problems %q, want %d starting with %q", texts, len(want), want)
	}
	for i := range want {
		if !strings.HasPrefix(texts[i], want[i]) {
			t.Fatalf("problem %d is %q, want it to start with %q", i, texts[i], want[i])
		}
	}
}

// TestCharacterizationManifestBytes pins the bytes of db.yaml for a given
// manifest, written by Store.WriteManifest and by WriteManifestFile alike,
// and the manifest that reading those bytes gives back.
//
// It also pins what the writer does not do, which a rewrite could "fix"
// without noticing that files already on disk were written this way:
//
//   - the zero manifest is written as a version 1 manifest, whose layout
//     defaults to flat (a version 2 manifest without layout gets sharded);
//   - the name is put on one line, runs of white space becoming one space;
//   - layout, history mode and version are written as given, valid or not,
//     so the writer can produce a file the reader then reports problems for;
//   - migration names are joined with commas and not escaped: a name with a
//     comma or outer spaces does not read back as it was written;
//   - created_at is left out when it is zero, and written in UTC with the
//     nanoseconds it has, no more.
func TestCharacterizationManifestBytes(t *testing.T) {
	t.Parallel()
	flat, sharded := domain.StreamLayoutFlat, domain.StreamLayoutSharded
	appendMode, amend := domain.HistoryModeAppend, domain.HistoryModeAmend
	// 03:04:05.123456789 at UTC+1 is 02:04:05.123456789 UTC.
	created := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.FixedZone("", 3600))

	cases := []struct {
		name     string
		manifest domain.Manifest
		bytes    string
		readBack domain.Manifest
		problems []string
	}{
		{
			name: "every field",
			manifest: domain.Manifest{Version: 2, Name: "shop", CreatedAt: created, StreamLayout: sharded, HistoryMode: appendMode,
				AppliedMigrations: []string{"0001_users", "0002_orders"}},
			bytes: "version: 2\nname: shop\nstream_layout: sharded\nhistory_mode: append\n" +
				"created_at: 2026-01-02T02:04:05.123456789Z\napplied_migrations: 0001_users,0002_orders\n",
			readBack: domain.Manifest{Version: 2, Name: "shop", CreatedAt: created.UTC(), StreamLayout: sharded, HistoryMode: appendMode,
				AppliedMigrations: []string{"0001_users", "0002_orders"}},
		},
		{
			name:     "NewManifest",
			manifest: domain.NewManifest("ledger", time.Date(2026, 12, 25, 10, 30, 0, 0, time.UTC)),
			bytes:    "version: 2\nname: ledger\nstream_layout: sharded\nhistory_mode: append\ncreated_at: 2026-12-25T10:30:00Z\n",
			readBack: domain.Manifest{Version: 2, Name: "ledger", CreatedAt: time.Date(2026, 12, 25, 10, 30, 0, 0, time.UTC),
				StreamLayout: sharded, HistoryMode: appendMode},
		},
		{
			name:     "zero manifest",
			manifest: domain.Manifest{},
			bytes:    "version: 1\nname: \nstream_layout: flat\nhistory_mode: append\n",
			readBack: domain.Manifest{Version: 1, StreamLayout: flat, HistoryMode: appendMode},
		},
		{
			name:     "version 2 without format",
			manifest: domain.Manifest{Version: 2},
			bytes:    "version: 2\nname: \nstream_layout: sharded\nhistory_mode: append\n",
			readBack: domain.Manifest{Version: 2, StreamLayout: sharded, HistoryMode: appendMode},
		},
		{
			name:     "name with line breaks and tabs",
			manifest: domain.Manifest{Version: 2, Name: " my\n shop\tname ", StreamLayout: flat, HistoryMode: amend},
			bytes:    "version: 2\nname: my shop name\nstream_layout: flat\nhistory_mode: amend\n",
			readBack: domain.Manifest{Version: 2, Name: "my shop name", StreamLayout: flat, HistoryMode: amend},
		},
		{
			name: "values written as given",
			manifest: domain.Manifest{Version: 7, Name: "a: b #c", StreamLayout: "bogus", HistoryMode: "weird",
				AppliedMigrations: []string{"a,b", " c "}},
			bytes:    "version: 7\nname: a: b #c\nstream_layout: bogus\nhistory_mode: weird\napplied_migrations: a,b, c \n",
			readBack: domain.Manifest{Version: 7, Name: "a: b #c", AppliedMigrations: []string{"a", "b", "c"}},
			problems: []string{
				"parse manifest stream_layout: invalid stream layout: bogus",
				"parse manifest history_mode: invalid history mode: weird",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			byStore, byFile := t.TempDir(), t.TempDir()
			if err := NewStore(byStore).WriteManifest(ctx, tc.manifest); err != nil {
				t.Fatalf("WriteManifest: %v", err)
			}
			if err := WriteManifestFile(byFile, tc.manifest, false); err != nil {
				t.Fatalf("WriteManifestFile: %v", err)
			}
			for _, dir := range []string{byStore, byFile} {
				if got := charReadFile(t, dir, "db.yaml"); got != tc.bytes {
					t.Fatalf("db.yaml holds %q, want %q", got, tc.bytes)
				}
				gittest.EqualStrings(t, "directory of db.yaml", charListing(t, dir), []string{"db.yaml"})
			}
			file, err := ReadManifestFile(byStore)
			if err != nil || !file.Exists || !charSameManifest(file.Manifest, tc.readBack) {
				t.Fatalf("ReadManifestFile = %+v, %v; want manifest %+v", file, err, tc.readBack)
			}
			charProblems(t, file.Problems, tc.problems)
		})
	}
}

// TestCharacterizationManifestLenientReading pins how db.yaml is read today:
// line by line, "key: value", unknown keys and malformed lines skipped, bad
// values reported as problems and left empty, missing ones defaulted. It
// pins the manifest ReadManifestFile returns, its problems, and what
// ResolveManifest and LoadManifest make of the same file: the manifest when
// there is no problem, and otherwise the first problem with a hint that
// names the repository path as it was given.
//
// Several of these readings are surprising and look like bugs; they are
// pinned because existing files are read this way:
//
//   - an empty file (what an interrupted Store.WriteManifest, which
//     truncates and writes in place, leaves behind), a file of comments, or a
//     file whose keys are not lower case is a valid version 1 manifest, so
//     the layout is flat: the documents of a sharded repository are not
//     found, and no problem is reported;
//   - a byte order mark hides the first line, with the same effect when that
//     line is the version and no layout is given;
//   - a comment after a value is part of the value;
//   - any integer is accepted as version, also negative ones.
func TestCharacterizationManifestLenientReading(t *testing.T) {
	t.Parallel()
	flat, sharded := domain.StreamLayoutFlat, domain.StreamLayoutSharded
	appendMode, amend := domain.HistoryModeAppend, domain.HistoryModeAmend
	const badVersion = `parse manifest version: strconv.Atoi: parsing "two": invalid syntax`

	cases := []struct {
		name     string
		content  string
		manifest domain.Manifest
		problems []string
	}{
		{name: "empty file", content: "",
			manifest: domain.Manifest{Version: 1, StreamLayout: flat, HistoryMode: appendMode}},
		{name: "comments and blank lines", content: "\n# written by hand\n\n   # indented\n",
			manifest: domain.Manifest{Version: 1, StreamLayout: flat, HistoryMode: appendMode}},
		{name: "keys in upper case", content: "VERSION: 2\nName: shop\nStream_Layout: sharded\n",
			manifest: domain.Manifest{Version: 1, StreamLayout: flat, HistoryMode: appendMode}},
		{name: "byte order mark", content: "\ufeffversion: 2\nname: shop\n",
			manifest: domain.Manifest{Version: 1, Name: "shop", StreamLayout: flat, HistoryMode: appendMode}},
		{name: "no version", content: "name: shop\n",
			manifest: domain.Manifest{Version: 1, Name: "shop", StreamLayout: flat, HistoryMode: appendMode}},
		{name: "version 0", content: "version: 0\n",
			manifest: domain.Manifest{Version: 1, StreamLayout: flat, HistoryMode: appendMode}},
		{name: "version 1 with a layout", content: "version: 1\nstream_layout: sharded\n",
			manifest: domain.Manifest{Version: 1, StreamLayout: sharded, HistoryMode: appendMode}},
		{name: "negative version", content: "version: -3\n",
			manifest: domain.Manifest{Version: -3, StreamLayout: flat, HistoryMode: appendMode}},
		{name: "version from the future", content: "version: 99\n",
			manifest: domain.Manifest{Version: 99, StreamLayout: sharded, HistoryMode: appendMode}},
		{name: "CRLF line ends", content: "version: 2\r\nname: shop\r\nstream_layout: flat\r\nhistory_mode: amend\r\n",
			manifest: domain.Manifest{Version: 2, Name: "shop", StreamLayout: flat, HistoryMode: amend}},
		{name: "no final newline", content: "version: 2\nname: shop",
			manifest: domain.Manifest{Version: 2, Name: "shop", StreamLayout: sharded, HistoryMode: appendMode}},
		{name: "spaces around keys and values, none after the colon", content: "version:2\n  name :  my shop  \n\tstream_layout:flat\n",
			manifest: domain.Manifest{Version: 2, Name: "my shop", StreamLayout: flat, HistoryMode: appendMode}},
		{name: "a value keeps its own colons", content: "version: 2\nname: a: b\n",
			manifest: domain.Manifest{Version: 2, Name: "a: b", StreamLayout: sharded, HistoryMode: appendMode}},
		{name: "last value wins, unknown keys and lines without colon skipped",
			content:  "version: 2\nname: first\nowner: someone\nnot a key value line\nname: last\n",
			manifest: domain.Manifest{Version: 2, Name: "last", StreamLayout: sharded, HistoryMode: appendMode}},
		{name: "date with an offset", content: "version: 2\ncreated_at: 2026-01-02T03:04:05+01:00\n",
			manifest: domain.Manifest{Version: 2, CreatedAt: time.Date(2026, 1, 2, 2, 4, 5, 0, time.UTC), StreamLayout: sharded, HistoryMode: appendMode}},
		{name: "migrations split at commas and trimmed", content: "version: 2\napplied_migrations: 0001_a, ,0002_b,, 0003_c \n",
			manifest: domain.Manifest{Version: 2, StreamLayout: sharded, HistoryMode: appendMode, AppliedMigrations: []string{"0001_a", "0002_b", "0003_c"}}},
		{name: "empty date and migrations", content: "version: 2\ncreated_at:\napplied_migrations:\n",
			manifest: domain.Manifest{Version: 2, StreamLayout: sharded, HistoryMode: appendMode}},

		// Files with problems. A value that cannot be read is left empty; an
		// absent layout is unknown too when the version cannot be read.
		{name: "version that is not a number", content: "version: two\nname: shop\n",
			manifest: domain.Manifest{Version: 1, Name: "shop", HistoryMode: appendMode},
			problems: []string{badVersion}},
		{name: "version that is not a number, layout given", content: "version: two\nstream_layout: flat\n",
			manifest: domain.Manifest{Version: 1, StreamLayout: flat, HistoryMode: appendMode},
			problems: []string{badVersion}},
		{name: "version corrected by a later line", content: "version: two\nversion: 2\n",
			manifest: domain.Manifest{Version: 2, StreamLayout: sharded, HistoryMode: appendMode},
			problems: []string{badVersion}},
		{name: "comment after the version", content: "version: 2 # current\n",
			manifest: domain.Manifest{Version: 1, HistoryMode: appendMode},
			problems: []string{`parse manifest version: strconv.Atoi: parsing "2 # current": invalid syntax`}},
		{name: "layout, mode and date that cannot be read",
			content:  "version: 2\nname: shop\nstream_layout: shardd\nhistory_mode: amendd\ncreated_at: yesterday\napplied_migrations: 0001_a\n",
			manifest: domain.Manifest{Version: 2, Name: "shop", AppliedMigrations: []string{"0001_a"}},
			problems: []string{
				"parse manifest stream_layout: invalid stream layout: shardd",
				"parse manifest history_mode: invalid history mode: amendd",
				`parse manifest created_at: parsing time "yesterday"`,
			}},
		{name: "empty layout and mode", content: "version: 2\nstream_layout:\nhistory_mode:\n",
			manifest: domain.Manifest{Version: 2},
			problems: []string{
				"parse manifest stream_layout: stream layout is required",
				"parse manifest history_mode: history mode is required",
			}},
		{name: "layout corrected by a later line", content: "version: 2\nstream_layout: shardd\nstream_layout: flat\n",
			manifest: domain.Manifest{Version: 2, StreamLayout: flat, HistoryMode: appendMode},
			problems: []string{"parse manifest stream_layout: invalid stream layout: shardd"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			writeManifestTestFile(t, dir, tc.content)

			file, err := ReadManifestFile(dir)
			if err != nil || !file.Exists || !charSameManifest(file.Manifest, tc.manifest) {
				t.Fatalf("ReadManifestFile = %+v, %v; want manifest %+v", file, err, tc.manifest)
			}
			charProblems(t, file.Problems, tc.problems)

			resolved, source, err := testRuntime.ResolveManifest(context.Background(), dir, dir)
			loaded, loadErr := NewStore(dir).LoadManifest(context.Background())
			if len(tc.problems) == 0 {
				if err != nil || source != ManifestSourceFile || !charSameManifest(resolved, tc.manifest) {
					t.Fatalf("ResolveManifest = %+v from %q, %v; want the manifest of the file", resolved, source, err)
				}
				if loadErr != nil || !charSameManifest(loaded, tc.manifest) {
					t.Fatalf("LoadManifest = %+v, %v; want the manifest of the file", loaded, loadErr)
				}
				return
			}
			hint := " (fix db.yaml or rewrite it with `ledgerdb --repo " + dir + " repair manifest`)"
			want := file.Problems[0].Error() + hint
			if err == nil || err.Error() != want || source != "" || !charSameManifest(resolved, domain.Manifest{}) {
				t.Fatalf("ResolveManifest = %+v from %q, %v; want no manifest and the error %q", resolved, source, err, want)
			}
			if loadErr == nil || loadErr.Error() != want || !charSameManifest(loaded, domain.Manifest{}) {
				t.Fatalf("LoadManifest = %+v, %v; want no manifest and the error %q", loaded, loadErr, want)
			}
		})
	}
}

// TestCharacterizationManifestFileErrors pins what the manifest functions
// return when the file cannot be used as asked: the sentinel a caller can
// test for and the part of the text this package writes (the rest is the
// operating system's).
//
//   - Reading a path without db.yaml is not an error; reading one that cannot
//     be read as a file is, with the prefix "read manifest: ".
//   - WriteManifestFile without replace refuses an existing db.yaml with
//     os.ErrExist and a text that names the file.
//   - Neither writer creates the repository directory.
//   - Store.WriteManifest replaces an existing file without asking.
func TestCharacterizationManifestFileErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing")
	store := NewStore(dir)

	file, err := ReadManifestFile(missing)
	if err != nil || file.Exists || file.Problems != nil || !charSameManifest(file.Manifest, domain.Manifest{}) {
		t.Fatalf("ReadManifestFile without db.yaml = %+v, %v; want the zero value", file, err)
	}
	for name, write := range map[string]func() error{
		"Store.WriteManifest": func() error { return NewStore(missing).WriteManifest(ctx, domain.Manifest{}) },
		"WriteManifestFile":   func() error { return WriteManifestFile(missing, domain.Manifest{}, true) },
	} {
		err := write()
		if !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "write manifest: ") {
			t.Fatalf("%s into a missing directory: %v", name, err)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a manifest writer created the repository directory: %v", err)
	}

	first := domain.Manifest{Version: 2, Name: "first"}
	second := domain.Manifest{Version: 2, Name: "second"}
	if err := store.WriteManifest(ctx, first); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	err = WriteManifestFile(dir, second, false)
	want := "write manifest: " + filepath.Join(dir, "db.yaml") + ": file already exists"
	if !errors.Is(err, os.ErrExist) || err.Error() != want {
		t.Fatalf("WriteManifestFile over an existing db.yaml: %v; want %q", err, want)
	}
	if err := store.WriteManifest(ctx, second); err != nil {
		t.Fatalf("WriteManifest over an existing db.yaml: %v", err)
	}
	if got := charReadFile(t, dir, "db.yaml"); got != "version: 2\nname: second\nstream_layout: sharded\nhistory_mode: append\n" {
		t.Fatalf("db.yaml after the second WriteManifest holds %q", got)
	}

	// A directory called db.yaml: there, but not readable as a file.
	blocked := t.TempDir()
	if err := os.Mkdir(filepath.Join(blocked, "db.yaml"), 0o755); err != nil {
		t.Fatal(err)
	}
	file, err = ReadManifestFile(blocked)
	if err == nil || !strings.HasPrefix(err.Error(), "read manifest: ") || file.Exists {
		t.Fatalf("ReadManifestFile of a directory = %+v, %v", file, err)
	}
	if _, _, resolveErr := testRuntime.ResolveManifest(ctx, blocked, blocked); resolveErr == nil || resolveErr.Error() != err.Error() {
		t.Fatalf("ResolveManifest of a directory: %v; want %v", resolveErr, err)
	}
	if err := WriteManifestFile(blocked, first, false); !errors.Is(err, os.ErrExist) {
		t.Fatalf("WriteManifestFile over a directory called db.yaml: %v", err)
	}
}

// charFormatDoc is a document to write into a collection with the given
// layout and history mode.
type charFormatDoc struct {
	layout     domain.StreamLayout
	mode       domain.HistoryMode
	collection string
}

// TestCharacterizationFormatDetectionResultsAndTexts pins what format
// detection returns where the existing tests only check a field or a
// fragment: the whole StreamFormat of a repository without commits and of a
// path that is not a repository, the manifest inferred for them, and the
// full text of the "ambiguous" errors, which a user reads to decide how to
// repair the repository (formats sorted, the collections of each sorted and
// cut after five).
//
// The texts are built in several functions (the labels, the list of
// collections, the hint of LoadManifest): a refactor that moves them breaks
// the order or the punctuation.
func TestCharacterizationFormatDetectionResultsAndTexts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flat, sharded := domain.StreamLayoutFlat, domain.StreamLayoutSharded
	appendMode, amend := domain.HistoryModeAppend, domain.HistoryModeAmend

	t.Run("nothing to detect", func(t *testing.T) {
		t.Parallel()
		empty := initFormatTestRepo(t)
		format, err := testRuntime.DetectStreamFormat(ctx, empty)
		if err != nil || format != (StreamFormat{}) {
			t.Fatalf("DetectStreamFormat of a repository without commits = %+v, %v; want the zero value", format, err)
		}
		notARepository := filepath.Join(t.TempDir(), "plain directory")
		if err := os.Mkdir(notARepository, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{empty, notARepository, filepath.Join(notARepository, "missing")} {
			manifest, source, err := testRuntime.ResolveManifest(ctx, path, path)
			want := domain.Manifest{Version: 2, Name: filepath.Base(path), StreamLayout: sharded, HistoryMode: appendMode}
			if err != nil || source != ManifestSourceDefault || !charSameManifest(manifest, want) {
				t.Fatalf("ResolveManifest(%s) = %+v from %q, %v; want %+v from %q", path, manifest, source, err, want, ManifestSourceDefault)
			}
		}
	})

	cases := []struct {
		name string
		docs []charFormatDoc
		text string
	}{
		{
			name: "one collection with both layouts",
			docs: []charFormatDoc{{sharded, appendMode, "users"}, {flat, appendMode, "users"}},
			text: "stream format is ambiguous: collections disagree: flat+sharded/append (users)",
		},
		{
			name: "collections with other layouts and modes",
			docs: []charFormatDoc{{sharded, amend, "orders"}, {flat, appendMode, "users"}, {flat, amend, "audit"}},
			text: "stream format is ambiguous: collections disagree: flat/amend (audit); flat/append (users); sharded/amend (orders)",
		},
		{
			name: "more than five collections of one format",
			docs: []charFormatDoc{
				{flat, appendMode, "g"}, {flat, appendMode, "a"}, {flat, appendMode, "f"}, {flat, appendMode, "b"},
				{flat, appendMode, "e"}, {flat, appendMode, "c"}, {flat, appendMode, "d"}, {sharded, appendMode, "z"},
			},
			text: "stream format is ambiguous: collections disagree: flat/append (a, b, c, d, e and 2 more); sharded/append (z)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			repo := initFormatTestRepo(t)
			for _, doc := range tc.docs {
				putFormatTestDoc(t, repo, doc.layout, doc.mode, doc.collection, "d1")
			}
			format, err := testRuntime.DetectStreamFormat(ctx, repo)
			if !errors.Is(err, domain.ErrFormatAmbiguous) || err.Error() != tc.text || format != (StreamFormat{}) {
				t.Fatalf("DetectStreamFormat = %+v, %v; want the error %q", format, err, tc.text)
			}
			want := "db.yaml is missing in " + repo + " and " + tc.text + "; choose the format and write it with " +
				"`ledgerdb --repo " + repo + " repair manifest --layout <flat|sharded> --history-mode <append|amend> --force`"
			manifest, source, err := testRuntime.ResolveManifest(ctx, repo, repo)
			if !errors.Is(err, domain.ErrFormatAmbiguous) || err.Error() != want || source != "" || !charSameManifest(manifest, domain.Manifest{}) {
				t.Fatalf("ResolveManifest = %+v from %q, %v; want the error %q", manifest, source, err, want)
			}
		})
	}
}
