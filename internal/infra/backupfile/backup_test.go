package backupfile

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The tests of the archive file that need this adapter's seams, moved here
// from internal/app/dr/backup_test.go with the code they test. They drive the
// backup use case through Files, with failures injected through createTemp,
// over the clock of internal/testutil/fakes and the bundler, the snapshotter
// and the repository fixture of internal/testutil/backupfix.

// faultyFile wraps the real temp file and injects failures, the way a full
// disk (write), an I/O error on flush (sync) or a network filesystem that
// reports deferred write errors (close) would. One WriteArchive call owns
// it, as it owns the file it wraps.
type faultyFile struct {
	*os.File
	failWriteAfter int64 // fail once more than this many bytes were written; <0 disables
	written        int64
	syncErr        error
	closeErr       error
}

// Write fails, writing nothing, once the bytes written would pass
// failWriteAfter; otherwise it writes to the real file.
//
// Time: O(n) | Space: O(1), where n is len(p).
func (f *faultyFile) Write(p []byte) (int, error) {
	if f.failWriteAfter >= 0 && f.written+int64(len(p)) > f.failWriteAfter {
		return 0, errors.New("injected write failure: no space left on device")
	}
	n, err := f.File.Write(p)
	f.written += int64(n)
	return n, err
}

// Sync returns syncErr when it is set, else syncs the real file.
//
// Time: O(1), plus the fsync | Space: O(1).
func (f *faultyFile) Sync() error {
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.File.Sync()
}

// Close closes the real file, then returns closeErr when it is set, as a
// file system that reports a deferred write error on close would.
//
// Time: O(1), plus the close | Space: O(1).
func (f *faultyFile) Close() error {
	err := f.File.Close()
	if f.closeErr != nil {
		return f.closeErr
	}
	return err
}

// backupParts are the ports a test builds its BackupService from, so that a
// case can replace one of them before the service exists.
type backupParts struct {
	bundler     dr.Bundler
	snapshotter dr.SidecarSnapshotter
	files       Files
}

// TestBackupFailureLeavesNoPartialArchive checks that every failure of a
// backup (a write mid-stream or while finishing it, the sync, the close,
// the sidecar snapshot, the bundle, a repository file that is not regular)
// returns an error, leaves no temporary or partial file in the output
// directory, and keeps a previous archive at the output path intact. The
// old implementation truncated the previous archive and left a partial one
// behind when, for example, the sidecar could not be read.
func TestBackupFailureLeavesNoPartialArchive(t *testing.T) {
	cases := []struct {
		name    string
		wantErr string
		setup   func(t *testing.T, parts *backupParts, opts *dr.BackupOptions, repoDir string)
	}{
		{
			// An incompressible bundle larger than the write buffer makes the
			// failure surface while entries are still being streamed.
			name:    "write fails mid-stream",
			wantErr: "archive repo.bundle",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				payload := make([]byte, 3*archiveWriteBuffer)
				if _, err := rand.Read(payload); err != nil {
					panic(err)
				}
				parts.bundler = &backupfix.Bundler{Payload: payload}
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = archiveWriteBuffer + 1 })
			},
		},
		{
			name:    "write fails while finishing the stream",
			wantErr: "write backup archive",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = 64 })
			},
		},
		{
			name:    "sync fails",
			wantErr: "sync backup archive",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.syncErr = errors.New("injected EIO on fsync") })
			},
		},
		{
			name:    "close reports a deferred write error",
			wantErr: "close backup archive",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.closeErr = errors.New("injected EDQUOT on close") })
			},
		},
		{
			name:    "sidecar snapshot fails",
			wantErr: "snapshot sidecar",
			setup: func(_ *testing.T, parts *backupParts, opts *dr.BackupOptions, _ string) {
				parts.snapshotter = &backupfix.Snapshotter{Err: errors.New("database is locked")}
				opts.IncludeSidecar = true
				opts.SidecarPath = "index.db"
			},
		},
		{
			name:    "bundle fails",
			wantErr: "git bundle",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.bundler = &backupfix.Bundler{Err: errors.New("git bundle: exit status 128")}
			},
		},
		{
			// A dangling symlink cannot be archived; it must fail the backup
			// rather than be skipped silently.
			name:    "repository file is not regular",
			wantErr: "collect collections",
			setup: func(t *testing.T, _ *backupParts, _ *dr.BackupOptions, repoDir string) {
				if runtime.GOOS == "windows" {
					t.Skip("symlinks need privileges on windows")
				}
				link := filepath.Join(repoDir, "collections", "users", "dangling.json")
				if err := os.Symlink(filepath.Join(repoDir, "missing"), link); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repoDir, _ := backupfix.WriteRepoFixture(t)
			outDir := t.TempDir()
			out := filepath.Join(outDir, "backup.tar.gz")
			previous := []byte("previous good archive")
			if err := os.WriteFile(out, previous, 0o644); err != nil {
				t.Fatal(err)
			}

			parts := backupParts{
				bundler:     &backupfix.Bundler{Payload: bytes.Repeat([]byte("bundle-bytes "), 4096)},
				snapshotter: &backupfix.Snapshotter{Payload: []byte("snapshot")},
				files:       Files{RepoPath: repoDir},
			}
			opts := dr.BackupOptions{OutputPath: out}
			tc.setup(t, &parts, &opts, repoDir)
			svc := dr.NewBackupService(repoDir, dr.BackupPorts{Bundler: parts.bundler, Snapshotter: parts.snapshotter, Files: parts.files, Clock: fakes.Clock{At: backupfix.TestTime}}, buildinfo.ResolvedVersion())

			_, err := svc.Backup(context.Background(), opts)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected an error containing %q, got %v", tc.wantErr, err)
			}
			got, err := os.ReadFile(out)
			if err != nil || !bytes.Equal(got, previous) {
				t.Fatalf("previous archive was not preserved: %q %v", got, err)
			}
			if names := backupfix.DirEntries(t, outDir); len(names) != 1 || names[0] != "backup.tar.gz" {
				t.Fatalf("output directory has leftovers: %v", names)
			}
		})
	}
}

// faultyCreateTemp returns a createTemp seam that creates the real temporary
// file and wraps it in a faultyFile, which configure arms with the failures
// of one case.
//
// Time: O(1) per file created | Space: O(1).
func faultyCreateTemp(configure func(*faultyFile)) func(dir, pattern string) (archiveFile, error) {
	return func(dir, pattern string) (archiveFile, error) {
		f, err := os.CreateTemp(dir, pattern)
		if err != nil {
			return nil, err
		}
		faulty := &faultyFile{File: f, failWriteAfter: -1}
		configure(faulty)
		return faulty, nil
	}
}

// manifestTrailer is the trailer the backup use case gives WriteArchive:
// backup.json, describing the files archived before it. It stands in for
// BackupManifest.seal of internal/app/dr, which is unexported, and leaves
// out what these tests do not read (time, source, version).
//
// Time: O(f) | Space: O(f), where f is len(files).
func manifestTrailer(files []dr.BackupFile) (string, []byte, error) {
	manifest := dr.BackupManifest{FormatVersion: dr.BackupFormatVersion, Files: files}
	for _, file := range files {
		if file.Name == dr.BackupBundleName {
			manifest.BundleHash, manifest.BundleSize = file.SHA256, file.Size
		}
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	return dr.BackupManifestName, data, err
}

// TestWriteArchiveReportsFailureWhileFinishingStream checks that a failure
// that only surfaces when the gzip footer is flushed fails the archive:
// the writer is cut one byte short of the complete stream. The old writer
// ignored the errors of its deferred Close calls.
func TestWriteArchiveReportsFailureWhileFinishingStream(t *testing.T) {
	src := filepath.Join(t.TempDir(), "bundle")
	if err := os.WriteFile(src, bytes.Repeat([]byte("x"), 10_000), 0o644); err != nil {
		t.Fatal(err)
	}
	sources := []dr.ArchiveSource{{Name: dr.BackupBundleName, Path: src}}

	var full bytes.Buffer
	if err := writeArchive(context.Background(), &full, sources, time.Time{}, manifestTrailer); err != nil {
		t.Fatal(err)
	}
	// Fail on the very last bytes, which are only written by Close.
	w := &limitedWriter{limit: full.Len() - 1}
	err := writeArchive(context.Background(), w, sources, time.Time{}, manifestTrailer)
	if err == nil {
		t.Fatal("expected an error when the stream cannot be finished")
	}
}

// limitedWriter accepts the first limit bytes and fails any write that would
// go past them.
type limitedWriter struct {
	limit   int
	written int
}

// Write writes nothing and fails when p would take the total past limit.
func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, fmt.Errorf("injected failure after %d bytes", w.written)
	}
	w.written += len(p)
	return len(p), nil
}

// TestCopyEntryDetectsSourceChangingSize checks that copyEntry fails for a
// source that holds fewer or more bytes than its header promised.
func TestCopyEntryDetectsSourceChangingSize(t *testing.T) {
	cases := map[string]struct {
		data string
		size int64
	}{
		"shrank": {data: "short", size: 10},
		"grew":   {data: "longer than declared", size: 4},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			tw := tar.NewWriter(io.Discard)
			_, err := copyEntry(context.Background(), tw, "repo.bundle", strings.NewReader(tc.data), tc.size, backupfix.TestTime)
			if err == nil {
				t.Fatal("expected error for a source that changed while being archived")
			}
		})
	}
}

// TestRepoFilesCopiesTheFilesItLists pins what RepoFiles hands out: a source
// for every file, in the order of the roots and of the walk, that holds the
// bytes the file had during the call and names no file, so that the archive
// written from the sources later is the repository as it was then, whatever
// happened to its files since: one changed, one removed, one added.
func TestRepoFilesCopiesTheFilesItLists(t *testing.T) {
	repoDir, fixture := backupfix.WriteRepoFixture(t)
	backupfix.WriteFile(t, filepath.Join(repoDir, "migrations", "0002_empty.json"), "")
	fixture["migrations/0002_empty.json"] = ""
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "collections", "migrations", "missing"}, name, 1<<20)
	if err != nil {
		t.Fatalf("RepoFiles: %v", err)
	}
	wantOrder := []string{
		"repo/db.yaml",
		"repo/collections/orders/schema.json",
		"repo/collections/users/indexes.json",
		"repo/collections/users/schema.json",
		"repo/migrations/0001_add_status.json",
		"repo/migrations/0002_empty.json",
	}
	var order []string
	for _, source := range sources {
		order = append(order, source.Name)
		if source.Path != "" {
			t.Fatalf("source %s names the file %s: it would be read again when the archive is written", source.Name, source.Path)
		}
		if want := fixture[strings.TrimPrefix(source.Name, "repo/")]; string(source.Data) != want {
			t.Fatalf("source %s holds %q, want %q", source.Name, source.Data, want)
		}
	}
	if strings.Join(order, "\n") != strings.Join(wantOrder, "\n") {
		t.Fatalf("sources:\n got: %q\nwant: %q", order, wantOrder)
	}

	// The repository moves on; the archive does not.
	backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), "version: 2\nname: later\n")
	backupfix.WriteFile(t, filepath.Join(repoDir, "collections", "invoices", "schema.json"), "{}")
	if err := os.Remove(filepath.Join(repoDir, "collections", "users", "schema.json")); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	var archived []dr.BackupFile
	trailer := func(files []dr.BackupFile) (string, []byte, error) {
		archived = files
		return manifestTrailer(files)
	}
	if err := writeArchive(context.Background(), &archive, sources, backupfix.TestTime, trailer); err != nil {
		t.Fatalf("writeArchive: %v", err)
	}
	if len(archived) != len(wantOrder) {
		t.Fatalf("archived %d files, want %d", len(archived), len(wantOrder))
	}
	for i, file := range archived {
		want := fixture[strings.TrimPrefix(wantOrder[i], "repo/")]
		if file.Name != wantOrder[i] || file.Size != int64(len(want)) || file.SHA256 != digest(want) {
			t.Fatalf("archived[%d] = %+v, want %s with the bytes it had when it was listed", i, file, wantOrder[i])
		}
	}
}

// TestRepoFilesReportsAFileItCannotRead pins the errors of the copy: a file
// that cannot be opened fails the call with "open <path>: " and the error of
// the operating system, the text the archive writer gave it when the file
// was read there, and a file that is refused while it is listed still fails
// with the listing's error, before anything is read.
func TestRepoFilesReportsAFileItCannotRead(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a file mode that refuses reads")
	}
	repoDir, _ := backupfix.WriteRepoFixture(t)
	locked := filepath.Join(repoDir, "db.yaml")
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	roots := []string{"db.yaml", "collections", "migrations"}
	_, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), roots, name, 1<<20)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || pathErr.Op != "open" || err.Error() != "open "+locked+": "+pathErr.Error() || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("RepoFiles with an unreadable file = %v", err)
	}

	// A root is read before the next one is listed: db.yaml, the first root,
	// still fails the call, although a root after it cannot even be listed.
	link := filepath.Join(repoDir, "migrations", "0009_gone.json")
	if err := os.Symlink(filepath.Join(repoDir, "missing"), link); err != nil {
		t.Fatal(err)
	}
	_, err = Files{RepoPath: repoDir}.RepoFiles(context.Background(), roots, name, 1<<20)
	if !errors.As(err, &pathErr) || pathErr.Op != "open" || err.Error() != "open "+locked+": "+pathErr.Error() {
		t.Fatalf("RepoFiles with an unreadable first root and a dangling link in a later one = %v", err)
	}

	// Within a root the listing fails first: with db.yaml readable again,
	// the dangling link is met after the unreadable migration, and reported
	// before that file is opened.
	if err := os.Chmod(locked, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(repoDir, "migrations", "0001_add_status.json"), 0o000); err != nil {
		t.Fatal(err)
	}
	_, err = Files{RepoPath: repoDir}.RepoFiles(context.Background(), roots, name, 1<<20)
	if !errors.As(err, &pathErr) || pathErr.Op != "stat" || err.Error() != "collect migrations: stat "+link+": "+pathErr.Error() {
		t.Fatalf("RepoFiles with a dangling link = %v", err)
	}
}

// TestRepoFilesReadsARootBeforeItListsTheNext proves the order a backup's
// consistency rests on: db.yaml, the first root, is read before the other
// roots are listed, so a migration it names as applied has its files in the
// listings that follow. A migration is applied here at the worst moment,
// when the listing of collections/ has begun: as `migrate apply` does it,
// the files of the collection first and its name in db.yaml last. The copy
// then holds the db.yaml of before, which does not name it; listing every
// root before reading any, as the copy once did, gave a db.yaml that names
// the migration beside a listing of collections/ without its schema, which
// a restored repository never applies again.
func TestRepoFilesReadsARootBeforeItListsTheNext(t *testing.T) {
	repoDir, fixture := backupfix.WriteRepoFixture(t)
	const applied = "version: 2\nname: test\napplied_migrations: 0001_add_status,0002_invoices\n"
	migrated := false
	name := func(rel string) (string, error) {
		if !migrated && strings.HasPrefix(rel, "collections/") {
			migrated = true
			backupfix.WriteFile(t, filepath.Join(repoDir, "migrations", "0002_invoices.json"), `{"collection":"invoices","schema":{"type":"object"}}`)
			backupfix.WriteFile(t, filepath.Join(repoDir, "collections", "invoices", "schema.json"), `{"type":"object"}`)
			backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), applied)
		}
		return "repo/" + rel, nil
	}
	sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "collections", "migrations"}, name, 1<<20)
	if err != nil || !migrated {
		t.Fatalf("RepoFiles: %v (migration applied meanwhile: %v)", err, migrated)
	}
	held := map[string]string{}
	for _, source := range sources {
		held[source.Name] = string(source.Data)
	}
	if got := held["repo/db.yaml"]; got != fixture["db.yaml"] {
		t.Fatalf("the copy of db.yaml is %q, want the one read before the other roots were listed, %q", got, fixture["db.yaml"])
	}
	// The invariant itself, whatever the copy of db.yaml is: a migration it
	// names has its migration file and the schema of its collection.
	if strings.Contains(held["repo/db.yaml"], "0002_invoices") {
		for _, needed := range []string{"repo/migrations/0002_invoices.json", "repo/collections/invoices/schema.json"} {
			if _, ok := held[needed]; !ok {
				t.Fatalf("the copy of db.yaml names 0002_invoices, and the copy lacks %s", needed)
			}
		}
	}
}

// TestRepoFilesStopsWhenItsContextEnds checks that the copy honours its
// context between two files: with a context that has ended it reads nothing
// and fails with the context's error itself, and one that ends while the
// files are read stops the copy at the next file.
func TestRepoFilesStopsWhenItsContextEnds(t *testing.T) {
	repoDir, _ := backupfix.WriteRepoFixture(t)
	roots := []string{"db.yaml", "collections", "migrations"}
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sources, err := (Files{RepoPath: repoDir}).RepoFiles(ctx, roots, name, 1<<20); err != context.Canceled || sources != nil {
		t.Fatalf("RepoFiles with a canceled context = %+v, %v; want no source and context.Canceled itself", sources, err)
	}

	// The context ends once db.yaml is read, while collections/ is listed:
	// no file of that root is read after it.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	listed := 0
	sources, err := Files{RepoPath: repoDir}.RepoFiles(ctx, roots, func(rel string) (string, error) {
		listed++
		cancel()
		return name(rel)
	}, 1<<20)
	if err != context.Canceled || sources != nil || listed == 0 {
		t.Fatalf("RepoFiles with a context that ends meanwhile = %+v, %v after %d file(s) listed; want context.Canceled", sources, err, listed)
	}
}

// TestReadWholeRefusesASourceThatChangedSize checks the read behind the copy
// of a repository file against the size the file had when it was opened: a
// source that ends before it was cut while it was read, one that goes on
// after it was written, and both fail the backup with the error the archive
// writer gives a source on disk, where a short read was once archived as
// the whole file. A source of exactly its size, the empty one included, is
// returned whole.
func TestReadWholeRefusesASourceThatChangedSize(t *testing.T) {
	for _, tc := range []struct {
		data string
		size int64
		want string
	}{
		{"short", 10, "archive repo/db.yaml: source shrank while being archived (5 of 10 bytes)"},
		{"", 3, "archive repo/db.yaml: source shrank while being archived (0 of 3 bytes)"},
		{"longer than it was", 4, "archive repo/db.yaml: source grew while being archived"},
		{"no longer empty", 0, "archive repo/db.yaml: source grew while being archived"},
		{"exact", 5, ""},
		{"", 0, ""},
	} {
		data, err := readWhole("repo/db.yaml", strings.NewReader(tc.data), tc.size)
		if tc.want == "" {
			if err != nil || string(data) != tc.data {
				t.Errorf("readWhole(%q, %d) = %q, %v; want the bytes", tc.data, tc.size, data, err)
			}
			continue
		}
		if err == nil || err.Error() != tc.want || data != nil {
			t.Errorf("readWhole(%q, %d) = %q, %v; want %q", tc.data, tc.size, data, err, tc.want)
		}
	}
	failed := errors.New("read failed")
	if _, err := readWhole("repo/db.yaml", io.MultiReader(strings.NewReader("ab"), iotest{failed}), 4); !errors.Is(err, failed) || err.Error() != "archive repo/db.yaml: read failed" {
		t.Errorf("readWhole of a source that cannot be read = %v", err)
	}
}

// iotest is a reader that fails with err.
type iotest struct{ err error }

// Read returns the error of r and no bytes.
func (r iotest) Read([]byte) (int, error) { return 0, r.err }

// TestRepoFilesRefusesAFileOutsideTheRepository checks that a backup
// archives only what lies below its repository: a root that climbs out of
// it ("../other") is refused at the first file it would archive, by the
// path of that file, before anything is read. Before, the path of such a
// file relative to the repository ("../other/secret.json") went to the rule
// of entry names, which joins it to the prefix of the repository's entries:
// the clean name it gives, "other/secret.json", is a valid entry, outside
// the repository's part of the archive, and the file was archived under it.
// A directory whose name only starts with two dots is below the repository,
// and archived.
func TestRepoFilesRefusesAFileOutsideTheRepository(t *testing.T) {
	base := t.TempDir()
	repoDir := filepath.Join(base, "repo")
	backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), "version: 2\n")
	backupfix.WriteFile(t, filepath.Join(repoDir, "..data", "kept.json"), "{}")
	secret := filepath.Join(base, "other", "secret.json")
	backupfix.WriteFile(t, secret, `{"not":"of this repository"}`)
	// The rule of the backup use case: repo/<rel>, cleaned.
	name := func(rel string) (string, error) { return path.Join("repo", rel), nil }

	for _, roots := range [][]string{{"db.yaml", "../other"}, {"db.yaml", "collections/../../other/secret.json"}, {".."}} {
		sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), roots, name, 1<<20)
		if err == nil || sources != nil || !strings.HasSuffix(err.Error(), ": not below the repository") {
			t.Fatalf("RepoFiles(%q) = %+v, %v; want the refusal of a file that is not below the repository, and no source", roots, sources, err)
		}
	}
	_, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "../other"}, name, 1<<20)
	if want := "collect ../other: cannot archive " + secret + ": not below the repository"; err == nil || err.Error() != want {
		t.Fatalf("RepoFiles with a root outside the repository = %v, want %q", err, want)
	}

	sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "..data"}, name, 1<<20)
	if err != nil || len(sources) != 2 || sources[1].Name != "repo/..data/kept.json" {
		t.Fatalf("RepoFiles with a directory whose name starts with two dots = %+v, %v; want it archived", sources, err)
	}
}

// TestRepoFilesLeavesOnDiskWhatDoesNotFit pins the bound of the copy: the
// files are held in memory, in order, while they fit in the room given; one
// that does not fit in what is left stays a source on disk, archived by
// streaming as it is when the archive is written, and the smaller files
// after it are still copied. A stray file of any size in collections/ or
// migrations/ therefore costs a backup no memory.
func TestRepoFilesLeavesOnDiskWhatDoesNotFit(t *testing.T) {
	repoDir := t.TempDir()
	big := strings.Repeat("b", 200)
	backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), "version: 2\n")                  // 11 bytes: fits
	backupfix.WriteFile(t, filepath.Join(repoDir, "collections", "users", "export.json"), big) // does not fit in what is left
	backupfix.WriteFile(t, filepath.Join(repoDir, "collections", "users", "schema.json"), `{"type":"object"}`)
	backupfix.WriteFile(t, filepath.Join(repoDir, "migrations", "0001_a.json"), strings.Repeat("m", 80)) // 11+17+80 > 100
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "collections", "migrations"}, name, 100)
	if err != nil {
		t.Fatalf("RepoFiles: %v", err)
	}
	want := []dr.ArchiveSource{
		{Name: "repo/db.yaml", Data: []byte("version: 2\n")},
		{Name: "repo/collections/users/export.json", Path: filepath.Join(repoDir, "collections", "users", "export.json")},
		{Name: "repo/collections/users/schema.json", Data: []byte(`{"type":"object"}`)},
		{Name: "repo/migrations/0001_a.json", Path: filepath.Join(repoDir, "migrations", "0001_a.json")},
	}
	if len(sources) != len(want) {
		t.Fatalf("sources = %+v", sources)
	}
	for i, source := range sources {
		if source.Name != want[i].Name || source.Path != want[i].Path || string(source.Data) != string(want[i].Data) {
			t.Fatalf("sources[%d] = {%s %s %q}, want {%s %s %q}", i, source.Name, source.Path, source.Data, want[i].Name, want[i].Path, want[i].Data)
		}
	}

	var archived []dr.BackupFile
	trailer := func(files []dr.BackupFile) (string, []byte, error) {
		archived = files
		return manifestTrailer(files)
	}
	if err := writeArchive(context.Background(), io.Discard, sources, backupfix.TestTime, trailer); err != nil {
		t.Fatalf("writeArchive: %v", err)
	}
	if len(archived) != 4 || archived[1].Size != 200 || archived[1].SHA256 != digest(big) || archived[2].SHA256 != digest(`{"type":"object"}`) {
		t.Fatalf("archived = %+v", archived)
	}
}

// TestWriteArchivePublishesByRename checks the last steps of WriteArchive on
// the file system, which the failure tests of this package never reach (the
// tests of the use case pin them from outside): the missing directories of
// the output path are created, the archive holds every source in order and
// the trailer last, a second archive replaces the first whole, nothing but
// the archive is left in its directory (the temporary file was renamed, not
// copied), and the archive stays private to the user, as the temporary file
// was.
func TestWriteArchivePublishesByRename(t *testing.T) {
	base := t.TempDir()
	bundle := filepath.Join(base, "bundle")
	backupfix.WriteFile(t, bundle, "bundle bytes")
	out := filepath.Join(base, "out", "nested", "backup.tar.gz") // neither directory exists yet
	keep := func(string, string) (dr.EntryPlan, error) { return dr.EntryPlan{Keep: 1 << 10}, nil }
	for _, manifest := range []string{"version: 2\n", "version: 3\n"} {
		sources := []dr.ArchiveSource{{Name: dr.BackupBundleName, Path: bundle}, {Name: "repo/db.yaml", Data: []byte(manifest)}}
		if err := (Files{}).WriteArchive(context.Background(), out, sources, backupfix.TestTime, manifestTrailer); err != nil {
			t.Fatalf("WriteArchive: %v", err)
		}
		entries, err := Files{}.Extract(context.Background(), out, keep)
		if err != nil || len(entries) != 3 {
			t.Fatalf("the archive reads back as %+v, %v; want three entries", entries, err)
		}
		if entries[0].Name != dr.BackupBundleName || string(entries[0].Data) != "bundle bytes" ||
			entries[1].Name != "repo/db.yaml" || string(entries[1].Data) != manifest || entries[2].Name != dr.BackupManifestName {
			t.Fatalf("entries %q, %q, %q with %q and %q; want the bundle, db.yaml as %q, then the trailer",
				entries[0].Name, entries[1].Name, entries[2].Name, entries[0].Data, entries[1].Data, manifest)
		}
		backupfix.AssertDir(t, filepath.Dir(out), "backup.tar.gz")
	}
	info, err := os.Stat(out)
	if err != nil {
		t.Fatal(err)
	}
	// Windows has no such permission bits: a file reads as 0666 there.
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("the archive has mode %v, want 0600", info.Mode())
	}
}

// TestWriteArchiveLeavesWhatItCannotReplace pins the two failures of
// WriteArchive around the archive itself: an output path that is a directory
// holding something, over which the finished temporary file cannot be
// renamed ("move backup archive into place: <cause>"), and an output path
// whose directory is a file ("create output directory: <cause>"). Each wraps
// the error of the operating system, leaves what was there untouched and no
// temporary file beside it.
func TestWriteArchiveLeavesWhatItCannotReplace(t *testing.T) {
	sources := []dr.ArchiveSource{{Name: dr.BackupBundleName, Data: []byte("bundle")}}
	base := t.TempDir()

	taken := filepath.Join(base, "backup.tar.gz")
	backupfix.WriteFile(t, filepath.Join(taken, "kept.txt"), "kept")
	err := Files{}.WriteArchive(context.Background(), taken, sources, backupfix.TestTime, manifestTrailer)
	var linkErr *os.LinkError
	if !errors.As(err, &linkErr) || linkErr.Op != "rename" || err.Error() != "move backup archive into place: "+linkErr.Error() {
		t.Fatalf("over a directory: %v, want the rename error behind \"move backup archive into place: \"", err)
	}
	backupfix.AssertDir(t, taken, "kept.txt")

	file := filepath.Join(base, "file")
	backupfix.WriteFile(t, file, "kept")
	err = Files{}.WriteArchive(context.Background(), filepath.Join(file, "backup.tar.gz"), sources, backupfix.TestTime, manifestTrailer)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || pathErr.Op != "mkdir" || err.Error() != "create output directory: "+pathErr.Error() {
		t.Fatalf("below a file: %v, want the mkdir error behind \"create output directory: \"", err)
	}
	if data, readErr := os.ReadFile(file); readErr != nil || string(data) != "kept" {
		t.Fatalf("the file in the way reads %q (%v)", data, readErr)
	}
	backupfix.AssertDir(t, base, "backup.tar.gz", "file")
}

// TestWriteArchiveNamesTheStepThatFailed pins the errors of writeArchive
// that no failure of the file reaches: the trailer's own error, returned as
// it is (it is the use case's, which says what it could not seal); a source
// and a trailer whose name tar cannot write, each behind "write tar header
// <name>: "; and a writer that fails while the trailer's bytes are written,
// behind "write tar body <name>: ", with its cause wrapped. Operators read
// these to tell a manifest that could not be built from a disk that is
// full.
func TestWriteArchiveNamesTheStepThatFailed(t *testing.T) {
	sealErr := errors.New("seal the manifest: unsupported value")
	bundle := []dr.ArchiveSource{{Name: dr.BackupBundleName, Data: []byte("bundle")}}
	cases := []struct {
		name    string
		w       io.Writer
		sources []dr.ArchiveSource
		trailer func([]dr.BackupFile) (string, []byte, error)
		want    string // the whole text when the cause is ours, else its prefix
	}{
		{"the trailer fails", io.Discard, bundle,
			func([]dr.BackupFile) (string, []byte, error) { return "", nil, sealErr }, sealErr.Error()},
		{"a source has a name tar cannot write", io.Discard, []dr.ArchiveSource{{Name: "repo/a\x00b", Data: []byte("x")}},
			manifestTrailer, "write tar header repo/a\x00b: "},
		{"the trailer has a name tar cannot write", io.Discard, bundle,
			func([]dr.BackupFile) (string, []byte, error) { return "backup\x00.json", []byte("{}"), nil }, "write tar header backup\x00.json: "},
		// Incompressible bytes larger than the write buffer reach the writer
		// while the trailer is still being written.
		{"the writer fails while the trailer is written", &limitedWriter{}, bundle,
			func([]dr.BackupFile) (string, []byte, error) {
				return dr.BackupManifestName, charIncompressible(3 * archiveWriteBuffer), nil
			}, "write tar body backup.json: "},
	}
	for _, tc := range cases {
		err := writeArchive(context.Background(), tc.w, tc.sources, backupfix.TestTime, tc.trailer)
		switch {
		case err == nil || !strings.HasPrefix(err.Error(), tc.want):
			t.Errorf("%s: %v, want an error that starts with %q", tc.name, err, tc.want)
		case tc.want == sealErr.Error():
			if err != sealErr {
				t.Errorf("%s: %v, want the trailer's error itself", tc.name, err)
			}
		case errors.Unwrap(err) == nil:
			t.Errorf("%s: %v wraps no cause", tc.name, err)
		}
	}
}
