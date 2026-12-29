package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestParseManifestWithoutAppliedMigrationsStaysBackwardCompat checks that
// a db.yaml written before migrations existed (no applied_migrations key)
// parses with AppliedMigrations nil: a repository made by an earlier release
// opens as it did, with no migration recorded as applied.
func TestParseManifestWithoutAppliedMigrationsStaysBackwardCompat(t *testing.T) {
	t.Parallel()
	raw := []byte(strings.Join([]string{
		"version: 2",
		"name: test",
		"stream_layout: sharded",
		"history_mode: append",
		"",
	}, "\n"))

	manifest, err := parseManifest(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if manifest.AppliedMigrations != nil {
		t.Fatalf("expected nil AppliedMigrations, got %v", manifest.AppliedMigrations)
	}
}

// TestRenderManifestOmitsEmptyAppliedMigrations checks that a manifest
// without applied migrations renders without the applied_migrations key, so
// the db.yaml of a repository that never migrated stays as earlier releases
// wrote it.
func TestRenderManifestOmitsEmptyAppliedMigrations(t *testing.T) {
	t.Parallel()
	manifest := domain.Manifest{Version: 2, Name: "test", StreamLayout: domain.DefaultStreamLayout, HistoryMode: domain.DefaultHistoryMode}
	rendered := renderManifest(manifest)
	if strings.Contains(rendered, "applied_migrations") {
		t.Fatalf("did not expect applied_migrations key, got: %s", rendered)
	}
}

// TestManifestAppliedMigrationsRoundTrip checks that applied migrations
// survive a render and a parse, in order. The migrate use case runs only the
// migrations db.yaml does not list: one lost on the way would run twice.
func TestManifestAppliedMigrationsRoundTrip(t *testing.T) {
	t.Parallel()
	manifest := domain.Manifest{
		Version:           2,
		Name:              "test",
		StreamLayout:      domain.DefaultStreamLayout,
		HistoryMode:       domain.DefaultHistoryMode,
		AppliedMigrations: []string{"0001_users", "0002_orders"},
	}
	rendered := renderManifest(manifest)
	parsed, err := parseManifest([]byte(rendered))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(parsed.AppliedMigrations) != 2 || parsed.AppliedMigrations[0] != "0001_users" || parsed.AppliedMigrations[1] != "0002_orders" {
		t.Fatalf("round trip failed: %v", parsed.AppliedMigrations)
	}
}

// TestLoadManifestWithoutFileDetectsShardedLayout reproduces the bug fixed
// in #129 (missing db.yaml): a repository whose db.yaml is missing (db.yaml
// lives outside git, so every `git clone` loses it) used to be read as the
// legacy flat layout, hiding every document of a sharded repository. The
// load must detect sharded/append from the documents, with the current
// manifest version and the directory's name.
func TestLoadManifestWithoutFileDetectsShardedLayout(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")

	manifest, err := NewStore(repoPath).LoadManifest(context.Background())
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if manifest.StreamLayout != domain.StreamLayoutSharded || manifest.HistoryMode != domain.HistoryModeAppend {
		t.Fatalf("expected sharded/append, got %s/%s", manifest.StreamLayout, manifest.HistoryMode)
	}
	if manifest.Version != domain.ManifestVersion {
		t.Fatalf("expected version %d, got %d", domain.ManifestVersion, manifest.Version)
	}
	if manifest.Name != filepath.Base(repoPath) {
		t.Fatalf("expected name %q, got %q", filepath.Base(repoPath), manifest.Name)
	}
}

// TestLoadManifestWithoutFileDetectsFlatAmend checks that without db.yaml
// ResolveManifest detects a flat, amend-mode repository from its documents,
// and reports the manifest as detected (ManifestSourceDetected). The defaults
// instead would make commands read sharded paths and write in the append
// mode on that repository.
func TestLoadManifestWithoutFileDetectsFlatAmend(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAmend, "users", "u1")

	manifest, source, err := testRuntime.ResolveManifest(context.Background(), repoPath, repoPath)
	if err != nil {
		t.Fatalf("ResolveManifest: %v", err)
	}
	if source != ManifestSourceDetected {
		t.Fatalf("expected source %q, got %q", ManifestSourceDetected, source)
	}
	if manifest.StreamLayout != domain.StreamLayoutFlat || manifest.HistoryMode != domain.HistoryModeAmend {
		t.Fatalf("expected flat/amend, got %s/%s", manifest.StreamLayout, manifest.HistoryMode)
	}
}

// TestLoadManifestWithoutFileOrDocumentsUsesCurrentDefaults checks that a
// repository with neither db.yaml nor documents gets the current defaults,
// reported as ManifestSourceDefault: there is nothing to detect, and what
// gets written from then on uses today's format.
func TestLoadManifestWithoutFileOrDocumentsUsesCurrentDefaults(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)

	manifest, source, err := testRuntime.ResolveManifest(context.Background(), repoPath, repoPath)
	if err != nil {
		t.Fatalf("ResolveManifest: %v", err)
	}
	if source != ManifestSourceDefault {
		t.Fatalf("expected source %q, got %q", ManifestSourceDefault, source)
	}
	if manifest.StreamLayout != domain.DefaultStreamLayout || manifest.HistoryMode != domain.DefaultHistoryMode {
		t.Fatalf("expected defaults %s/%s, got %s/%s", domain.DefaultStreamLayout, domain.DefaultHistoryMode, manifest.StreamLayout, manifest.HistoryMode)
	}
}

// Commands that do not need a repository (and errors reported by the command
// itself) must keep working when --repo is not a repository.
func TestLoadManifestOutsideRepositoryUsesDefaults(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, repoPath := range []string{dir, filepath.Join(dir, "missing")} {
		manifest, err := NewStore(repoPath).LoadManifest(context.Background())
		if err != nil {
			t.Fatalf("LoadManifest(%s): %v", repoPath, err)
		}
		if manifest.StreamLayout != domain.DefaultStreamLayout {
			t.Fatalf("expected default layout, got %s", manifest.StreamLayout)
		}
	}
}

// TestLoadManifestWithoutFileAmbiguousPointsToRepair checks that documents
// in both layouts and no db.yaml fail with domain.ErrFormatAmbiguous, with a
// message that points to `ledgerdb repair manifest`: guessing a layout would
// hide the documents of the other one.
func TestLoadManifestWithoutFileAmbiguousPointsToRepair(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend, "users", "u2")

	_, err := NewStore(repoPath).LoadManifest(context.Background())
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
	if !strings.Contains(err.Error(), "ledgerdb") || !strings.Contains(err.Error(), "repair manifest") {
		t.Fatalf("expected the error to point to `ledgerdb repair manifest`, got %v", err)
	}
}

// TestResolveManifestKeepsTheGivenPathApart checks the two paths
// ResolveManifest takes: db.yaml is read through the path as the user gave it
// and the advice of every error quotes that path, so the user reads back the
// --repo they typed (here "." in the repository); format detection opens the
// resolved path, which keys the handle, and an inferred manifest is named
// after the resolved path, not after ".".
func TestResolveManifestKeepsTheGivenPathApart(t *testing.T) {
	ctx := context.Background()
	repoPath := initFormatTestRepo(t)
	t.Chdir(repoPath)
	testRuntime.ForgetRepo(repoPath)

	manifest, source, err := testRuntime.ResolveManifest(ctx, repoPath, ".")
	want := domain.Manifest{Version: domain.ManifestVersion, Name: filepath.Base(repoPath), StreamLayout: domain.DefaultStreamLayout, HistoryMode: domain.DefaultHistoryMode}
	if err != nil || source != ManifestSourceDefault || !charSameManifest(manifest, want) {
		t.Fatalf("ResolveManifest without db.yaml = %+v from %q, %v; want %+v from %q", manifest, source, err, want, ManifestSourceDefault)
	}
	if !bundleTestHandleOpen(t, repoPath) || bundleTestHandleOpen(t, ".") {
		t.Fatal("detection must open the resolved path, not the given one")
	}

	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend, "orders", "o1")
	_, _, err = testRuntime.ResolveManifest(ctx, repoPath, ".")
	const ambiguous = "db.yaml is missing in . and stream format is ambiguous: collections disagree: flat/append (orders); sharded/append (users); " +
		"choose the format and write it with `ledgerdb --repo . repair manifest --layout <flat|sharded> --history-mode <append|amend> --force`"
	if !errors.Is(err, domain.ErrFormatAmbiguous) || err.Error() != ambiguous {
		t.Fatalf("ResolveManifest of an ambiguous repository: %v; want %q", err, ambiguous)
	}

	writeManifestTestFile(t, repoPath, "version: 2\nstream_layout: shardd\n")
	_, _, err = testRuntime.ResolveManifest(ctx, repoPath, ".")
	if err == nil || !strings.HasSuffix(err.Error(), " (fix db.yaml or rewrite it with `ledgerdb --repo . repair manifest`)") {
		t.Fatalf("ResolveManifest of a damaged db.yaml: %v; want the advice to quote --repo .", err)
	}
}

// db.yaml stays authoritative: detection only runs when it is missing.
func TestLoadManifestFileWinsOverDetection(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	writeManifestTestFile(t, repoPath, "version: 2\nname: x\nstream_layout: flat\nhistory_mode: append\n")

	manifest, source, err := testRuntime.ResolveManifest(context.Background(), repoPath, repoPath)
	if err != nil {
		t.Fatalf("ResolveManifest: %v", err)
	}
	if source != ManifestSourceFile || manifest.StreamLayout != domain.StreamLayoutFlat {
		t.Fatalf("expected db.yaml (flat) to win, got %s from %s", manifest.StreamLayout, source)
	}
}

// TestLoadManifestLegacyVersionOneFileStaysFlat checks that a version 1
// db.yaml without stream_layout means the flat layout, the only one version
// 1 had: today's default (sharded) would hide every document of such a
// repository.
func TestLoadManifestLegacyVersionOneFileStaysFlat(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	writeManifestTestFile(t, repoPath, "version: 1\nname: legacy\n")

	manifest, err := NewStore(repoPath).LoadManifest(context.Background())
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if manifest.StreamLayout != domain.StreamLayoutFlat {
		t.Fatalf("expected a v1 manifest without stream_layout to mean flat, got %s", manifest.StreamLayout)
	}
}

// TestLoadManifestCorruptFileFails checks that an invalid stream_layout in
// db.yaml fails the load with an error that names the field and points to
// `repair manifest`, rather than falling back to a layout that may not be
// the repository's.
func TestLoadManifestCorruptFileFails(t *testing.T) {
	t.Parallel()
	repoPath := initFormatTestRepo(t)
	writeManifestTestFile(t, repoPath, "version: 2\nstream_layout: shardd\n")

	_, err := NewStore(repoPath).LoadManifest(context.Background())
	if err == nil || !strings.Contains(err.Error(), "stream_layout") || !strings.Contains(err.Error(), "repair manifest") {
		t.Fatalf("expected a stream_layout parse error pointing to repair, got %v", err)
	}
}

// TestReadManifestFileRecoversValidFields checks the lenient read of a
// damaged db.yaml: ReadManifestFile keeps the fields that parse (name,
// history mode, migrations), leaves the invalid layout empty and returns one
// problem per invalid field (here the layout and created_at): `ledgerdb
// repair manifest` rebuilds a damaged file from what still reads. With an
// unreadable version an absent layout stays unknown rather than read as flat
// or as the default. A missing file is not an error, only Exists false.
func TestReadManifestFileRecoversValidFields(t *testing.T) {
	t.Parallel()
	repoPath := t.TempDir()
	writeManifestTestFile(t, repoPath, strings.Join([]string{
		"version: 2",
		"name: shop",
		"stream_layout: shardd",
		"history_mode: amend",
		"created_at: yesterday",
		"applied_migrations: 0001_a,0002_b",
		"",
	}, "\n"))

	file, err := ReadManifestFile(repoPath)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if !file.Exists || len(file.Problems) != 2 {
		t.Fatalf("expected an existing file with 2 problems, got %+v", file)
	}
	m := file.Manifest
	if m.Name != "shop" || m.StreamLayout != "" || m.HistoryMode != domain.HistoryModeAmend || len(m.AppliedMigrations) != 2 {
		t.Fatalf("unexpected recovered manifest: %+v", m)
	}

	writeManifestTestFile(t, repoPath, "version: two\nname: shop\nhistory_mode: append\n")
	unknownVersion, err := ReadManifestFile(repoPath)
	if err != nil {
		t.Fatalf("ReadManifestFile: %v", err)
	}
	if unknownVersion.Manifest.StreamLayout != "" || unknownVersion.Manifest.HistoryMode != domain.HistoryModeAppend || len(unknownVersion.Problems) != 1 {
		t.Fatalf("an absent layout must be unknown when the version is unreadable, got %+v", unknownVersion)
	}

	missing, err := ReadManifestFile(filepath.Join(repoPath, "nope"))
	if err != nil || missing.Exists {
		t.Fatalf("expected a missing file without error, got %+v, %v", missing, err)
	}
}

// TestWriteManifestFileCreateOnlyAndReplace checks the two modes of
// WriteManifestFile: without replace it refuses an existing db.yaml with an
// error wrapping os.ErrExist (a clone must not overwrite one), with replace
// it overwrites it; the result loads back, and no temporary file stays next
// to it.
func TestWriteManifestFileCreateOnlyAndReplace(t *testing.T) {
	t.Parallel()
	repoPath := t.TempDir()
	first := domain.Manifest{Version: 2, Name: "a", StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAppend}
	if err := WriteManifestFile(repoPath, first, false); err != nil {
		t.Fatalf("create: %v", err)
	}
	second := first
	second.StreamLayout = domain.StreamLayoutSharded
	if err := WriteManifestFile(repoPath, second, false); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist when db.yaml exists, got %v", err)
	}
	if err := WriteManifestFile(repoPath, second, true); err != nil {
		t.Fatalf("replace: %v", err)
	}
	manifest, err := NewStore(repoPath).LoadManifest(context.Background())
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if manifest.StreamLayout != domain.StreamLayoutSharded {
		t.Fatalf("expected replaced layout, got %s", manifest.StreamLayout)
	}
	entries, err := os.ReadDir(repoPath)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected only db.yaml (no temp files), got %d entries", len(entries))
	}
}

// writeManifestTestFile writes content as the db.yaml of repoPath (mode
// 0644), replacing any, with a plain write rather than WriteManifestFile, so
// that a test can put any bytes there. Fails the test with t.Fatalf when the
// write fails.
//
// Time: O(n) | Space: O(1), where n is len(content).
func writeManifestTestFile(t *testing.T, repoPath, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(repoPath, "db.yaml"), []byte(content), 0o644); err != nil {
		t.Fatalf("write db.yaml: %v", err)
	}
}

// TestManifestRepairSpeaksTheVocabularyOfTheRepair checks the port `ledgerdb
// repair manifest` reads and writes a repository through
// (repoapp.ManifestRepairStore), which the git adapter implements itself:
// the format of the documents as the repair names it, documents that
// disagree reported as Ambiguous with the text of the error instead of
// failing, db.yaml read leniently with the problems of its fields as their
// texts, in file order, and db.yaml replaced whole, a damaged one included.
// The composition root used to translate these; a field lost on the way
// would make the repair write another format than the documents have.
func TestManifestRepairSpeaksTheVocabularyOfTheRepair(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoPath := initFormatTestRepo(t)
	var _ repoapp.ManifestRepairStore = testRuntime.NewManifestRepair(repoPath)
	repair := testRuntime.NewManifestRepair(repoPath)

	// Nothing to sample, no db.yaml.
	if format, err := repair.DetectFormat(ctx); err != nil || format != (repoapp.DetectedFormat{}) {
		t.Fatalf("DetectFormat of an empty repository = %+v, %v; want the zero format", format, err)
	}
	if file, err := repair.ReadManifestFile(ctx); err != nil || file.Exists || len(file.Problems) != 0 {
		t.Fatalf("ReadManifestFile without db.yaml = %+v, %v; want a file that does not exist", file, err)
	}

	// One format: what DetectStreamFormat found, field by field.
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	sampled, err := testRuntime.DetectStreamFormat(ctx, repoPath)
	if err != nil || !sampled.Found {
		t.Fatalf("DetectStreamFormat = %+v, %v", sampled, err)
	}
	want := repoapp.DetectedFormat{Found: true, Layout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend, Ref: sampled.Ref, Collections: 1}
	if format, err := repair.DetectFormat(ctx); err != nil || format != want || format.Ref == "" {
		t.Fatalf("DetectFormat = %+v, %v; want %+v", format, err, want)
	}

	// A damaged db.yaml: the fields that read, and the problems as texts.
	writeManifestTestFile(t, repoPath, "version: 2\nname: kept\nstream_layout: shardd\nhistory_mode: sideways\napplied_migrations: 0001_a\n")
	raw, err := ReadManifestFile(repoPath)
	if err != nil || len(raw.Problems) != 2 {
		t.Fatalf("ReadManifestFile = %+v, %v; want two problems", raw, err)
	}
	file, err := repair.ReadManifestFile(ctx)
	if err != nil || !file.Exists || !charSameManifest(file.Manifest, raw.Manifest) {
		t.Fatalf("ReadManifestFile of the repair = %+v, %v; want the manifest %+v", file, err, raw.Manifest)
	}
	if len(file.Problems) != 2 || file.Problems[0] != raw.Problems[0].Error() || file.Problems[1] != raw.Problems[1].Error() ||
		!strings.HasPrefix(file.Problems[0], "parse manifest stream_layout: ") || !strings.HasPrefix(file.Problems[1], "parse manifest history_mode: ") {
		t.Fatalf("problems = %q; want the texts of %v, in file order", file.Problems, raw.Problems)
	}

	// The replacement is the whole file, and reads back without a problem.
	next := domain.Manifest{Version: domain.ManifestVersion, Name: "kept", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend, AppliedMigrations: []string{"0001_a"}}
	if err := repair.ReplaceManifest(ctx, next); err != nil {
		t.Fatalf("ReplaceManifest: %v", err)
	}
	if file, err := repair.ReadManifestFile(ctx); err != nil || !file.Exists || len(file.Problems) != 0 || !charSameManifest(file.Manifest, next) {
		t.Fatalf("db.yaml after ReplaceManifest = %+v, %v; want %+v", file, err, next)
	}

	// Documents that disagree are a finding, not a failure.
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend, "orders", "o1")
	_, detectErr := testRuntime.DetectStreamFormat(ctx, repoPath)
	if !errors.Is(detectErr, domain.ErrFormatAmbiguous) {
		t.Fatalf("DetectStreamFormat of mixed formats: %v; want ErrFormatAmbiguous", detectErr)
	}
	if format, err := repair.DetectFormat(ctx); err != nil || format != (repoapp.DetectedFormat{Ambiguous: true, Detail: detectErr.Error()}) {
		t.Fatalf("DetectFormat of mixed formats = %+v, %v; want Ambiguous with the detail %q", format, err, detectErr)
	}

	// A context that ended stops each of the three before it reads or writes.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := repair.DetectFormat(cancelled); err != context.Canceled {
		t.Errorf("DetectFormat under a cancelled context: %v; want context.Canceled itself", err)
	}
	if _, err := repair.ReadManifestFile(cancelled); err != context.Canceled {
		t.Errorf("ReadManifestFile under a cancelled context: %v; want context.Canceled itself", err)
	}
	if err := repair.ReplaceManifest(cancelled, domain.Manifest{Name: "never written"}); err != context.Canceled {
		t.Errorf("ReplaceManifest under a cancelled context: %v; want context.Canceled itself", err)
	}
	if file, err := repair.ReadManifestFile(ctx); err != nil || file.Manifest.Name != "kept" {
		t.Fatalf("a cancelled ReplaceManifest wrote db.yaml: %+v, %v", file, err)
	}

	// Outside a repository the adapter's error passes as it is.
	outside := testRuntime.NewManifestRepair(t.TempDir())
	if _, err := outside.DetectFormat(ctx); !errors.Is(err, git.ErrRepositoryNotExists) {
		t.Fatalf("DetectFormat outside a repository: %v; want git.ErrRepositoryNotExists", err)
	}
}
