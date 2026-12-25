package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func TestParseManifestWithoutAppliedMigrationsStaysBackwardCompat(t *testing.T) {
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

func TestRenderManifestOmitsEmptyAppliedMigrations(t *testing.T) {
	manifest := domain.Manifest{Version: 2, Name: "test", StreamLayout: domain.DefaultStreamLayout, HistoryMode: domain.DefaultHistoryMode}
	rendered := renderManifest(manifest)
	if strings.Contains(rendered, "applied_migrations") {
		t.Fatalf("did not expect applied_migrations key, got: %s", rendered)
	}
}

func TestManifestAppliedMigrationsRoundTrip(t *testing.T) {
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

// Reproduces B2: a repository whose db.yaml is missing (db.yaml lives outside
// git, so every `git clone` loses it) used to be read as the legacy flat
// layout, hiding every document of a sharded repository.
func TestLoadManifestWithoutFileDetectsShardedLayout(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")

	manifest, err := testRuntime.LoadManifest(repoPath)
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

func TestLoadManifestWithoutFileDetectsFlatAmend(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAmend, "users", "u1")

	manifest, source, err := testRuntime.ResolveManifest(context.Background(), repoPath)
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

func TestLoadManifestWithoutFileOrDocumentsUsesCurrentDefaults(t *testing.T) {
	repoPath := initFormatTestRepo(t)

	manifest, source, err := testRuntime.ResolveManifest(context.Background(), repoPath)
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
	dir := t.TempDir()
	for _, repoPath := range []string{dir, filepath.Join(dir, "missing")} {
		manifest, err := testRuntime.LoadManifest(repoPath)
		if err != nil {
			t.Fatalf("LoadManifest(%s): %v", repoPath, err)
		}
		if manifest.StreamLayout != domain.DefaultStreamLayout {
			t.Fatalf("expected default layout, got %s", manifest.StreamLayout)
		}
	}
}

func TestLoadManifestWithoutFileAmbiguousPointsToRepair(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	putFormatTestDoc(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend, "users", "u2")

	_, err := testRuntime.LoadManifest(repoPath)
	if !errors.Is(err, domain.ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
	if !strings.Contains(err.Error(), "ledgerdb") || !strings.Contains(err.Error(), "repair manifest") {
		t.Fatalf("expected the error to point to `ledgerdb repair manifest`, got %v", err)
	}
}

// db.yaml stays authoritative: detection only runs when it is missing.
func TestLoadManifestFileWinsOverDetection(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	putFormatTestDoc(t, repoPath, domain.StreamLayoutSharded, domain.HistoryModeAppend, "users", "u1")
	writeManifestTestFile(t, repoPath, "version: 2\nname: x\nstream_layout: flat\nhistory_mode: append\n")

	manifest, source, err := testRuntime.ResolveManifest(context.Background(), repoPath)
	if err != nil {
		t.Fatalf("ResolveManifest: %v", err)
	}
	if source != ManifestSourceFile || manifest.StreamLayout != domain.StreamLayoutFlat {
		t.Fatalf("expected db.yaml (flat) to win, got %s from %s", manifest.StreamLayout, source)
	}
}

func TestLoadManifestLegacyVersionOneFileStaysFlat(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	writeManifestTestFile(t, repoPath, "version: 1\nname: legacy\n")

	manifest, err := testRuntime.LoadManifest(repoPath)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if manifest.StreamLayout != domain.StreamLayoutFlat {
		t.Fatalf("expected a v1 manifest without stream_layout to mean flat, got %s", manifest.StreamLayout)
	}
}

func TestLoadManifestCorruptFileFails(t *testing.T) {
	repoPath := initFormatTestRepo(t)
	writeManifestTestFile(t, repoPath, "version: 2\nstream_layout: shardd\n")

	_, err := testRuntime.LoadManifest(repoPath)
	if err == nil || !strings.Contains(err.Error(), "stream_layout") || !strings.Contains(err.Error(), "repair manifest") {
		t.Fatalf("expected a stream_layout parse error pointing to repair, got %v", err)
	}
}

func TestReadManifestFileRecoversValidFields(t *testing.T) {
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

func TestWriteManifestFileCreateOnlyAndReplace(t *testing.T) {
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
	manifest, err := testRuntime.LoadManifest(repoPath)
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

func writeManifestTestFile(t *testing.T, repoPath, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(repoPath, "db.yaml"), []byte(content), 0o644); err != nil {
		t.Fatalf("write db.yaml: %v", err)
	}
}
