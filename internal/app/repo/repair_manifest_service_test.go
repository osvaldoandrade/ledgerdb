package repo

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type fakeManifestRepairStore struct {
	detected  DetectedFormat
	detectErr error
	file      ManifestFile
	readErr   error
	writeErr  error
	written   *domain.Manifest
}

func (f *fakeManifestRepairStore) DetectFormat(context.Context, string) (DetectedFormat, error) {
	return f.detected, f.detectErr
}

func (f *fakeManifestRepairStore) ReadManifestFile(context.Context, string) (ManifestFile, error) {
	return f.file, f.readErr
}

func (f *fakeManifestRepairStore) ReplaceManifest(_ context.Context, _ string, manifest domain.Manifest) error {
	if f.writeErr != nil {
		return f.writeErr
	}
	f.written = &manifest
	return nil
}

func detectedAs(layout domain.StreamLayout, mode domain.HistoryMode) DetectedFormat {
	return DetectedFormat{Found: true, Layout: layout, HistoryMode: mode, Ref: "refs/heads/main", Collections: 1}
}

var ambiguous = DetectedFormat{Ambiguous: true, Detail: "collections disagree: flat/append (a); sharded/append (b)"}

func existingFile(layout domain.StreamLayout, mode domain.HistoryMode) ManifestFile {
	return ManifestFile{Exists: true, Manifest: domain.Manifest{
		Version:           2,
		Name:              "shop",
		CreatedAt:         time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC),
		StreamLayout:      layout,
		HistoryMode:       mode,
		AppliedMigrations: []string{"0001_init"},
	}}
}

func repair(t *testing.T, store *fakeManifestRepairStore, opts RepairManifestOptions) (RepairManifestResult, error) {
	t.Helper()
	return NewRepairManifestService(store).Repair(context.Background(), "/tmp/ledger-repo", opts)
}

func TestRepairCreatesManifestFromDetection(t *testing.T) {
	store := &fakeManifestRepairStore{detected: detectedAs(domain.StreamLayoutSharded, domain.HistoryModeAppend)}
	result, err := repair(t, store, RepairManifestOptions{})
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if result.Action != RepairCreated || store.written == nil {
		t.Fatalf("expected db.yaml to be created, got %s", result.Action)
	}
	got := *store.written
	if got.StreamLayout != domain.StreamLayoutSharded || got.HistoryMode != domain.HistoryModeAppend ||
		got.Version != domain.ManifestVersion || got.Name != filepath.Base("/tmp/ledger-repo") {
		t.Fatalf("unexpected manifest %+v", got)
	}
	if len(result.Warnings) != 0 || result.Previous != nil {
		t.Fatalf("expected no warnings/previous, got %+v", result)
	}
}

func TestRepairWithoutDocumentsUsesFlagsOrDefaults(t *testing.T) {
	store := &fakeManifestRepairStore{}
	if _, err := repair(t, store, RepairManifestOptions{}); err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if store.written.StreamLayout != domain.DefaultStreamLayout || store.written.HistoryMode != domain.DefaultHistoryMode {
		t.Fatalf("expected defaults, got %+v", store.written)
	}

	store = &fakeManifestRepairStore{}
	if _, err := repair(t, store, RepairManifestOptions{StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend}); err != nil {
		t.Fatalf("Repair with flags: %v", err)
	}
	if store.written.StreamLayout != domain.StreamLayoutFlat || store.written.HistoryMode != domain.HistoryModeAmend {
		t.Fatalf("expected flat/amend, got %+v", store.written)
	}
}

func TestRepairRefusesToContradictDetectedDocuments(t *testing.T) {
	store := &fakeManifestRepairStore{detected: detectedAs(domain.StreamLayoutSharded, domain.HistoryModeAppend)}
	_, err := repair(t, store, RepairManifestOptions{StreamLayout: domain.StreamLayoutFlat})
	if !errors.Is(err, ErrRepairNeedsForce) || store.written != nil {
		t.Fatalf("expected ErrRepairNeedsForce and no write, got %v (written=%v)", err, store.written)
	}
	if !strings.Contains(err.Error(), "documents") {
		t.Fatalf("expected the error to name the contradiction, got %v", err)
	}

	result, err := repair(t, store, RepairManifestOptions{StreamLayout: domain.StreamLayoutFlat, Force: true})
	if err != nil {
		t.Fatalf("forced Repair: %v", err)
	}
	if store.written.StreamLayout != domain.StreamLayoutFlat || len(result.Warnings) == 0 {
		t.Fatalf("expected a forced flat manifest with a warning, got %+v / %v", store.written, result.Warnings)
	}
}

func TestRepairAmbiguousDocumentsRequireExplicitFormatAndForce(t *testing.T) {
	store := &fakeManifestRepairStore{detected: ambiguous}
	_, err := repair(t, store, RepairManifestOptions{Force: true})
	if !errors.Is(err, ErrRepairNeedsFormat) || !strings.Contains(err.Error(), "stream layout and history mode") {
		t.Fatalf("expected ErrRepairNeedsFormat for both fields, got %v", err)
	}
	_, err = repair(t, store, RepairManifestOptions{StreamLayout: domain.StreamLayoutSharded, Force: true})
	if !errors.Is(err, ErrRepairNeedsFormat) || strings.Contains(err.Error(), "stream layout") {
		t.Fatalf("expected ErrRepairNeedsFormat for the history mode only, got %v", err)
	}

	explicit := RepairManifestOptions{StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}
	if _, err := repair(t, store, explicit); !errors.Is(err, ErrRepairNeedsForce) {
		t.Fatalf("expected ErrRepairNeedsForce without --force, got %v", err)
	}
	if store.written != nil {
		t.Fatal("nothing must be written before forcing")
	}
	explicit.Force = true
	result, err := repair(t, store, explicit)
	if err != nil {
		t.Fatalf("forced Repair: %v", err)
	}
	if result.Action != RepairCreated || store.written.StreamLayout != domain.StreamLayoutSharded {
		t.Fatalf("expected sharded db.yaml, got %+v", store.written)
	}
}

func TestRepairLeavesMatchingManifestUnchanged(t *testing.T) {
	store := &fakeManifestRepairStore{
		detected: detectedAs(domain.StreamLayoutFlat, domain.HistoryModeAmend),
		file:     existingFile(domain.StreamLayoutFlat, domain.HistoryModeAmend),
	}
	result, err := repair(t, store, RepairManifestOptions{})
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if result.Action != RepairUnchanged || store.written != nil || result.Manifest.Name != "shop" {
		t.Fatalf("expected no change, got %+v", result)
	}
}

func TestRepairOverwritesWrongManifestOnlyWhenForced(t *testing.T) {
	store := &fakeManifestRepairStore{
		detected: detectedAs(domain.StreamLayoutSharded, domain.HistoryModeAppend),
		file:     existingFile(domain.StreamLayoutFlat, domain.HistoryModeAppend),
	}
	_, err := repair(t, store, RepairManifestOptions{})
	if !errors.Is(err, ErrRepairNeedsForce) || !strings.Contains(err.Error(), "db.yaml") {
		t.Fatalf("expected ErrRepairNeedsForce naming db.yaml, got %v", err)
	}

	result, err := repair(t, store, RepairManifestOptions{Force: true})
	if err != nil {
		t.Fatalf("forced Repair: %v", err)
	}
	got := *store.written
	if result.Action != RepairUpdated || got.StreamLayout != domain.StreamLayoutSharded {
		t.Fatalf("expected db.yaml updated to sharded, got %s %+v", result.Action, got)
	}
	if got.Name != "shop" || got.CreatedAt.IsZero() || len(got.AppliedMigrations) != 1 {
		t.Fatalf("expected name, created_at and applied migrations to be kept, got %+v", got)
	}
	if result.Previous == nil || result.Previous.StreamLayout != domain.StreamLayoutFlat {
		t.Fatalf("expected the previous manifest in the result, got %+v", result.Previous)
	}
}

func TestRepairRewritesDamagedManifestKeepingValidFields(t *testing.T) {
	damaged := existingFile("", domain.HistoryModeAppend)
	damaged.Problems = []string{"parse manifest stream_layout: invalid stream layout: shardd"}
	store := &fakeManifestRepairStore{detected: detectedAs(domain.StreamLayoutSharded, domain.HistoryModeAppend), file: damaged}

	result, err := repair(t, store, RepairManifestOptions{})
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	got := *store.written
	if result.Action != RepairUpdated || got.StreamLayout != domain.StreamLayoutSharded || len(got.AppliedMigrations) != 1 {
		t.Fatalf("unexpected repair of a damaged db.yaml: %s %+v", result.Action, got)
	}
	if len(result.Warnings) != 1 || !strings.Contains(result.Warnings[0], "stream_layout") {
		t.Fatalf("expected a warning about the dropped field, got %v", result.Warnings)
	}
}

func TestRepairKeepsManifestWhenDocumentsAreAmbiguous(t *testing.T) {
	store := &fakeManifestRepairStore{detected: ambiguous, file: existingFile(domain.StreamLayoutSharded, domain.HistoryModeAppend)}
	result, err := repair(t, store, RepairManifestOptions{})
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if result.Action != RepairUnchanged || store.written != nil || len(result.Warnings) == 0 {
		t.Fatalf("expected unchanged with a warning, got %+v", result)
	}
}

func TestRepairLegacyVersionOneManifest(t *testing.T) {
	legacy := ManifestFile{Exists: true, Manifest: domain.Manifest{Version: 1, Name: "old"}.WithDefaults()}
	store := &fakeManifestRepairStore{detected: detectedAs(domain.StreamLayoutFlat, domain.HistoryModeAppend), file: legacy}
	result, err := repair(t, store, RepairManifestOptions{})
	if err != nil || result.Action != RepairUnchanged {
		t.Fatalf("expected a v1 flat manifest over flat documents to stay unchanged, got %s, %v", result.Action, err)
	}

	store.detected = detectedAs(domain.StreamLayoutSharded, domain.HistoryModeAppend)
	if _, err := repair(t, store, RepairManifestOptions{Force: true}); err != nil {
		t.Fatalf("forced Repair: %v", err)
	}
	if store.written.Version != domain.ManifestVersion || store.written.Name != "old" {
		t.Fatalf("expected the rewrite to bump the version and keep the name, got %+v", store.written)
	}
}

func TestRepairPropagatesStoreErrors(t *testing.T) {
	boom := errors.New("boom")
	cases := map[string]*fakeManifestRepairStore{
		"detect": {detectErr: boom},
		"read":   {readErr: boom},
		"write":  {writeErr: boom},
	}
	for name, store := range cases {
		if _, err := repair(t, store, RepairManifestOptions{}); !errors.Is(err, boom) {
			t.Errorf("%s: expected boom, got %v", name, err)
		}
	}
}

func TestRepairValidatesInput(t *testing.T) {
	store := &fakeManifestRepairStore{}
	if _, err := NewRepairManifestService(store).Repair(context.Background(), " ", RepairManifestOptions{}); err == nil {
		t.Fatal("expected an error for an empty path")
	}
	if _, err := repair(t, store, RepairManifestOptions{StreamLayout: "diagonal"}); err == nil {
		t.Fatal("expected an error for an invalid layout")
	}
	if _, err := repair(t, store, RepairManifestOptions{HistoryMode: "rewrite"}); err == nil {
		t.Fatal("expected an error for an invalid history mode")
	}
	if store.written != nil {
		t.Fatal("nothing must be written for invalid input")
	}
}
