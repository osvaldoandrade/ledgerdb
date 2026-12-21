package ledgerdbsdk

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Reproduces B2 through the SDK: without db.yaml (a plain git clone) the SDK
// used to fall back to the flat layout and could not find documents of a
// sharded repository.
func TestNewWithoutManifestDetectsShardedLayout(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")
	removeFormatTestManifest(t, repoPath)

	client := newFormatTestClient(t, offlineTestConfig(repoPath))
	if client.layout != domain.StreamLayoutSharded || client.historyMode != domain.HistoryModeAppend {
		t.Fatalf("expected sharded/append, got %s/%s", client.layout, client.historyMode)
	}
	doc, err := client.Get(context.Background(), "users", "u1")
	if err != nil {
		t.Fatalf("Get without db.yaml: %v", err)
	}
	if string(doc.Payload) != `{"id":"u1"}` {
		t.Fatalf("unexpected payload %s", doc.Payload)
	}
}

func TestNewWithoutManifestDetectsFlatAmend(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")
	removeFormatTestManifest(t, repoPath)

	client := newFormatTestClient(t, offlineTestConfig(repoPath))
	if client.layout != domain.StreamLayoutFlat || client.historyMode != domain.HistoryModeAmend {
		t.Fatalf("expected flat/amend, got %s/%s", client.layout, client.historyMode)
	}
}

func TestNewRejectsConfigContradictingDetectedFormat(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")
	removeFormatTestManifest(t, repoPath)

	cfg := offlineTestConfig(repoPath)
	cfg.StreamLayout = StreamLayoutFlat
	if _, err := New(cfg); !errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("expected ErrManifestMismatch for layout, got %v", err)
	}

	cfg = offlineTestConfig(repoPath)
	cfg.HistoryMode = HistoryModeAmend
	if _, err := New(cfg); !errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("expected ErrManifestMismatch for history mode, got %v", err)
	}

	cfg = offlineTestConfig(repoPath)
	cfg.StreamLayout = StreamLayoutSharded
	cfg.HistoryMode = HistoryModeAppend
	client := newFormatTestClient(t, cfg)
	if client.layout != domain.StreamLayoutSharded {
		t.Fatalf("expected matching config to be accepted, got %s", client.layout)
	}
}

// With nothing to detect (no db.yaml, no documents) explicit config decides,
// as before.
func TestNewWithoutManifestOrDocumentsUsesExplicitConfig(t *testing.T) {
	repoPath := newFormatTestRepo(t, "", "")

	cfg := offlineTestConfig(repoPath)
	cfg.StreamLayout = StreamLayoutFlat
	cfg.HistoryMode = HistoryModeAmend
	client := newFormatTestClient(t, cfg)
	if client.layout != domain.StreamLayoutFlat || client.historyMode != domain.HistoryModeAmend {
		t.Fatalf("expected explicit flat/amend, got %s/%s", client.layout, client.historyMode)
	}

	defaults := newFormatTestClient(t, offlineTestConfig(repoPath))
	if defaults.layout != domain.DefaultStreamLayout || defaults.historyMode != domain.DefaultHistoryMode {
		t.Fatalf("expected defaults, got %s/%s", defaults.layout, defaults.historyMode)
	}
}

func TestNewWithManifestStillRejectsMismatch(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	cfg := offlineTestConfig(repoPath)
	cfg.StreamLayout = StreamLayoutSharded
	if _, err := New(cfg); !errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("expected ErrManifestMismatch, got %v", err)
	}
}

func TestNewWithoutManifestAmbiguousFormatFails(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")
	writeFormatTestManifest(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "orders", "o1")
	removeFormatTestManifest(t, repoPath)

	cfg := offlineTestConfig(repoPath)
	cfg.StreamLayout = StreamLayoutSharded
	cfg.HistoryMode = HistoryModeAppend
	if _, err := New(cfg); !errors.Is(err, ErrFormatAmbiguous) {
		t.Fatalf("expected ErrFormatAmbiguous, got %v", err)
	}
}
