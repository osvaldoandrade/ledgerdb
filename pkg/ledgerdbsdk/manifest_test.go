package ledgerdbsdk

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// TestNewWithoutManifestDetectsShardedLayout reproduces through the SDK the
// bug fixed in #129 (missing db.yaml): without db.yaml (a plain git clone)
// the SDK used to fall back to the flat layout and could not find documents
// of a sharded repository. New must detect sharded/append from the
// documents, and Get must find them.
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

// TestNewWithoutManifestDetectsFlatAmend checks detection for the other
// format: a flat repository written in amend mode, without db.yaml, opens
// as flat/amend rather than with the defaults of a new repository
// (sharded/append), with which its writes would land where its readers do
// not look.
func TestNewWithoutManifestDetectsFlatAmend(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")
	removeFormatTestManifest(t, repoPath)

	client := newFormatTestClient(t, offlineTestConfig(repoPath))
	if client.layout != domain.StreamLayoutFlat || client.historyMode != domain.HistoryModeAmend {
		t.Fatalf("expected flat/amend, got %s/%s", client.layout, client.historyMode)
	}
}

// TestNewRejectsConfigContradictingDetectedFormat checks that a format
// detected from the documents binds the client like db.yaml does: a
// configured layout or history mode that contradicts it fails New with
// ErrManifestMismatch, and one that agrees is accepted.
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

// TestNewWithoutManifestOrDocumentsUsesExplicitConfig checks that with
// nothing to detect (no db.yaml, no documents) the configured format
// decides, as it did before detection existed, and that an empty one takes
// the defaults of a new repository.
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

// TestNewWithManifestStillRejectsMismatch checks that detection did not
// weaken the check against db.yaml: a configured layout that contradicts the
// manifest of a repository without documents still fails New with
// ErrManifestMismatch.
func TestNewWithManifestStillRejectsMismatch(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	cfg := offlineTestConfig(repoPath)
	cfg.StreamLayout = StreamLayoutSharded
	if _, err := New(cfg); !errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("expected ErrManifestMismatch, got %v", err)
	}
}

// TestNewWithoutManifestAmbiguousFormatFails checks that New refuses a
// repository without db.yaml whose collections disagree on the format, with
// ErrFormatAmbiguous, even when the config names one of the two formats:
// opening it with either would hide the documents of the other.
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
