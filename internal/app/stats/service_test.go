package stats

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// fakeStatsStore is a StatsStore with scripted answers; it records nothing.
// Only LoadStatus can fail (statusErr): the other failures of the store are
// pinned by charStatsStore of the characterization tests, which can fail any
// call. These tests check the figures of a result, so unlike charStatsStore
// it keeps no log of the calls behind them. No call changes it, so calls may
// run at once. Like the git adapter's, it stands for a store bound to the
// repository of the service, so no call names one; the services of this
// file are bound to ".", which they never read.
type fakeStatsStore struct {
	status    domain.RepoStatus
	statusErr error
	streams   []string
	streamTxs map[string][]chain.TxBlob
	objects   CountObjects
	diskBytes int64
	ahead     int
	behind    int
}

// LoadStatus returns the scripted status and its error.
func (f *fakeStatsStore) LoadStatus(ctx context.Context) (domain.RepoStatus, error) {
	return f.status, f.statusErr
}

// ListDocStreams returns the scripted streams.
func (f *fakeStatsStore) ListDocStreams(ctx context.Context) ([]string, error) {
	return f.streams, nil
}

// LoadStreamTxs returns the scripted tx files of streamPath.
func (f *fakeStatsStore) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	return f.streamTxs[streamPath], nil
}

// CountObjects returns the scripted object counts.
func (f *fakeStatsStore) CountObjects(ctx context.Context) (CountObjects, error) {
	return f.objects, nil
}

// RepoDiskBytes returns the scripted disk size.
func (f *fakeStatsStore) RepoDiskBytes(ctx context.Context) (int64, error) {
	return f.diskBytes, nil
}

// AheadBehind returns the scripted distance between the branches.
func (f *fakeStatsStore) AheadBehind(ctx context.Context, localRef, remoteRef string) (int, int, error) {
	return f.ahead, f.behind, nil
}

// fakeDecoder decodes a tx file by looking its bytes up in a table and
// fails on anything else.
type fakeDecoder struct {
	txByBytes map[string]domain.Transaction
}

// Decode returns the transaction the table holds for data.
func (f fakeDecoder) Decode(data []byte) (domain.Transaction, error) {
	if tx, ok := f.txByBytes[string(data)]; ok {
		return tx, nil
	}
	return domain.Transaction{}, errors.New("unknown blob")
}

// TestStatsAggregatesCollections checks the figures of two collections, their
// order by name, and that the manifest and the branch distance pass through.
func TestStatsAggregatesCollections(t *testing.T) {
	store := &fakeStatsStore{
		status: domain.RepoStatus{
			HasManifest: true,
			HasHead:     true,
			HeadHash:    "abc",
			Manifest: domain.Manifest{
				Version:      2,
				Name:         "ledger",
				StreamLayout: domain.StreamLayoutSharded,
				HistoryMode:  domain.HistoryModeAppend,
			},
		},
		streams: []string{
			"documents/users/aa/bb/DOC_x",
			"documents/users/cc/dd/DOC_y",
			"documents/items/ee/ff/DOC_z",
		},
		streamTxs: map[string][]chain.TxBlob{
			"documents/users/aa/bb/DOC_x": {
				{Bytes: []byte("u1a")},
				{Bytes: []byte("u1b")},
			},
			"documents/users/cc/dd/DOC_y": {
				{Bytes: []byte("u2a")},
			},
			"documents/items/ee/ff/DOC_z": {
				{Bytes: []byte("i1a")},
			},
		},
		diskBytes: 4096,
		objects:   CountObjects{LooseObjects: 12, PackCount: 1},
		ahead:     2,
		behind:    1,
	}

	decoder := fakeDecoder{
		txByBytes: map[string]domain.Transaction{
			"u1a": {Timestamp: 10, Collection: "users", DocID: "x", Op: domain.TxOpPut},
			"u1b": {Timestamp: 30, Collection: "users", DocID: "x", Op: domain.TxOpPatch},
			"u2a": {Timestamp: 20, Collection: "users", DocID: "y", Op: domain.TxOpPut},
			"i1a": {Timestamp: 5, Collection: "items", DocID: "z", Op: domain.TxOpPut},
		},
	}

	svc := NewService(".", store, chain.Codecs{Decoder: decoder})
	result, err := svc.Stats(context.Background(), Options{})
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}

	if len(result.Collections) != 2 {
		t.Fatalf("expected 2 collections, got %d", len(result.Collections))
	}
	if result.Collections[0].Name != "items" {
		t.Fatalf("expected first collection items (sorted), got %s", result.Collections[0].Name)
	}
	users := result.Collections[1]
	if users.Name != "users" || users.DocCount != 2 {
		t.Fatalf("unexpected users stat: %+v", users)
	}
	if users.MaxChainDepth != 2 {
		t.Fatalf("expected max chain depth 2, got %d", users.MaxChainDepth)
	}
	if users.AvgChainDepth != 1.5 {
		t.Fatalf("expected avg chain depth 1.5, got %v", users.AvgChainDepth)
	}
	if users.LastTimestamp != 30 {
		t.Fatalf("expected last timestamp 30, got %d", users.LastTimestamp)
	}
	if result.Ahead != 2 || result.Behind != 1 {
		t.Fatalf("expected ahead=2 behind=1, got %d/%d", result.Ahead, result.Behind)
	}
	if !result.HasManifest || result.Manifest.Name != "ledger" {
		t.Fatalf("expected manifest passed through")
	}
}

// TestStatsCollectionFilter checks that the collection option keeps one
// collection.
func TestStatsCollectionFilter(t *testing.T) {
	store := &fakeStatsStore{
		streams: []string{
			"documents/users/aa/DOC_x",
			"documents/items/bb/DOC_y",
		},
		streamTxs: map[string][]chain.TxBlob{
			"documents/users/aa/DOC_x": {{Bytes: []byte("u")}},
			"documents/items/bb/DOC_y": {{Bytes: []byte("i")}},
		},
	}
	decoder := fakeDecoder{
		txByBytes: map[string]domain.Transaction{
			"u": {Timestamp: 1, Collection: "users", DocID: "x", Op: domain.TxOpPut},
			"i": {Timestamp: 2, Collection: "items", DocID: "y", Op: domain.TxOpPut},
		},
	}
	svc := NewService(".", store, chain.Codecs{Decoder: decoder})
	result, err := svc.Stats(context.Background(), Options{Collection: "users"})
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if len(result.Collections) != 1 || result.Collections[0].Name != "users" {
		t.Fatalf("filter did not restrict result: %+v", result.Collections)
	}
}

// TestStatsPropagatesStatusError checks that a status the store cannot load
// ends Stats with that error.
func TestStatsPropagatesStatusError(t *testing.T) {
	wantErr := errors.New("boom")
	store := &fakeStatsStore{statusErr: wantErr}
	svc := NewService(".", store, chain.Codecs{Decoder: fakeDecoder{}})
	_, err := svc.Stats(context.Background(), Options{})
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected wantErr, got %v", err)
	}
}
