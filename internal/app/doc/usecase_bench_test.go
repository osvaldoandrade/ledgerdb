package doc

import (
	"context"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// benchStore is a store that answers every read from its fields and keeps
// nothing: the head of every stream is head, the state entry of every
// document is state, and a write is acknowledged and dropped. Its walk
// visits nothing. It allocates nothing, so a benchmark over it counts the
// allocations of the use case alone.
//
// Concurrency: read-only once built.
type benchStore struct {
	head   string
	state  chain.TxBlob // the state entry
	stream chain.TxBlob // the transaction the stream's HEAD names
}

// LoadStreamHead returns the fixed head.
func (s *benchStore) LoadStreamHead(context.Context, string) (string, int64, error) {
	return s.head, 0, nil
}

// LoadHeadTx returns the state entry for a path under state/, the stream's
// head transaction otherwise.
func (s *benchStore) LoadHeadTx(_ context.Context, streamPath string) (chain.TxBlob, error) {
	if strings.HasPrefix(streamPath, domain.StateRoot+"/") {
		return s.state, nil
	}
	return s.stream, nil
}

// LoadStreamTxs returns no transaction file.
func (s *benchStore) LoadStreamTxs(context.Context, string) ([]chain.TxBlob, error) { return nil, nil }

// WalkStreamTxs visits nothing.
func (s *benchStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return nil
}

// PutTx acknowledges the write with its own hash and id and keeps nothing.
func (s *benchStore) PutTx(_ context.Context, write chain.TxWrite) (chain.PutResult, error) {
	return chain.PutResult{CommitHash: "c", TxHash: write.TxHash, TxID: write.Tx.TxID}, nil
}

// BenchmarkUseCases measures the document use cases themselves, without a
// repository: a get answered by the state entry, a put, a patch and a
// delete, in the history modes that change what a write builds, over a
// store that answers from memory and drops what it is given (benchStore),
// with the production codecs and a fixed clock and id. What is timed is
// what the use case adds to a store call: the checks of its arguments, the
// canonical JSON, the patch, the encoding and the hashes; the allocations
// are exact, so a change of one of them shows here when the benchmarks of
// ./bench, which write to a git repository, bury it in their noise.
func BenchmarkUseCases(b *testing.B) {
	ctx := context.Background()
	seedTx := domain.Transaction{TxID: "01HSEED", Timestamp: 1, Collection: "users", DocID: "u1", Op: domain.TxOpPut,
		Snapshot: []byte(`{"n":0,"title":"benchmark document","tags":["a","b","c"]}`)}
	seed, err := realEncoder.Encode(seedTx)
	if err != nil {
		b.Fatalf("encode: %v", err)
	}
	store := &benchStore{head: domain.TxHash(seed), state: chain.TxBlob{Bytes: seed}, stream: chain.TxBlob{Bytes: seed}}
	ports := stores{Read: store, Write: store}
	doc := []byte(`{"title":"benchmark document","n":1,"tags":["a","b","c"]}`)
	patch := []byte(`[{"op":"replace","path":"/n","value":1}]`)

	b.Run("get", func(b *testing.B) {
		service := NewGetService("repo", getPorts(ports.Read, charPatchCodecs()), domain.StreamLayoutSharded)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := service.Get(ctx, "users", "u1"); err != nil {
				b.Fatalf("Get: %v", err)
			}
		}
	})
	for _, mode := range []domain.HistoryMode{domain.HistoryModeAppend, domain.HistoryModeAmend} {
		b.Run("put/"+string(mode), func(b *testing.B) {
			service := NewPutService("repo", putPorts(ports.Write, charPutCodecs()), domain.StreamLayoutSharded, mode, Options{})
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := service.Put(ctx, "users", "u1", doc); err != nil {
					b.Fatalf("Put: %v", err)
				}
			}
		})
		b.Run("patch/"+string(mode), func(b *testing.B) {
			service := NewPatchService("repo", patchPorts(ports.Read, ports.Write, charPatchCodecs()), domain.StreamLayoutSharded, mode, Options{})
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := service.Patch(ctx, "users", "u1", patch); err != nil {
					b.Fatalf("Patch: %v", err)
				}
			}
		})
	}
	b.Run("delete", func(b *testing.B) {
		service := NewDeleteService("repo", deletePorts(ports.Read, ports.Write, charDeleteCodecs()), domain.StreamLayoutSharded, domain.HistoryModeAppend)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := service.Delete(ctx, "users", "u1"); err != nil {
				b.Fatalf("Delete: %v", err)
			}
		}
	})
}
