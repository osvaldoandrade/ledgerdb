package doc

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// What the tests of this package add to the stream store in memory they
// read and write through (internal/testutil/memstore: the store, its
// streams and the writer of real transactions): a view of it whose walk
// sees nothing, the production codecs, and the clock and the ids of the
// services under test.

// plainStore is a ReadStore over a memstore.Store whose walk visits nothing,
// so that every read takes the full-load path: the walk links no chain, and
// the services then read the stream through LoadStreamHead and
// LoadStreamTxs, as they did over a store that could not walk before
// ReadStore required the walk. The tests read through it and through the
// store under it to show that the full path and the lazy one give the same
// answers.
type plainStore struct{ m *memstore.Store }

// LoadStreamHead is the store's LoadStreamHead.
func (p plainStore) LoadStreamHead(ctx context.Context, stream string) (string, int64, error) {
	return p.m.LoadStreamHead(ctx, stream)
}

// LoadHeadTx is the store's LoadHeadTx.
func (p plainStore) LoadHeadTx(ctx context.Context, stream string) (chain.TxBlob, error) {
	return p.m.LoadHeadTx(ctx, stream)
}

// LoadStreamTxs is the store's LoadStreamTxs, so it counts a full load.
func (p plainStore) LoadStreamTxs(ctx context.Context, stream string) ([]chain.TxBlob, error) {
	return p.m.LoadStreamTxs(ctx, stream)
}

// WalkStreamTxs visits nothing and returns nil, whatever the stream, so the
// walk never links a chain and the reads fall back to the full load. It
// does not count as a walk visit.
func (plainStore) WalkStreamTxs(context.Context, string, chain.WalkOptions, func(chain.TxBlob) (bool, error)) error {
	return nil
}

// The production codecs the services under test run with. They are empty
// structs without state, shared on purpose so that every test and
// BenchmarkGetFallback encode and patch exactly as a release does;
// nothing writes these variables.
var (
	realDecoder = txv3.Decoder{}
	realEncoder = txv3.Encoder{}
	realPatcher = jsonpatch.Patcher{}
	realCanon   = canonicaljson.Canonicalizer{}
)

// hashOf returns the content hash of blob, the bytes of a fake transaction
// file: the tests that decode by name (fakes.MapDecoder) link their chains
// with the hashes a release computes.
func hashOf(blob string) string { return domain.TxHash([]byte(blob)) }

// stores is the pair of stores a test builds several services on.
type stores struct {
	Read  ReadStore
	Write WriteStore
}

// getPorts, logPorts, putPorts, deletePorts and patchPorts return the ports
// of a service over the stores of a test and its codecs, which a
// chain.Codecs carries as a composition root carries them: each takes the
// members its service calls, and no other. A revert takes the ports of a
// patch (RevertPorts).
func getPorts(read ReadStore, c chain.Codecs) GetPorts {
	return GetPorts{Read: read, Decoder: c.Decoder, Patcher: c.Patcher}
}

func logPorts(read ReadStore, c chain.Codecs) LogPorts {
	return LogPorts{Read: read, Decoder: c.Decoder}
}

func putPorts(write WriteStore, c chain.Codecs) PutPorts {
	return PutPorts{Write: write, Canonicalizer: c.Canonicalizer, Encoder: c.Encoder, Clock: c.Clock, IDs: c.IDs}
}

func deletePorts(read ReadStore, write WriteStore, c chain.Codecs) DeletePorts {
	return DeletePorts{Read: read, Write: write, Decoder: c.Decoder, Encoder: c.Encoder, Clock: c.Clock, IDs: c.IDs}
}

func patchPorts(read ReadStore, write WriteStore, c chain.Codecs) PatchPorts {
	return PatchPorts{Read: read, Write: write, Canonicalizer: c.Canonicalizer, Encoder: c.Encoder, Decoder: c.Decoder, Patcher: c.Patcher, Clock: c.Clock, IDs: c.IDs}
}

// newTickClock returns a chain.Clock that moves 1000 ns forward on every
// reading, from 1.8e18 ns: the file of a write a service makes then sorts
// newer than every file a memstore.Writer wrote, as the walk order expects
// of the newest write. Each call returns a clock of its own; one clock may
// serve several services, or goroutines, at once (see fakes.TickClock).
func newTickClock() *fakes.TickClock {
	return &fakes.TickClock{Start: time.Unix(0, 1_800_000_000_000_000_000), Step: 1000 * time.Nanosecond}
}

// newSeqIDs returns a chain.IDGenerator of the ids "01NEW" followed by 1, 2,
// 3... zero-padded to 21 digits, so a test can predict the id of each write.
// Each call returns a generator of its own, safe for concurrent use like
// the clock's.
func newSeqIDs() *fakes.SeqIDs {
	return &fakes.SeqIDs{Format: "01NEW%021d"}
}
