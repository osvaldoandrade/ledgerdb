package core

import (
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// RemoteService returns the exchanges of the repository of r with its
// origin (fetch, push, sync, and the write that publishes itself), whose
// resolutions follow mode: the store is the repository of the use case, so
// what a sync replays and writes is signed and made durable as the writes
// of r are, and the codecs of the process give a resolution its id and its
// time, as they give them to every document write. Both roots build it
// here, so the CLI and the SDK sync alike, and neither reaches the store
// for it.
//
// Requires: mode is the history mode the document writes of r are built
// with.
func (r Repo) RemoteService(mode domain.HistoryMode) *remoteapp.Service {
	return remoteapp.NewService(remoteapp.Ports{Repo: r.Store, Encoder: r.p.Codecs.Encoder, Decoder: r.p.Codecs.Decoder, Clock: r.p.Codecs.Clock, IDs: r.p.Codecs.IDs, Sleeper: chain.Timer{}}, mode)
}
