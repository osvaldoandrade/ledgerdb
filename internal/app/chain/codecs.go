package chain

import (
	"context"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Canonicalizer turns JSON into canonical JSON (RFC 8785 member order,
// numbers kept as written), the form every stored document and patch takes;
// package canonicaljson implements it.
//
// Errors: input that is not one valid JSON value; ctx.Err() when ctx ends.
// Concurrency: pure; safe from any goroutine.
type Canonicalizer interface {
	Canonicalize(ctx context.Context, input []byte) ([]byte, error)
}

// Encoder turns a transaction into its stored bytes (TxV3); package txv3
// implements it.
//
// Invariants: deterministic, so one transaction always gives the same bytes
// and hashes the same.
// Errors: a transaction that domain.Transaction.Validate rejects.
// Concurrency: pure; safe from any goroutine.
type Encoder interface {
	Encode(tx domain.Transaction) ([]byte, error)
}

// Clock reports the current time, the timestamp of a new transaction and
// the time a use case records; tests inject a fixed or scripted one.
//
// Concurrency: safe from any goroutine.
type Clock interface {
	Now() time.Time
}

// IDGenerator returns a new transaction id (a ULID); package ident
// implements it.
//
// Errors: the failure of its source of randomness.
// Concurrency: safe from any goroutine: one generator serves every write of
// a process.
type IDGenerator interface {
	NewID() (string, error)
}

// Codecs are the pure codecs, the clock and the id generator of a process:
// the value a composition root builds once and hands, member by member, to
// the constructors of the use cases, each of which takes the ports it calls
// and no other.
//
// Concurrency: every member is safe for concurrent use, so one value serves
// any number of use cases and goroutines.
// Why one struct, when no use case takes it: the codecs of a process must
// agree (the encoder of the writes with the decoder of the reads, one id
// generator), so a root builds them once, in one place.
type Codecs struct {
	Canonicalizer Canonicalizer
	Encoder       Encoder
	Decoder       Decoder
	Patcher       Patcher
	Clock         Clock
	IDs           IDGenerator
}
