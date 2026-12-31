package domain

import (
	"errors"
	"fmt"
	"strings"
)

// Durability selects how far a write must reach towards stable storage
// before it is acknowledged. It is part of the user-facing contract: the CLI
// flag --durability, the variable LEDGERDB_DURABILITY and the Go SDK take
// these exact strings. Every level moves refs/heads/main atomically; they
// differ in what a crash or a power loss may cost.
//
// Invariants: only the three values below are levels; ParseDurability is the
// one way in from user input.
// Concurrency: a string value; safe to share.
type Durability string

const (
	// DurabilityFull orders every object a write creates before
	// refs/heads/main moves and flushes the write to stable storage (one
	// full device flush per write) before it is acknowledged, so an
	// acknowledged write survives a crash or power loss. It is the default.
	DurabilityFull Durability = "full"
	// DurabilityOrdered keeps the ordering guarantees of DurabilityFull (the
	// objects and the new ref value reach the device before the ref moves, so
	// a crash never leaves a torn pack or a ref pointing at missing data) but
	// skips the full device flush that makes each acknowledged write survive
	// a power loss: the last writes before a power loss may be lost, never
	// the repository. It is what SQLite's default synchronous mode gives on
	// macOS, at a fraction of the cost of DurabilityFull there.
	DurabilityOrdered Durability = "ordered"
	// DurabilityRelaxed keeps the ref update atomic but leaves new objects in
	// the OS cache. A power loss may lose the latest writes or leave the ref
	// pointing at objects that never reached the disk. Use it for bulk imports
	// and tests that can be replayed.
	DurabilityRelaxed Durability = "relaxed"
)

// ErrInvalidDurability rejects a durability other than "full", "ordered"
// and "relaxed". ParseDurability returns it wrapped, with the value; the CLI
// reports it as invalid input and the SDK's New returns it.
var ErrInvalidDurability = errors.New("invalid durability")

// ParseDurability reads a durability as a user typed it. Case and
// surrounding space do not matter, and the empty string means
// DurabilityFull, the only level under which an acknowledged write survives
// a power loss.
//
// Errors: anything else fails with an error that wraps ErrInvalidDurability,
// quotes the value as given and lists the accepted ones.
// Concurrency: pure; safe from any goroutine.
// The git store parses its durability when it is built (Runtime.NewStore of
// package gitrepo) and keeps the level: no document write parses it. A
// value that is already lower case is neither copied nor allocated.
//
// Time: O(n) | Space: O(1), O(n) when value holds an upper-case letter (case
// folding copies it) or on error, where n is len(value).
func ParseDurability(value string) (Durability, error) {
	d := Durability(strings.ToLower(strings.TrimSpace(value)))
	switch d {
	case "":
		return DurabilityFull, nil
	case DurabilityFull, DurabilityOrdered, DurabilityRelaxed:
		return d, nil
	}
	return "", fmt.Errorf("%w %q: expected %q, %q or %q", ErrInvalidDurability, value,
		DurabilityFull, DurabilityOrdered, DurabilityRelaxed)
}
