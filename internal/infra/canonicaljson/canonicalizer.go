// Package canonicaljson gives every stored document and patch one stable
// byte form, the form LedgerDB hashes: RFC 8785 (JCS) member order, minimal
// string escaping and no insignificant whitespace, with numbers kept as
// written (see Canonicalizer).
//
// Invariants: the canonical bytes of a document never change, neither with
// a new version of go-json-experiment nor with a refactoring. They are
// hashed into the document's transactions, and the golden tests pin them; a
// change there needs a storage-contract decision, not a new expected value.
//
// Concurrency: the package holds no state; Canonicalizer is safe for
// concurrent use.
package canonicaljson

import (
	"context"
	"fmt"

	"github.com/go-json-experiment/json/jsontext"
)

// Canonicalizer produces the stable byte form of a JSON document that is
// stored and hashed: RFC 8785 (JCS) object member ordering, minimal string
// escaping and no insignificant whitespace. It implements the canonicalizer
// ports of the use cases (doc.Canonicalizer, index.Canonicalizer,
// maintenance.Canonicalizer).
//
// Numbers are the one deliberate deviation from RFC 8785: JCS re-serializes
// every number as an IEEE 754 double, which silently corrupts integers beyond
// 2^53 (9007199254740993 becomes 9007199254740992), long decimals and
// out-of-range values. A ledger must store exactly what the client sent, so
// numbers keep their original (validated) text: 1.50 stays 1.50 and -0 stays
// -0. Two documents that differ only in number spelling therefore canonicalize
// differently; previously stored documents are unaffected because their
// numbers are already in canonical form, which is preserved as is.
//
// Concurrency: the zero value is ready and holds nothing, so one value may
// serve any number of goroutines; the encoders jsontext borrows come from
// its own pool.
type Canonicalizer struct{}

// Canonicalize returns the canonical form of input, which must hold exactly
// one JSON value.
//
// Guarantees: input is left untouched and the result is a new slice; the
// canonical form of a canonical form is itself, so canonicalizing twice
// never changes a hash.
// Errors: ctx.Err() as it is when ctx has already ended, before any work;
// "canonicalize json: <cause>", jsontext's error wrapped, for input that is
// not one valid JSON value: malformed JSON or text after the value, a
// member name given twice, invalid UTF-8 or a lone surrogate, a leading
// byte order mark.
// Concurrency: no shared state; safe from any goroutine.
// Why the copy: jsontext rewrites a Value in place, and the caller still
// holds input (the use cases store or hash it afterwards).
//
// Time: O(n·log n) | Space: O(n), where n is len(input); the log factor is
// the sort of each object's members by name.
func (Canonicalizer) Canonicalize(ctx context.Context, input []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	value := jsontext.Value(append([]byte(nil), input...))
	if err := value.Canonicalize(
		jsontext.CanonicalizeRawInts(false),
		jsontext.CanonicalizeRawFloats(false),
	); err != nil {
		return nil, fmt.Errorf("canonicalize json: %w", err)
	}

	return []byte(value), nil
}
