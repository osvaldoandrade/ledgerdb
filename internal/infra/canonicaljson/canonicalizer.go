package canonicaljson

import (
	"context"
	"fmt"

	"github.com/go-json-experiment/json/jsontext"
)

// Canonicalizer produces the stable byte form of a JSON document that is
// stored and hashed: RFC 8785 (JCS) object member ordering, minimal string
// escaping and no insignificant whitespace.
//
// Numbers are the one deliberate deviation from RFC 8785: JCS re-serializes
// every number as an IEEE 754 double, which silently corrupts integers beyond
// 2^53 (9007199254740993 becomes 9007199254740992), long decimals and
// out-of-range values. A ledger must store exactly what the client sent, so
// numbers keep their original (validated) text: 1.50 stays 1.50 and -0 stays
// -0. Two documents that differ only in number spelling therefore canonicalize
// differently; previously stored documents are unaffected because their
// numbers are already in canonical form, which is preserved as is.
type Canonicalizer struct{}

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
