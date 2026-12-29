// Package jsonpatch applies JSON Patch (RFC 6902) operations to a JSON
// document, through github.com/evanphx/json-patch/v5 with its default
// options.
//
// Invariants: `doc patch` applies a patch with this package and stores the
// patch; every read that rebuilds a document from its stream (the index,
// the integrity check, a get that falls back to the stream) applies the
// stored patch again. The document a stream resolves to therefore depends
// on what Apply returns, so the library, its options and the results stay
// as they are: the characterization tests pin them byte for byte, edges and
// oddities of the library included.
//
// Concurrency: the package holds no state; Patcher is safe for concurrent
// use.
package jsonpatch

import (
	"context"
	"fmt"

	"github.com/evanphx/json-patch/v5"
)

// Patcher implements the patcher ports of the use cases (doc.Patcher,
// chain.Patcher, index.Patcher, integrity.Patcher, maintenance.Patcher).
//
// Concurrency: the zero value is ready and holds nothing, so one value may
// serve any number of goroutines. The library reads only its arguments and
// its own package defaults, which nothing in LedgerDB sets.
type Patcher struct{}

// Apply returns doc with the operations of patch applied in order, written
// again in compact form.
//
// Guarantees: doc and patch are left untouched, and for a doc with bytes
// the result shares no memory with either; the members of doc keep their
// order (a new member goes to the end) and untouched values keep their
// text, except that "<", ">" and "&" come out as \u003c, \u003e and \u0026
// everywhere; a negative array index counts from the end. An empty doc
// comes back as it is (nil stays nil) whatever the operations say, once
// the patch decodes.
// Errors: ctx.Err() as it is when ctx has already ended, before any work;
// "decode patch: <cause>" when patch is not a JSON Patch, checked before
// doc is looked at; "apply patch: <cause>" when doc is not a JSON object or
// array, or an operation does not apply (a failed test, a missing path, an
// index out of range). Both wrap the library's error, so its sentinels
// (ErrInvalid, ErrMissing, ErrTestFailed, ErrInvalidIndex,
// ErrExpectedObject) still match; the result is nil with either.
// Concurrency: no shared state; safe from any goroutine.
//
// Time: O(p + (k+1)·d) | Space: O(p + d), where p is len(patch), k the
// number of operations and d the size of the largest document along the way
// (an operation decodes the nodes on its path, a test or a copy may walk a
// whole subtree, and the result is encoded once more).
func (Patcher) Apply(ctx context.Context, doc, patch []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	decoded, err := jsonpatch.DecodePatch(patch)
	if err != nil {
		return nil, fmt.Errorf("decode patch: %w", err)
	}

	out, err := decoded.Apply(doc)
	if err != nil {
		return nil, fmt.Errorf("apply patch: %w", err)
	}
	return out, nil
}
