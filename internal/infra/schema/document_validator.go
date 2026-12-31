package schema

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/osvaldoandrade/ledgerdb/internal/thirdparty/jsonschema"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// maxCauses is how many failing locations a violation names before it
// counts the rest: enough to fix a document, short enough for one line.
const maxCauses = 5

// CollectionSource reads what DocumentValidator needs of a collection of the
// repository it is bound to; the git adapter's store (internal/infra/gitrepo)
// implements it.
//
// Errors: ValidateDocument returns ReadCollectionPolicy's error unchanged
// and wraps ReadCollectionSchema's with the collection's name.
// Concurrency: called from the caller's goroutine; an implementation shared
// by concurrent validations must allow that.
type CollectionSource interface {
	// ReadCollectionPolicy returns the collection's write policy; the zero
	// policy, which enforces nothing, when the collection has none.
	ReadCollectionPolicy(ctx context.Context, collection string) (domain.CollectionPolicy, error)
	// ReadCollectionSchema returns the collection's schema exactly as
	// stored: the version a transaction records is the hash of these bytes.
	ReadCollectionSchema(ctx context.Context, collection string) ([]byte, error)
}

// DocumentValidator implements docapp.DocumentValidator: collections whose
// policy enables enforce_schema have every written document validated
// against their JSON schema, and each transaction records the version of
// the schema that accepted it (see ValidateDocument).
//
// Invariants: built by NewDocumentValidator; it holds its source and its
// cache and never changes them.
// Concurrency: safe for concurrent use when its source is; the cache is.
type DocumentValidator struct {
	source CollectionSource
	cache  *Cache
}

// NewDocumentValidator returns a validator reading policies and schemas from
// source, and so from the repository source is bound to, and keeping what
// it compiles in cache.
//
// Requires: source and cache are not nil; they are not checked here, so a
// nil one panics at the first call that needs it. source is bound to the
// repository of the write services the validator is given to.
// Concurrency: safe from any goroutine.
// Why the cache is passed in: the CLI and the SDK build a validator for
// every put, patch and revert, so what is compiled must outlive the
// validator (see Cache).
func NewDocumentValidator(source CollectionSource, cache *Cache) *DocumentValidator {
	return &DocumentValidator{source: source, cache: cache}
}

// Cache holds compiled schemas keyed by the version of their content, so an
// updated schema is compiled anew and going back to an old one compiles
// nothing.
//
// The CLI and the SDK build a validator per operation, so the cache outlives
// validators: the composition root creates one per process, next to the git
// runtime, and passes it to every validator, and a resident process (serve,
// the SDK) compiles a schema once, not once per request. A schema that fails
// to compile is not kept: the next validation tries again.
//
// Invariants: the zero value is an empty cache, ready to use. Nothing is
// ever evicted, so what a process keeps grows with the number of distinct
// schema contents it validates against (which edits of the schemas bound),
// not with the number of writes.
// Concurrency: safe for concurrent use. Validations that meet a new schema
// at the same time may each compile it; the last one stored wins, and every
// compilation of one content is equivalent.
type Cache struct {
	compiled sync.Map // version → *jsonschema.Schema
}

// NewCache returns an empty cache of compiled schemas.
//
// Concurrency: safe from any goroutine.
func NewCache() *Cache {
	return &Cache{}
}

// ValidateDocument implements docapp.DocumentValidator: it validates
// document, about to be written to collection in the repository the source
// is bound to, when the collection enforces its schema, and returns the
// version of the schema that accepted it, which the transaction records.
//
// Requires: document is one JSON value; the document services pass
// canonical JSON. Only its first value is read and anything after it is
// ignored, also a second document: no production caller passes such input,
// and TestCharDocumentsThatAreNotOneJSONValue pins what happens to it.
// Guarantees: the policy is read first; a collection that does not enforce
// its schema is done there, with "" and no error whatever the document, and
// its schema is not read, so it needs none. Otherwise the schema is read on
// every call, so an edited schema takes effect at once, and compiled only
// the first time its version is seen (see Cache). Numbers are validated as
// written, without float64 rounding. The version is "sha256:" and the first
// 16 hex digits of the SHA-256 of the schema bytes, and depends on nothing
// else; stored transactions carry it, so its derivation never changes.
// Errors: the policy's error, unchanged; the error of reading the schema
// and compile's, each wrapped behind the collection's name;
// docapp.ErrSchemaViolation for input that does not parse and for a
// document the schema refuses. The parser's error is wrapped beside the
// sentinel; what the schema refuses is text only (condenseValidationError
// words it, so no second %w could keep the text), and errors.Is then
// matches ErrSchemaViolation and nothing under it. The version is "" with
// any error.
// Concurrency: safe from any goroutine when the source is.
//
// Time: O(s + v) | Space: O(s + d), where s is the size of the schema, d
// the size of the document and v the cost of validating it (linear in d for
// most schemas); plus the source's reads, and compile's cost the first time
// a version is seen.
func (v *DocumentValidator) ValidateDocument(ctx context.Context, collection string, document []byte) (string, error) {
	policy, err := v.source.ReadCollectionPolicy(ctx, collection)
	if err != nil {
		return "", err
	}
	if !policy.EnforceSchema {
		return "", nil
	}
	raw, err := v.source.ReadCollectionSchema(ctx, collection)
	if err != nil {
		return "", fmt.Errorf("collection %s enforces its schema but it cannot be read: %w", collection, err)
	}
	sum := sha256.Sum256(raw)
	version := "sha256:" + hex.EncodeToString(sum[:8]) // 8 bytes, 16 hex digits
	compiled, err := v.cache.schema(version, raw)
	if err != nil {
		return "", fmt.Errorf("collection %s schema: %w", collection, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(document))
	decoder.UseNumber() // validate numbers without float64 rounding
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", fmt.Errorf("%w: decode document: %w", docapp.ErrSchemaViolation, err)
	}
	if err := compiled.Validate(value); err != nil {
		return "", fmt.Errorf("%w (%s): %s", docapp.ErrSchemaViolation, collection, condenseValidationError(err))
	}
	return version, nil
}

// schema returns the compiled schema of raw, whose version is version,
// compiling and keeping it the first time the version is seen.
//
// Requires: version is the version of raw, as ValidateDocument derives it.
// Errors: compile's; nothing is kept then.
// Concurrency: safe from any goroutine; see Cache.
// Why no context: compile takes none (see compile).
//
// Time: O(1) for a version already kept; otherwise O(n) to compile, where n
// is the size of raw and of the documents it references | Space: O(n).
func (c *Cache) schema(version string, raw []byte) (*jsonschema.Schema, error) {
	if cached, ok := c.compiled.Load(version); ok {
		return cached.(*jsonschema.Schema), nil
	}
	compiled, err := compile(raw)
	if err != nil {
		return nil, err
	}
	c.compiled.Store(version, compiled)
	return compiled, nil
}

// condenseValidationError renders a refusal on one line: the leaves of the
// library's tree of causes, depth first, each "<location in the document>:
// <message>" with "/" for the document itself, joined by "; ", and past
// maxCauses of them "and <n> more". An error of another type (the library
// reports a schema that loops so) is its own text.
//
// Why the leaves: each names the exact place and rule that failed, while
// the inner nodes only say that a subschema did not validate.
//
// Time: O(e) | Space: O(e), where e is the number of nodes of the tree.
func condenseValidationError(err error) string {
	var verr *jsonschema.ValidationError
	if !errors.As(err, &verr) {
		return err.Error()
	}
	var causes []string
	var walk func(*jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			causes = append(causes, cmp.Or(e.InstanceLocation, "/")+": "+e.Message)
		}
		for _, cause := range e.Causes {
			walk(cause)
		}
	}
	walk(verr)
	if n := len(causes); n > maxCauses {
		causes = append(causes[:maxCauses], fmt.Sprintf("and %d more", n-maxCauses))
	}
	return strings.Join(causes, "; ")
}
