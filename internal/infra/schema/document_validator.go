package schema

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/osvaldoandrade/ledgerdb/internal/thirdparty/jsonschema"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// CollectionSource reads a collection's write policy and schema.
type CollectionSource interface {
	ReadCollectionPolicy(ctx context.Context, repoPath, collection string) (domain.CollectionPolicy, error)
	ReadCollectionSchema(ctx context.Context, repoPath, collection string) ([]byte, error)
}

// DocumentValidator implements docapp.SchemaValidator: collections whose
// policy enables enforce_schema have every written document validated against
// their JSON schema. The recorded schema version is "sha256:<16 hex>" of the
// schema bytes, so each transaction says which schema accepted it.
type DocumentValidator struct {
	source CollectionSource
	cache  *Cache
}

// NewDocumentValidator returns a validator reading policies and schemas from
// source and keeping what it compiles in cache, which must not be nil.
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
// Concurrency: safe for concurrent use. Validations that meet a new schema
// at the same time may each compile it; the last one stored wins, and every
// compilation of one content is equivalent.
type Cache struct {
	compiled sync.Map // version → *jsonschema.Schema
}

// NewCache returns an empty cache of compiled schemas.
func NewCache() *Cache {
	return &Cache{}
}

// ValidateDocument implements docapp.SchemaValidator.
func (v *DocumentValidator) ValidateDocument(ctx context.Context, repoPath, collection string, document []byte) (string, error) {
	policy, err := v.source.ReadCollectionPolicy(ctx, repoPath, collection)
	if err != nil {
		return "", err
	}
	if !policy.EnforceSchema {
		return "", nil
	}
	raw, err := v.source.ReadCollectionSchema(ctx, repoPath, collection)
	if err != nil {
		return "", fmt.Errorf("collection %s enforces its schema but it cannot be read: %w", collection, err)
	}
	sum := sha256.Sum256(raw)
	version := "sha256:" + hex.EncodeToString(sum[:])[:16]

	compiled, err := v.cache.schema(version, raw)
	if err != nil {
		return "", fmt.Errorf("collection %s schema: %w", collection, err)
	}

	decoder := json.NewDecoder(bytes.NewReader(document))
	decoder.UseNumber() // validate numbers without float64 rounding
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", fmt.Errorf("%w: decode document: %v", docapp.ErrSchemaViolation, err)
	}
	if err := compiled.Validate(value); err != nil {
		return "", fmt.Errorf("%w (%s): %s", docapp.ErrSchemaViolation, collection, condenseValidationError(err))
	}
	return version, nil
}

// schema returns the compiled schema of raw, whose version is version,
// compiling and keeping it the first time the version is seen.
//
// Errors: "load schema: ..." when raw is not JSON, "compile schema: ..." when
// it is not a schema the library accepts; neither is kept.
//
// Time: O(1) for a version already kept; otherwise O(n) to compile, where n
// is the size of raw and of the documents it references | Space: O(n).
func (c *Cache) schema(version string, raw []byte) (*jsonschema.Schema, error) {
	if cached, ok := c.compiled.Load(version); ok {
		return cached.(*jsonschema.Schema), nil
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("schema.json", bytes.NewReader(raw)); err != nil {
		return nil, fmt.Errorf("load schema: %w", err)
	}
	compiled, err := compiler.Compile("schema.json")
	if err != nil {
		return nil, fmt.Errorf("compile schema: %w", err)
	}
	c.compiled.Store(version, compiled)
	return compiled, nil
}

// condenseValidationError keeps the most specific causes on one line.
func condenseValidationError(err error) string {
	if verr, ok := err.(*jsonschema.ValidationError); ok {
		var causes []string
		var walk func(e *jsonschema.ValidationError)
		walk = func(e *jsonschema.ValidationError) {
			if len(e.Causes) == 0 {
				location := e.InstanceLocation
				if location == "" {
					location = "/"
				}
				causes = append(causes, location+": "+e.Message)
				return
			}
			for _, cause := range e.Causes {
				walk(cause)
			}
		}
		walk(verr)
		if len(causes) > 5 {
			causes = append(causes[:5], fmt.Sprintf("and %d more", len(causes)-5))
		}
		return strings.Join(causes, "; ")
	}
	return err.Error()
}
