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
}

// NewDocumentValidator returns a validator reading policies and schemas from
// source.
func NewDocumentValidator(source CollectionSource) *DocumentValidator {
	return &DocumentValidator{source: source}
}

// Compiled schemas are shared process-wide (serve and the SDK reuse them across
// requests) and keyed by content hash, so an updated schema is recompiled.
var compiledSchemas sync.Map // map[string]*jsonschema.Schema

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

	compiled, err := compiledSchema(version, raw)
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

func compiledSchema(version string, raw []byte) (*jsonschema.Schema, error) {
	if cached, ok := compiledSchemas.Load(version); ok {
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
	compiledSchemas.Store(version, compiled)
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
