package gitrepo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

const collectionIndexesFile = "indexes.json"

func (s *Store) WriteSchema(ctx context.Context, repoPath, collection string, schema []byte, indexes []domain.IndexSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	collectionDir := filepath.Join(repoPath, "collections", collection)
	if err := os.MkdirAll(collectionDir, 0o755); err != nil {
		return fmt.Errorf("create collection dir: %w", err)
	}

	schemaPath := filepath.Join(collectionDir, "schema.json")
	if err := os.WriteFile(schemaPath, schema, 0o644); err != nil {
		return fmt.Errorf("write schema: %w", err)
	}

	indexPath := filepath.Join(collectionDir, collectionIndexesFile)
	if len(indexes) == 0 {
		if err := os.Remove(indexPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove indexes: %w", err)
		}
		return nil
	}

	payload, err := json.MarshalIndent(indexes, "", "  ")
	if err != nil {
		return fmt.Errorf("encode indexes: %w", err)
	}
	payload = append(payload, '\n')
	if err := os.WriteFile(indexPath, payload, 0o644); err != nil {
		return fmt.Errorf("write indexes: %w", err)
	}
	return nil
}

// ReadCollectionIndexes loads the index specs for a collection from disk.
// It accepts both the legacy JSON form (an array of strings, each treated
// as a single-column index) and the current rich form ({name, fields[],
// unique?}). Returns (nil, nil) if no indexes are defined.
func (s *Store) ReadCollectionIndexes(ctx context.Context, repoPath, collection string) ([]domain.IndexSpec, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path := filepath.Join(repoPath, "collections", collection, collectionIndexesFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read indexes: %w", err)
	}
	return collectionapp.DecodeIndexesJSON(data)
}

const (
	collectionSchemaFile = "schema.json"
	collectionPolicyFile = "policy.json"
)

// WriteCollectionPolicy stores the collection's write policy atomically.
func (s *Store) WriteCollectionPolicy(ctx context.Context, repoPath, collection string, policy domain.CollectionPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Join(repoPath, "collections", collection)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create collection dir: %w", err)
	}
	payload, err := json.MarshalIndent(policy, "", "  ")
	if err != nil {
		return fmt.Errorf("encode collection policy: %w", err)
	}
	payload = append(payload, '\n')
	tmp, err := os.CreateTemp(dir, ".policy-*.json")
	if err != nil {
		return fmt.Errorf("write collection policy: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write collection policy: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync collection policy: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close collection policy: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(dir, collectionPolicyFile)); err != nil {
		return fmt.Errorf("commit collection policy: %w", err)
	}
	return nil
}

// ReadCollectionPolicy returns the collection's write policy; a collection
// without policy.json has the zero policy (no enforcement).
func (s *Store) ReadCollectionPolicy(ctx context.Context, repoPath, collection string) (domain.CollectionPolicy, error) {
	if err := ctx.Err(); err != nil {
		return domain.CollectionPolicy{}, err
	}
	data, err := os.ReadFile(filepath.Join(repoPath, "collections", collection, collectionPolicyFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return domain.CollectionPolicy{}, nil
		}
		return domain.CollectionPolicy{}, fmt.Errorf("read collection policy: %w", err)
	}
	var policy domain.CollectionPolicy
	if err := json.Unmarshal(data, &policy); err != nil {
		return domain.CollectionPolicy{}, fmt.Errorf("decode collection policy %s: %w", collection, err)
	}
	return policy, nil
}

// ReadCollectionSchema returns the collection's JSON schema bytes.
func (s *Store) ReadCollectionSchema(ctx context.Context, repoPath, collection string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(repoPath, "collections", collection, collectionSchemaFile))
	if err != nil {
		return nil, fmt.Errorf("read collection schema: %w", err)
	}
	return data, nil
}
