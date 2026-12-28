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

// The files that define a collection, in collections/<name>/ next to the
// repository's git files. They are configuration, not history: git does not
// hold them, and backups carry them beside the bundle. Other releases and
// tools read them, so names and encodings never change.
const (
	collectionsDir        = "collections"
	collectionSchemaFile  = "schema.json"
	collectionIndexesFile = "indexes.json"
	collectionPolicyFile  = "policy.json"
)

// WriteSchema stores schema, byte for byte, as the JSON Schema of collection
// and indexes as its index list, in the repository of s; no index removes
// the list.
//
// Requires: collection names a directory below collections/, used as given
// (a name with a slash nests); one writer per collection at a time, since
// both files are rewritten in place.
// Guarantees: collections/<collection>/ is created (0755) when missing;
// schema.json (0644) holds the bytes given, no newline added; indexes.json
// (0644) is the list as JSON indented by two spaces with a final newline,
// "unique" left out when false; policy.json is left alone. A crash can leave
// either file torn: neither goes through a temporary file.
// Errors: ctx.Err() itself, before anything is touched; "create collection
// dir: ", "write schema: ", "remove indexes: ", "encode indexes: " and
// "write indexes: ", each with its cause.
//
// Time: O(s + x) | Space: O(x), where s is len(schema) and x the size of the
// encoded index list.
func (s *Store) WriteSchema(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Join(s.repoPath, collectionsDir, collection)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create collection dir: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, collectionSchemaFile), schema, 0o644); err != nil {
		return fmt.Errorf("write schema: %w", err)
	}

	indexPath := filepath.Join(dir, collectionIndexesFile)
	if len(indexes) == 0 {
		if err := os.Remove(indexPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove indexes: %w", err)
		}
		return nil
	}
	payload, err := json.MarshalIndent(indexes, "", "  ")
	if err != nil {
		return fmt.Errorf("encode indexes: %w", err)
	}
	if err := os.WriteFile(indexPath, append(payload, '\n'), 0o644); err != nil {
		return fmt.Errorf("write indexes: %w", err)
	}
	return nil
}

// ReadCollectionIndexes loads the index specs for a collection of the
// repository of s from disk.
// It accepts both the legacy JSON form (an array of strings, each treated
// as a single-column index) and the current rich form ({name, fields[],
// unique?}). Returns (nil, nil) if no indexes are defined.
//
// Errors: ctx.Err() itself; "read indexes: <cause>"; DecodeIndexesJSON's
// ("decode indexes: <cause>", "index[<i>]: <cause>").
//
// Time: O(x) | Space: O(x), where x is the size of indexes.json.
func (s *Store) ReadCollectionIndexes(ctx context.Context, collection string) ([]domain.IndexSpec, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(s.repoPath, collectionsDir, collection, collectionIndexesFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read indexes: %w", err)
	}
	return collectionapp.DecodeIndexesJSON(data)
}

// WriteCollectionPolicy stores the write policy of a collection of the
// repository of s atomically.
//
// Guarantees: policy.json is the policy as JSON indented by two spaces with
// a final newline, or keeps its old content: it is written to a temporary
// file (.policy-<random>.json), flushed and renamed into place, and the
// temporary file never stays behind. collections/<collection>/ is created
// (0755) when missing. The file has mode 0600, that of the temporary file:
// pinned as found, although schema.json is 0644.
// Errors: ctx.Err() itself, before anything is touched; "create collection
// dir: ", "encode collection policy: ", "write collection policy: ", "sync
// collection policy: ", "close collection policy: " and "commit collection
// policy: ", each with its cause.
// Concurrency: no lock: writers race and the last rename wins, whole.
//
// Time: O(1) | Space: O(1): a policy has a bounded size.
func (s *Store) WriteCollectionPolicy(ctx context.Context, collection string, policy domain.CollectionPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Join(s.repoPath, collectionsDir, collection)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create collection dir: %w", err)
	}
	payload, err := json.MarshalIndent(policy, "", "  ")
	if err != nil {
		return fmt.Errorf("encode collection policy: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".policy-*.json")
	if err != nil {
		return fmt.Errorf("write collection policy: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(append(payload, '\n')); err != nil {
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

// ReadCollectionPolicy returns the write policy of a collection of the
// repository of s; a collection without policy.json has the zero policy (no
// enforcement).
//
// Guarantees: unknown members of the file are ignored.
// Errors: ctx.Err() itself; "read collection policy: <cause>"; "decode
// collection policy <collection>: <cause>".
//
// Time: O(p) | Space: O(p), where p is the size of policy.json.
func (s *Store) ReadCollectionPolicy(ctx context.Context, collection string) (domain.CollectionPolicy, error) {
	if err := ctx.Err(); err != nil {
		return domain.CollectionPolicy{}, err
	}
	data, err := os.ReadFile(filepath.Join(s.repoPath, collectionsDir, collection, collectionPolicyFile))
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

// ReadCollectionSchema returns the JSON schema bytes of a collection of the
// repository of s.
//
// Errors: ctx.Err() itself; "read collection schema: <cause>", wrapping
// os.ErrNotExist for a collection without schema.json.
//
// Time: O(s) | Space: O(s), where s is the size of schema.json.
func (s *Store) ReadCollectionSchema(ctx context.Context, collection string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(s.repoPath, collectionsDir, collection, collectionSchemaFile))
	if err != nil {
		return nil, fmt.Errorf("read collection schema: %w", err)
	}
	return data, nil
}
