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
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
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
// the list. The two files are one write: made durable together, as the
// store's durability says.
//
// Requires: collection names a directory below collections/, used as given
// (a name with a slash nests).
// Guarantees: collections/<collection>/ is created (0755) when missing;
// schema.json (0644 when new) holds the bytes given, no newline added;
// indexes.json (0644 when new) is the list as JSON indented by two spaces
// with a final newline, "unique" left out when false; policy.json is left
// alone. Each file is written whole (platform.OverwriteFilesAtomic): a
// reader, the schema validator of every write among them, and a crash of
// the process find the old content or the new, never part of each, while a
// file that exists keeps its mode and a symbolic link in its place stays,
// as the plain write they used to be left them. The two files are not
// replaced together: a crash between their renames leaves the new schema
// with the old index list.
// A file that already holds the bytes to write is not written, at any
// durability: applying the collection an application already has, as
// clients do at every start, writes and flushes nothing, and when only one
// of the two files changes only that one is written. The modification time
// of a file left alone stays, which nothing reads (the cache of compiled
// schemas keys on the SHA-256 of the bytes, and a backup stamps every entry
// with its own time).
// Durability (Runtime.persistConfig; the empty level is full), for the call
// as a whole, whether it changes one file, both, or removes the list:
//   - full: once WriteSchema returns nil the collection survives a power
//     loss: its files, the removal of the list, and the directories it had
//     to create. It costs one flush of the device, not one for each file.
//   - ordered: a power loss leaves each file old or new, never empty or
//     torn, and may lose the write. No device flush.
//   - relaxed: nothing is flushed.
//
// Errors: ctx.Err() itself, before anything is touched; the error of
// domain.ParseDurability, wrapping domain.ErrInvalidDurability, for a
// durability that does not exist, as a document write answers it; "create
// collection dir: ", "encode indexes: ", "write schema: ", "write indexes: "
// and "remove indexes: ", each with its cause; "sync collection dir: " when
// the directory could not be flushed under full durability: the files are
// in place then, and their durability unknown. A file that cannot be
// written fails the call before any of the two is replaced.
// Concurrency: no lock: writers of one collection race and, for each file,
// the last rename wins, whole.
//
// Time: O(s + x) | Space: O(s + x), where s is len(schema) and x the size of
// the encoded index list.
func (s *Store) WriteSchema(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	durability, err := domain.ParseDurability(string(s.options.Durability))
	if err != nil {
		return err
	}
	dir := filepath.Join(s.repoPath, collectionsDir, collection)
	entered, err := makeCollectionDir(dir)
	if err != nil {
		return fmt.Errorf("create collection dir: %w", err)
	}
	files := []platform.Overwrite{
		{Path: filepath.Join(dir, collectionSchemaFile), Data: schema, Perm: 0o644},
		{Path: filepath.Join(dir, collectionIndexesFile), Remove: true},
	}
	texts := [...]string{"write schema", "remove indexes", "sync collection dir"}
	if len(indexes) > 0 {
		payload, err := json.MarshalIndent(indexes, "", "  ")
		if err != nil {
			return fmt.Errorf("encode indexes: %w", err)
		}
		files[1], texts[1] = platform.Overwrite{Path: files[1].Path, Data: append(payload, '\n'), Perm: 0o644}, "write indexes"
	}
	persist := s.rt.persistConfig(durability)
	if flush := persist.Dir; flush != nil && len(entered) > 0 {
		// The directories created above are entries of their parents: they
		// are written out before the device is flushed, or the files would
		// be durable in a directory that is not.
		writeout := s.rt.durability.dir
		persist.Dir = func(dir string) error {
			for _, parent := range entered {
				if err := writeout(parent); err != nil {
					return err
				}
			}
			return flush(dir)
		}
	}
	if failed, err := platform.OverwriteFilesAtomic(files, persist); err != nil {
		return fmt.Errorf("%s: %w", texts[failed], err)
	}
	return nil
}

// makeCollectionDir creates dir and the directories above it that are
// missing (0755), as os.MkdirAll does, and returns the directories that got
// a new entry by it, the deepest first: none when dir was there.
//
// Errors: those of os.MkdirAll, as they are.
//
// Time: O(k) | Space: O(k), where k is the number of directories created:
// one stat when dir exists.
func makeCollectionDir(dir string) ([]string, error) {
	var entered []string
	for at := dir; ; at = filepath.Dir(at) {
		if info, err := os.Stat(at); err == nil {
			if at == dir && info.IsDir() {
				return nil, nil
			}
			break
		}
		if filepath.Dir(at) == at {
			break
		}
		entered = append(entered, filepath.Dir(at))
	}
	return entered, os.MkdirAll(dir, 0o755)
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

// policyWriteVerbs words a failed step of the policy's write as its writer
// always did, by platform.WriteStep: "<verb> collection policy: <cause>".
// Read-only.
var policyWriteVerbs = [...]string{
	platform.WriteCreate: "write",
	platform.WriteData:   "write",
	platform.WriteSync:   "sync",
	platform.WriteClose:  "close",
	platform.WriteRename: "commit",
	platform.WriteDir:    "sync",
}

// WriteCollectionPolicy stores the write policy of a collection of the
// repository of s atomically.
//
// Guarantees: policy.json is the policy as JSON indented by two spaces with
// a final newline, or keeps its old content: it is written to a temporary
// file (.policy-<random>.json), flushed and renamed into place
// (platform.WriteFileAtomic), and the temporary file never stays behind.
// collections/<collection>/ is created (0755) when missing. The file has
// mode 0600: pinned as found, although schema.json is 0644.
// Durability (the empty level is full):
//   - full: once WriteCollectionPolicy returns nil the policy survives a
//     power loss, as the schema and the indexes of the same `collection
//     apply` do: the file is written out and ordered before its rename, and
//     the device is flushed once, through the directory, after it
//     (Runtime.persistConfig). One flush of the device, as before, when it
//     was the file that was flushed and the rename that was not.
//   - ordered and relaxed: as always at every level, the file is flushed to
//     the device before the rename and the directory is not
//     (Runtime.persistFile): after a power loss policy.json is the old
//     policy or the new one, whole.
//
// Unlike the schema, a policy that does not change is written and flushed
// again, as it always was.
// Errors: ctx.Err() itself, before anything is touched; the error of
// domain.ParseDurability, wrapping domain.ErrInvalidDurability, for a
// durability that does not exist; "create collection dir: ", "encode
// collection policy: ", "write collection policy: ", "sync collection
// policy: " (which under full durability may name the directory: the file
// is in place then, and its durability unknown), "close collection policy: "
// and "commit collection policy: ", each with its cause.
// Concurrency: no lock: writers race and the last rename wins, whole.
//
// Time: O(1) | Space: O(1): a policy has a bounded size.
func (s *Store) WriteCollectionPolicy(ctx context.Context, collection string, policy domain.CollectionPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	durability, err := domain.ParseDurability(string(s.options.Durability))
	if err != nil {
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
	persist := s.rt.persistFile(false)
	if durability == domain.DurabilityFull {
		persist = s.rt.persistConfig(durability)
	}
	step, err := platform.WriteFileAtomic(filepath.Join(dir, collectionPolicyFile), ".policy-*.json", append(payload, '\n'), 0o600, persist)
	if err != nil {
		return fmt.Errorf("%s collection policy: %w", policyWriteVerbs[step], err)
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
