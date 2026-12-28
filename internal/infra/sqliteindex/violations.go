package sqliteindex

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// UniqueViolationCount returns how many duplicate keys are recorded for
// unique index specs.
//
// Errors: "count unique violations: " and the cause.
// Concurrency: waits for an open transaction of the Store.
//
// Time: O(v) | Space: O(1), where v is the number of recorded violations.
func (s *Store) UniqueViolationCount(ctx context.Context) (int, error) {
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM ledger_index_violations").Scan(&count); err != nil {
		return 0, fmt.Errorf("count unique violations: %w", err)
	}
	return count, nil
}

// RefreshUniqueViolations recomputes the duplicate keys of the given unique
// specs and records them in ledger_index_violations, keeping detected_at for
// keys that still collide and deleting the resolved ones. Keys follow SQL
// UNIQUE semantics: deleted rows and keys with a NULL (missing) component
// never collide.
//
// A full scope first drops the violations of index names no longer among
// specs, then re-scans every key; an incremental one re-evaluates the keys of
// scope.DocIDs and the keys already recorded (see duplicateKeysQuery), and
// with no document it does nothing. An unregistered collection has no keys
// to refresh.
// Errors: pruneViolations'; table's; "detect duplicates for index <spec>: "
// and the cause, indexExpressions' errors among them; replaceViolations'.
// Why detected_at is read here: one refresh stamps every key it finds with
// one time, and keys that keep colliding keep the time they were first seen.
//
// Time: O(q·log t + s·((k + v)·log r + (v + w)·log t)) | Space: O(s + v),
// where s is the number of specs; for one spec, k the keys examined (every
// row for a full scope, the documents of the scope and the keys recorded
// before otherwise), v the violations found and w those recorded before; r
// the rows of the table, t those of the violations table and q the
// violations of the collection a full scope's prune reads. One spec's
// violations are held at a time.
func (s *storeTx) RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope indexapp.ViolationScope) error {
	if scope.Full {
		if err := s.pruneViolations(ctx, collection, specs); err != nil {
			return err
		}
	} else if len(scope.DocIDs) == 0 {
		return nil
	}
	if len(specs) == 0 {
		return nil
	}
	t, ok, err := s.table(ctx, collection)
	if err != nil || !ok {
		return err
	}
	detectedAt := time.Now().UnixNano()
	for _, spec := range specs {
		found, err := s.duplicateKeys(ctx, collection, t.name, spec, scope)
		if err != nil {
			return fmt.Errorf("detect duplicates for index %s: %w", spec.Name, err)
		}
		if err := s.replaceViolations(ctx, collection, spec.Name, found, detectedAt); err != nil {
			return err
		}
	}
	return nil
}

// pruneViolations drops the violations of index names that are no longer
// unique specs of the collection.
//
// Errors: "prune unique violations: " and the cause.
//
// Time: O(s + q·log t) | Space: O(s), where s is the number of specs, q the
// number of violations of the collection and t the rows of the violations
// table.
func (s *storeTx) pruneViolations(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.Name)
	}
	encoded, err := json.Marshal(names)
	if err != nil {
		return err
	}
	if _, err := s.tx.ExecContext(ctx, `
		DELETE FROM ledger_index_violations
		WHERE collection = ? AND index_name NOT IN (SELECT value FROM json_each(?))
	`, collection, string(encoded)); err != nil {
		return fmt.Errorf("prune unique violations: %w", err)
	}
	return nil
}

// violation is one duplicate key as ledger_index_violations stores it: the
// JSON array of the key's components and the sorted JSON array of the
// colliding documents.
type violation struct {
	keyJSON    string
	docIDsJSON string
}

// duplicateKeys runs the duplicate detection of spec (duplicateKeysQuery)
// and returns the keys that collide.
//
// Errors: duplicateKeysQuery's and the driver's, unwrapped;
// RefreshUniqueViolations names the spec.
//
// Time: O((k + v)·log r) | Space: O(v), where k is the number of keys
// examined, v the violations found and r the rows of the table.
func (s *storeTx) duplicateKeys(ctx context.Context, collection, tableName string, spec domain.IndexSpec, scope indexapp.ViolationScope) ([]violation, error) {
	query, args, err := duplicateKeysQuery(collection, tableName, spec, scope)
	if err != nil {
		return nil, err
	}
	rows, err := s.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var found []violation
	for rows.Next() {
		var item violation
		if err := rows.Scan(&item.keyJSON, &item.docIDsJSON); err != nil {
			return nil, err
		}
		found = append(found, item)
	}
	return found, rows.Err()
}

// duplicateKeysQuery builds the duplicate detection for one unique spec.
//
// A full scan groups the expression index (SQLite reads index entries, not
// payloads) and then lists the non-deleted documents of each colliding key.
// An incremental check only looks at the current keys of the given documents
// plus the keys already recorded as violations: a key can only start or stop
// colliding when one of its documents changes, so this keeps the recorded set
// exact at O(changed documents) cost.
//
// Keys are grouped by their SQL values (UNIQUE semantics: 1 and 1.0 collide)
// but key_json is rendered from the literal JSON text of the payload (->),
// because rendering the SQL value loses precision (0.30000000000000004 would
// become 0.3) and the incremental check re-evaluates recorded keys from
// key_json. min() picks a deterministic rendering per group.
//
// Errors: indexExpressions' for a spec without fields or with a blank one.
//
// Time: O(n) | Space: O(n), where n is the length of the query.
func duplicateKeysQuery(collection, tableName string, spec domain.IndexSpec, scope indexapp.ViolationScope) (string, []any, error) {
	plain, err := indexExpressions("", spec)
	if err != nil {
		return "", nil, err
	}
	// The fields passed the check above, so the aliased forms cannot fail.
	candidate, _ := indexExpressions("c", spec)
	target, _ := indexExpressions("t", spec)
	table := QuoteIdent(tableName)
	n := len(spec.Fields)
	names, keyCols, positions := make([]string, n), make([]string, n), make([]string, n)
	notNull, keyNotNull, joins := make([]string, n), make([]string, n), make([]string, n)
	recorded, literals := make([]string, n), make([]string, n)
	for i, field := range spec.Fields {
		names[i] = "k" + strconv.Itoa(i+1)
		keyCols[i] = "keys." + names[i]
		positions[i] = strconv.Itoa(i + 1)
		notNull[i] = plain[i] + " IS NOT NULL"
		keyNotNull[i] = keyCols[i] + " IS NOT NULL"
		joins[i] = target[i] + " = " + keyCols[i]
		recorded[i] = fmt.Sprintf("json_extract(v.key_json, '$[%d]')", i)
		literals[i] = fmt.Sprintf("json(t.payload -> %s)", quoteLiteral("$."+field))
	}

	var keys string
	var args []any
	if scope.Full {
		keys = fmt.Sprintf("SELECT %s FROM %s WHERE %s GROUP BY %s HAVING COUNT(*) > 1",
			strings.Join(plain, ", "), table, strings.Join(notNull, " AND "), strings.Join(positions, ", "))
	} else {
		docIDs, err := json.Marshal(scope.DocIDs)
		if err != nil {
			return "", nil, err
		}
		keys = fmt.Sprintf(`SELECT %s FROM %s AS c WHERE c.doc_id IN (SELECT value FROM json_each(?)) AND c.deleted = 0
			UNION
			SELECT %s FROM ledger_index_violations AS v WHERE v.collection = ? AND v.index_name = ?`,
			strings.Join(candidate, ", "), table, strings.Join(recorded, ", "))
		args = []any{string(docIDs), collection, spec.Name}
	}
	query := fmt.Sprintf(`WITH keys(%s) AS (%s)
		SELECT min(json_array(%s)), json_group_array(t.doc_id ORDER BY t.doc_id)
		FROM keys JOIN %s AS t ON %s
		WHERE t.deleted = 0 AND %s
		GROUP BY %s
		HAVING COUNT(*) > 1`,
		strings.Join(names, ", "), keys,
		strings.Join(literals, ", "),
		table, strings.Join(joins, " AND "),
		strings.Join(keyNotNull, " AND "),
		strings.Join(keyCols, ", "))
	return query, args, nil
}

// replaceViolations makes found the violations of one index of the
// collection: it upserts each key, stamping a new key with detectedAt and
// keeping the stamp of a key already recorded, then deletes the keys not
// found.
//
// Errors: "record unique violation: " and "clear resolved unique
// violations: " with the cause.
//
// Time: O((v + w)·log t) | Space: O(v), where v is the number of keys found,
// w the number recorded before and t the rows of the violations table.
func (s *storeTx) replaceViolations(ctx context.Context, collection, indexName string, found []violation, detectedAt int64) error {
	keys := make([]string, 0, len(found))
	for _, item := range found {
		if _, err := s.tx.ExecContext(ctx, `
			INSERT INTO ledger_index_violations (collection, index_name, key_json, doc_ids_json, detected_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(collection, index_name, key_json) DO UPDATE SET doc_ids_json = excluded.doc_ids_json
		`, collection, indexName, item.keyJSON, item.docIDsJSON, detectedAt); err != nil {
			return fmt.Errorf("record unique violation: %w", err)
		}
		keys = append(keys, item.keyJSON)
	}
	encoded, err := json.Marshal(keys)
	if err != nil {
		return err
	}
	if _, err := s.tx.ExecContext(ctx, `
		DELETE FROM ledger_index_violations
		WHERE collection = ? AND index_name = ? AND key_json NOT IN (SELECT value FROM json_each(?))
	`, collection, indexName, string(encoded)); err != nil {
		return fmt.Errorf("clear resolved unique violations: %w", err)
	}
	return nil
}
