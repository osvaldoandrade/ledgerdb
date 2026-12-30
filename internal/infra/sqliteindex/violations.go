package sqliteindex

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// UniqueViolationCount returns how many duplicate keys are recorded for
// unique index specs.
//
// Errors: each names the failed step and wraps the cause.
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

// RefreshUniqueViolations makes the duplicate keys recorded in
// ledger_index_violations for the given unique specs exact again, keeping
// detected_at for keys that still collide and deleting the resolved ones.
// Keys follow SQL UNIQUE semantics: deleted rows and keys with a NULL
// (missing) component never collide.
//
// A full scope first drops the violations of index names no longer among
// specs, then re-scans every key, unless the Store vouches that what is
// recorded is exact for these very specs (vouchedFor): it then does
// nothing, which is what a sync of a collection whose specs did not change
// costs. An incremental scope re-evaluates the keys of scope.DocIDs and the
// keys already recorded (see duplicateKeysQuery), and with no document it
// does nothing. An unregistered collection has no keys to refresh. A key
// seen colliding for the first time is stamped with the time of the Store's
// clock.
//
// Guarantees: after a full refresh, scanned or vouched for, the recorded
// duplicates are those a scan of every key finds; the transaction books the
// refresh (settled), so the Store can vouch for the next one, and vouches
// only for the specs a refresh covered: an incremental one counts for the
// rows written before it when its specs are those of the full refresh the
// Store vouches for, and for nothing otherwise.
// Errors: pruneViolations'; table's; duplicateKeys', wrapped with the spec's
// name, indexExpressions' errors among them; replaceViolations'.
// Why detected_at is read here: one refresh stamps every key it finds with
// one time, and keys that keep colliding keep the time they were first seen.
//
// Time: O(q·log t + s·((k + v)·log r + (v + w)·log t)) | Space: O(s + v),
// where s is the number of specs; for one spec, k the keys examined (every
// row for a full scope, the documents of the scope and the keys recorded
// before otherwise), v the violations found and w those recorded before; r
// the rows of the table, t those of the violations table and q the
// violations of the collection a full scope's prune reads. One spec's
// violations are held at a time. A full refresh the Store vouches for is
// O(n) | O(n) for the length n of the specs' names and fields, and O(1)
// without specs.
func (s *storeTx) RefreshUniqueViolations(ctx context.Context, collection string, specs []domain.IndexSpec, scope indexapp.ViolationScope) error {
	unique := ""
	if scope.Full {
		unique = fingerprint(specs)
		if s.vouchedFor(collection, unique, scope.Recorded) {
			s.settled(collection, true, specs, unique)
			return nil
		}
		if err := s.pruneViolations(ctx, collection, specs); err != nil {
			return err
		}
	} else if len(scope.DocIDs) == 0 {
		return nil
	}
	if len(specs) == 0 {
		s.settled(collection, scope.Full, specs, unique)
		return nil
	}
	t, ok, err := s.table(ctx, collection)
	if err != nil || !ok {
		return err
	}
	detectedAt := s.store.clock.Now().UnixNano()
	for _, spec := range specs {
		found, err := s.duplicateKeys(ctx, collection, t.name, spec, scope)
		if err != nil {
			return fmt.Errorf("detect duplicates for index %s: %w", spec.Name, err)
		}
		if err := s.replaceViolations(ctx, collection, spec.Name, found, detectedAt); err != nil {
			return err
		}
	}
	s.settled(collection, scope.Full, specs, unique)
	return nil
}

// fingerprint renders the names and fields of specs, in order, as one
// string that no other list of specs renders: what a full refresh of the
// duplicates was asked for, which the Store compares with the next one. No
// spec renders as "".
//
// Time: O(n) | Space: O(n), where n is the length of the names and fields;
// nothing is allocated without specs, and one string otherwise, unless the
// rendering is longer than the buffer it is built in.
func fingerprint(specs []domain.IndexSpec) string {
	if len(specs) == 0 {
		return ""
	}
	var buf [256]byte
	return string(appendFingerprint(buf[:0], specs))
}

// isFingerprint reports whether unique is fingerprint(specs), without
// building the string: an incremental refresh, which every transaction of a
// collection with unique specs runs, compares its specs with those vouched
// for and allocates nothing for it.
//
// Time: O(n) | Space: O(1), where n is the length of the names and fields,
// unless the rendering is longer than the buffer it is built in.
func isFingerprint(unique string, specs []domain.IndexSpec) bool {
	var buf [256]byte
	return string(appendFingerprint(buf[:0], specs)) == unique
}

// appendFingerprint appends to dst what fingerprint renders for specs: for
// each spec the number of its fields, its name and its fields, each text
// behind its length, and a ';'.
//
// Why lengths before the texts: a name or a field may hold any byte, so no
// separator alone tells two lists apart.
//
// Time: O(n) | Space: O(1) amortized, where n is the length of the names
// and fields.
func appendFingerprint(dst []byte, specs []domain.IndexSpec) []byte {
	for _, spec := range specs {
		dst = appendSized(strconv.AppendInt(dst, int64(len(spec.Fields)), 10), spec.Name)
		for _, field := range spec.Fields {
			dst = appendSized(dst, field)
		}
		dst = append(dst, ';')
	}
	return dst
}

// appendSized appends to dst a blank, the length of text, a colon and text.
func appendSized(dst []byte, text string) []byte {
	dst = strconv.AppendInt(append(dst, ' '), int64(len(text)), 10)
	return append(append(dst, ':'), text...)
}

// vouchedFor reports whether a full refresh of collection for the unique
// specs of fingerprint unique can skip its scan: the transaction looked the
// collection up, rebuilt none of its indexes and wrote none of its rows
// since the last refresh, the caller names the state it read the sidecar at
// (recorded), and the Store made the duplicates exact for these specs in a
// transaction that left that state (vouching.vouches).
//
// Why this is safe: the caller's transaction fails unless the sidecar still
// records that state (SetState), and every transaction of a sync moves or
// checks the state it finds, so nothing was written since the Store made
// the duplicates exact, or this transaction is rolled back. What it cannot
// see is a writer that changes rows and leaves the state as it was. A tool
// that edits the file is one. The other is a state sync of several
// transactions in another process, which leaves the state tree it diffs
// from recorded until its last one, as a sync of this Store that started
// from the same state does: it re-checks the rows it writes, for the specs
// it read, so what is recorded stays exact unless the two syncs read
// different specs. A new process scans, since the Store of one remembers
// nothing of another.
func (s *storeTx) vouchedFor(collection, unique string, recorded indexapp.State) bool {
	t, ok := s.tables[collection]
	return ok && !t.rebuilt && !t.dirty && recorded != (indexapp.State{}) && s.store.vouch.vouches(collection, unique, recorded)
}

// settled books a refresh of the duplicates of collection for specs in the
// transaction. After a full one the recorded duplicates are exact for the
// unique specs of fingerprint unique, and every row is covered. An
// incremental one covers the rows written before it when its specs are the
// ones vouched for: those of the full refresh of this transaction, or, in a
// transaction without one, those the Store vouches for. After an
// incremental refresh for other specs the rows stay uncovered, whatever is
// refreshed after, until a full refresh. A collection the transaction did
// not look up is not booked: the Store then vouches for nothing about it.
//
// Concurrency: takes the lock of the Store's vouching, once, for an
// incremental refresh in a transaction without a full one, which has to ask
// the Store what it vouches for; no other refresh takes a lock.
// Why other specs leave the rows uncovered for good: the documents of that
// refresh are not named again, so no later incremental refresh re-checks
// them for the specs vouched for, and a spec of the same name with other
// fields has replaced what was recorded under that name.
//
// Time: O(n) | Space: O(1), where n is the length of the names and fields
// of specs, compared for an incremental refresh only.
func (s *storeTx) settled(collection string, full bool, specs []domain.IndexSpec, unique string) {
	t, ok := s.tables[collection]
	if !ok {
		return
	}
	vouched, held := t.unique, t.exact
	if !full && !held && !t.partial {
		vouched, held = s.store.vouch.specs(collection)
	}
	switch {
	case full:
		t.exact, t.unique, t.dirty, t.partial = true, unique, false, false
	case t.partial || held && !isFingerprint(vouched, specs):
		t.partial, t.dirty = true, true
	default:
		t.dirty = false
	}
	s.tables[collection] = t
}

// pruneViolations drops the violations of index names that are no longer
// unique specs of the collection.
//
// Errors: each names the failed step and wraps the cause.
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
// plus every key already recorded as a violation of the spec: a key can
// only start or stop colliding when one of its documents changes, so this
// keeps the recorded set exact, at the cost of the changed documents and of
// the violations recorded, each an index probe, not of the table.
// Why every recorded key and not only those of the changed documents: a key
// that stopped colliding is found by evaluating it again, and the file does
// not say which recorded key a document had before it changed; nor may
// replaceViolations keep a row it was not given, since the rendering of a
// key that still collides changes when a document joins it.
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
// Errors: each names the failed step and wraps the cause.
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
