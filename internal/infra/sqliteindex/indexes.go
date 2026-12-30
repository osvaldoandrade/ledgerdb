package sqliteindex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// EnsureIndexes materializes specs as plain indexes, unique specs included:
// uniqueness is reported through RefreshUniqueViolations so a duplicate
// never blocks the sync. An index whose stored statement differs from the
// spec's is rebuilt; one that matches is left alone. A table one of whose
// indexes was created or rebuilt is marked, so that the next full refresh
// of its duplicates scans every key instead of trusting what is recorded.
//
// Errors: one that names the collection, and wraps nothing, when
// EnsureCollection did not register it; table's; one that wraps nothing for
// a blank spec name, and indexExpressions' errors, as they are;
// ensureIndex's, wrapped with the spec's name. No spec is no work, and no
// error.
//
// Time: O(s·(m + r log r)) | Space: O(n), where s is the number of specs, m
// the number of objects of the schema, which each name check reads, r the
// rows of the table, which building an index sorts, and n the length of the
// longest index statement; s checks when every index is up to date.
func (s *storeTx) EnsureIndexes(ctx context.Context, collection string, specs []domain.IndexSpec) error {
	if len(specs) == 0 {
		return nil
	}
	t, found, err := s.table(ctx, collection)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collection not initialized: %s", collection)
	}
	for _, spec := range specs {
		if strings.TrimSpace(spec.Name) == "" {
			return errors.New("index name is required")
		}
		exprs, err := indexExpressions("", spec)
		if err != nil {
			return err
		}
		built, err := s.ensureIndex(ctx, t.name, spec.Name, strings.Join(exprs, ", "))
		if err != nil {
			return fmt.Errorf("create index %s: %w", spec.Name, err)
		}
		if built && !t.rebuilt {
			t.rebuilt = true
			s.tables[collection] = t
		}
	}
	return nil
}

// ensureIndex creates the index of spec on table over exprs, or rebuilds it
// when its definition changed (fields edited in indexes.json, or a legacy
// UNIQUE index). SQLite stores the CREATE statement verbatim, so comparing
// it with the statement this binary would run detects changes without
// rebuilding on every sync.
//
// The index is named indexNameForCollection(table, spec) unless another
// object of the schema has that name, ignoring ASCII case as SQLite compares
// names: collection "x" with spec "a_b" and collection "x_a" with spec "b"
// both make idx_collection_x_a_b. It then takes the first name suffixed
// derives from it that is free or already its own.
//
// Guarantees: an index is dropped only when it is this table's under this
// exact name, so no collection drops another's index. built reports that
// the index was created or rebuilt, false for one that was up to date.
// Errors: the driver's, unwrapped; EnsureIndexes names the spec.
// Why a taken name is not an error: sidecars written before this rule hold
// such pairs, and both collections must keep syncing; each keeps its index
// instead of rebuilding it over the other's at every sync.
//
// Time: O(m) when unchanged; O(m + r log r) to build, where m is the number
// of objects of the schema and r the number of rows of the table | Space:
// O(n), where n is the length of the statement.
func (s *storeTx) ensureIndex(ctx context.Context, table, spec, exprs string) (built bool, err error) {
	base := indexNameForCollection(table, spec)
	name := base
	for attempt := 1; ; attempt++ {
		stmt := fmt.Sprintf("CREATE INDEX %s ON %s (%s)", QuoteIdent(name), QuoteIdent(table), exprs)
		var kind, exact, owner, existing string
		err := s.tx.QueryRowContext(ctx, `
			SELECT type, name, tbl_name, COALESCE(sql, '') FROM sqlite_master
			WHERE type IN ('table', 'index', 'view') AND name = ? COLLATE NOCASE
		`, name).Scan(&kind, &exact, &owner, &existing)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			_, err = s.tx.ExecContext(ctx, stmt)
			return err == nil, err
		case err != nil:
			return false, err
		case kind == "index" && exact == name && owner == table:
			if existing == stmt {
				return false, nil
			}
			if _, err := s.tx.ExecContext(ctx, "DROP INDEX "+QuoteIdent(name)); err != nil {
				return false, err
			}
			_, err = s.tx.ExecContext(ctx, stmt)
			return err == nil, err
		}
		name = suffixed(base, table+"\x00"+spec, attempt)
	}
}

// indexExpressions returns the json_extract expression of every field, over
// the payload column of alias (none for the bare column). The CREATE INDEX
// statement and the duplicate detection queries use the same text, so
// SQLite answers those queries from the index instead of parsing every
// payload. A field is a JSON path below the document's root, so a dot
// reaches into a nested object. SQLite stores the index's text in
// sqlite_master, so it is part of the sidecar's format.
//
// Errors: one that names the spec, and wraps nothing, for a spec without
// fields or with a blank one.
//
// Time: O(n) | Space: O(n), where n is the total length of the fields.
func indexExpressions(alias string, spec domain.IndexSpec) ([]string, error) {
	if len(spec.Fields) == 0 {
		return nil, fmt.Errorf("index %s has no fields", spec.Name)
	}
	column := "payload"
	if alias != "" {
		column = alias + ".payload"
	}
	exprs := make([]string, 0, len(spec.Fields))
	for _, field := range spec.Fields {
		if strings.TrimSpace(field) == "" {
			return nil, fmt.Errorf("index %s has empty field", spec.Name)
		}
		exprs = append(exprs, fmt.Sprintf("json_extract(%s, %s)", column, quoteLiteral("$."+field)))
	}
	return exprs, nil
}

// indexNameForCollection is the sidecar index name of a spec of the
// collection whose table is tableName (part of the storage contract read by
// external consumers), unless another object took it first (see
// ensureIndex); with an empty spec name, the prefix shared by every spec's
// index of the table.
func indexNameForCollection(tableName, indexName string) string {
	return "idx_" + tableName + "_" + indexName
}

// quoteLiteral quotes value as an SQL string literal.
//
// Time: O(n) | Space: O(n), where n is the length of value.
func quoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
