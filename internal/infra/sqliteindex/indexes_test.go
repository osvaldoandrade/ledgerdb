package sqliteindex

import (
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestIndexNamesThatCollideKeepEachCollectionsIndex checks the third naming
// collision. Collection "x" with spec "a_b" and collection "x_a" with spec
// "b" both make idx_collection_x_a_b: the first keeps that name, the second
// gets it with a hash suffix, and neither drops the other's index, in this
// sync or the next (each sync used to rebuild one over the other, so one of
// them always ended without its index). Two specs of one collection whose
// names differ only in case get an index each too (the second used to fail
// with "already exists").
func TestIndexNamesThatCollideKeepEachCollectionsIndex(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "index.db"), OpenOptions{Fast: true})
	sync := func() {
		t.Helper()
		writeDocs(t, store, "x", []domain.IndexSpec{{Name: "a_b", Fields: []string{"a"}}}, map[string]string{"d1": `{"a":1}`}, nil)
		writeDocs(t, store, "x_a", []domain.IndexSpec{{Name: "b", Fields: []string{"b"}}}, map[string]string{"d1": `{"b":1}`}, nil)
		writeDocs(t, store, "users", []domain.IndexSpec{
			{Name: "by_email", Fields: []string{"email"}},
			{Name: "By_Email", Fields: []string{"email", "org"}},
		}, map[string]string{"u1": `{"email":"a"}`}, nil)
	}
	const query = "SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx!_%' ESCAPE '!' ORDER BY name"
	const want = `idx_collection_users_By_Email_738c8139|collection_users|CREATE INDEX "idx_collection_users_By_Email_738c8139" ON "collection_users" (json_extract(payload, '$.email'), json_extract(payload, '$.org'))
idx_collection_users_by_email|collection_users|CREATE INDEX "idx_collection_users_by_email" ON "collection_users" (json_extract(payload, '$.email'))
idx_collection_x_a_b|collection_x|CREATE INDEX "idx_collection_x_a_b" ON "collection_x" (json_extract(payload, '$.a'))
idx_collection_x_a_b_125e835e|collection_x_a|CREATE INDEX "idx_collection_x_a_b_125e835e" ON "collection_x_a" (json_extract(payload, '$.b'))
`
	sync()
	testutil.EqualText(t, "indexes after the first sync", charRows(t, store.DB(), query), want)
	rootpages := charRows(t, store.DB(), "SELECT name, rootpage FROM sqlite_master WHERE type = 'index' ORDER BY name")

	sync()
	testutil.EqualText(t, "indexes after the second sync", charRows(t, store.DB(), query), want)
	testutil.EqualText(t, "root pages after the second sync (no index rebuilt)",
		charRows(t, store.DB(), "SELECT name, rootpage FROM sqlite_master WHERE type = 'index' ORDER BY name"), rootpages)
}
