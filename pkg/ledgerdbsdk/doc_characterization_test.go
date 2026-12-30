package ledgerdbsdk

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// charCommitHashPattern, charTxHashPattern and charTxIDPattern match a git
// commit hash (40 hex digits), a transaction hash (the 64 hex digits of a
// SHA-256) and a transaction id (a ULID: 26 characters of Crockford's
// base32). Compiled once for charWrite and the tests of this file, and
// read-only: nothing writes them after initialisation.
var (
	charCommitHashPattern = regexp.MustCompile(`\A[0-9a-f]{40}\z`)
	charTxHashPattern     = regexp.MustCompile(`\A[0-9a-f]{64}\z`)
	charTxIDPattern       = regexp.MustCompile(`\A[0-9A-HJKMNP-TV-Z]{26}\z`)
)

// charWrite checks the shape every successful write returns: the git commit
// (40 hex digits), the SHA-256 of the transaction (64 hex digits) and its
// ULID. The values themselves depend on the clock and on random bits.
func charWrite(t *testing.T, what string, result PutResult, err error) PutResult {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if !charCommitHashPattern.MatchString(result.CommitHash) ||
		!charTxHashPattern.MatchString(result.TxHash) ||
		!charTxIDPattern.MatchString(result.TxID) {
		t.Fatalf("%s: result %+v is not a commit hash, a transaction hash and a ULID", what, result)
	}
	return result
}

// charMainHead returns the commit refs/heads/main points to, read from the
// ref files as gitrepo.ReadMainHead reads them, and fails the test when it
// cannot be read.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
func charMainHead(t *testing.T, repoPath string) string {
	t.Helper()
	head, err := gitrepo.ReadMainHead(repoPath)
	if err != nil {
		t.Fatalf("read main: %v", err)
	}
	return head
}

// charLog returns the log of a document with the timestamps checked (set by
// the clock, so only required to be positive) and cleared, so that it
// compares with expected entries. It fails the test when Log fails or an
// entry has no timestamp.
//
// Time: O(b) | Space: O(b), as Client.Log, where b is the size of the
// transactions it reads.
func charLog(t *testing.T, client *Client, collection, docID string) []LogEntry {
	t.Helper()
	entries, err := client.Log(context.Background(), collection, docID)
	if err != nil {
		t.Fatalf("Log %s/%s: %v", collection, docID, err)
	}
	out := make([]LogEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.Timestamp <= 0 {
			t.Fatalf("log entry %+v has no timestamp", entry)
		}
		entry.Timestamp = 0
		out = append(out, entry)
	}
	return out
}

// charGet returns the current version of a document and fails the test when
// Get fails.
//
// Time: O(s) | Space: O(s), as Client.Get, where s is the size of the
// document.
func charGet(t *testing.T, client *Client, collection, docID string) Doc {
	t.Helper()
	doc, err := client.Get(context.Background(), collection, docID)
	if err != nil {
		t.Fatalf("Get %s/%s: %v", collection, docID, err)
	}
	return doc
}

// charOfflineClient returns a client of a new repository with db.yaml of
// layout and mode (newFormatTestRepo), with everything that needs a remote
// turned off (offlineTestConfig), and the path of the repository. The
// client is closed when the test ends.
//
// Time: O(1) | Space: O(1): a fixed set of files to create and read.
func charOfflineClient(t *testing.T, layout domain.StreamLayout, mode domain.HistoryMode) (*Client, string) {
	t.Helper()
	repoPath := newFormatTestRepo(t, layout, mode)
	return newFormatTestClient(t, offlineTestConfig(repoPath)), repoPath
}

// TestDocumentLifecycleResults pins what Put, Patch, Delete, Revert, Get and
// Log return through one history of a document in an append repository:
//
//   - every write returns the commit main now points to, the hash of the
//     transaction and its ULID;
//   - Get returns the canonical JSON (members sorted, no insignificant
//     space) with the hash and id of the last write and op "put"; after a
//     patch the op is "merge", the id is the patch's and the hash is that of
//     the materialized state, not of the patch transaction;
//   - a deleted document is not "not found": Get fails with "document
//     deleted" and a zero Doc;
//   - Revert writes a new transaction: a put of the document as it was at
//     the referenced transaction (by id or by hash), or a delete when the
//     reference is a delete;
//   - Log lists every transaction newest first, each one's ParentHash being
//     the hash of the next, with ops put, patch and delete.
//
// The client builds the use case of each call from its core.Repo, which
// wires a store, codecs, a clock and an id generator into it
// (internal/wire/core). A wrong adapter in one slot (a hasher, the layout,
// the history mode, the patcher) changes these results.
func TestDocumentLifecycleResults(t *testing.T) {
	ctx := context.Background()
	client, repoPath := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)

	result, err := client.Put(ctx, "users", "u1", []byte(`{ "name": "Ada", "n": 1 }`))
	put := charWrite(t, "Put", result, err)
	if head := charMainHead(t, repoPath); put.CommitHash != head {
		t.Fatalf("Put returned commit %s, main is at %s", put.CommitHash, head)
	}
	const first = `{"n":1,"name":"Ada"}`
	if got, want := charGet(t, client, "users", "u1"), (Doc{Payload: json.RawMessage(first), TxHash: put.TxHash, TxID: put.TxID, Op: "put"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after Put = %+v (payload %s), want %+v", got, got.Payload, want)
	}

	result, err = client.Patch(ctx, "users", "u1", []byte(`[{"op":"replace","path":"/n","value":2},{"op":"add","path":"/tags","value":["x"]}]`))
	patch := charWrite(t, "Patch", result, err)
	const patched = `{"n":2,"name":"Ada","tags":["x"]}`
	afterPatch := charGet(t, client, "users", "u1")
	if string(afterPatch.Payload) != patched || afterPatch.TxID != patch.TxID || afterPatch.Op != "merge" {
		t.Fatalf("Get after Patch = %+v (payload %s), want payload %s, the patch's id and op merge", afterPatch, afterPatch.Payload, patched)
	}
	if !charTxHashPattern.MatchString(afterPatch.TxHash) || afterPatch.TxHash == patch.TxHash || afterPatch.TxHash == put.TxHash {
		t.Fatalf("Get after Patch must return the hash of the materialized state, got %s (patch %s)", afterPatch.TxHash, patch.TxHash)
	}
	wantLog := []LogEntry{
		{TxID: patch.TxID, TxHash: patch.TxHash, ParentHash: put.TxHash, Op: "patch"},
		{TxID: put.TxID, TxHash: put.TxHash, ParentHash: "", Op: "put"},
	}
	if got := charLog(t, client, "users", "u1"); !reflect.DeepEqual(got, wantLog) {
		t.Fatalf("Log after Patch =\n %+v\nwant\n %+v", got, wantLog)
	}

	var into struct {
		Name string   `json:"name"`
		N    int      `json:"n"`
		Tags []string `json:"tags"`
	}
	meta, err := client.GetInto(ctx, "users", "u1", &into)
	if err != nil {
		t.Fatalf("GetInto: %v", err)
	}
	if want := (DocMeta{TxHash: afterPatch.TxHash, TxID: patch.TxID, Op: "merge"}); meta != want {
		t.Fatalf("GetInto meta = %+v, want %+v", meta, want)
	}
	if into.Name != "Ada" || into.N != 2 || len(into.Tags) != 1 || into.Tags[0] != "x" {
		t.Fatalf("GetInto target = %+v", into)
	}

	result, err = client.Delete(ctx, "users", "u1")
	del := charWrite(t, "Delete", result, err)
	doc, err := client.Get(ctx, "users", "u1")
	if err == nil || err.Error() != "document deleted" || errors.Is(err, ErrNotFound) {
		t.Fatalf("Get of a deleted document: error = %v, want \"document deleted\" (not ErrNotFound)", err)
	}
	if !reflect.DeepEqual(doc, Doc{}) {
		t.Fatalf("Get of a deleted document returned %+v, want a zero Doc", doc)
	}
	into.Name = "untouched"
	if meta, err := client.GetInto(ctx, "users", "u1", &into); err == nil || err.Error() != "document deleted" || meta != (DocMeta{}) || into.Name != "untouched" {
		t.Fatalf("GetInto of a deleted document = %+v, %v (target %+v)", meta, err, into)
	}

	result, err = client.Revert(ctx, "users", "u1", RevertOptions{TxID: put.TxID})
	revertToPut := charWrite(t, "Revert by id", result, err)
	if got, want := charGet(t, client, "users", "u1"), (Doc{Payload: json.RawMessage(first), TxHash: revertToPut.TxHash, TxID: revertToPut.TxID, Op: "put"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after Revert to the first put = %+v (payload %s), want %+v", got, got.Payload, want)
	}

	result, err = client.Revert(ctx, "users", "u1", RevertOptions{TxHash: patch.TxHash})
	revertToPatch := charWrite(t, "Revert by hash", result, err)
	if got, want := charGet(t, client, "users", "u1"), (Doc{Payload: json.RawMessage(patched), TxHash: revertToPatch.TxHash, TxID: revertToPatch.TxID, Op: "put"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after Revert to the patch = %+v (payload %s), want %+v", got, got.Payload, want)
	}

	result, err = client.Revert(ctx, "users", "u1", RevertOptions{TxID: del.TxID})
	revertToDelete := charWrite(t, "Revert to a delete", result, err)
	if _, err := client.Get(ctx, "users", "u1"); err == nil || err.Error() != "document deleted" {
		t.Fatalf("Get after Revert to the delete: error = %v, want \"document deleted\"", err)
	}

	wantLog = []LogEntry{
		{TxID: revertToDelete.TxID, TxHash: revertToDelete.TxHash, ParentHash: revertToPatch.TxHash, Op: "delete"},
		{TxID: revertToPatch.TxID, TxHash: revertToPatch.TxHash, ParentHash: revertToPut.TxHash, Op: "put"},
		{TxID: revertToPut.TxID, TxHash: revertToPut.TxHash, ParentHash: del.TxHash, Op: "put"},
		{TxID: del.TxID, TxHash: del.TxHash, ParentHash: patch.TxHash, Op: "delete"},
		{TxID: patch.TxID, TxHash: patch.TxHash, ParentHash: put.TxHash, Op: "patch"},
		{TxID: put.TxID, TxHash: put.TxHash, ParentHash: "", Op: "put"},
	}
	if got := charLog(t, client, "users", "u1"); !reflect.DeepEqual(got, wantLog) {
		t.Fatalf("Log of the whole history =\n %+v\nwant\n %+v", got, wantLog)
	}

	// Six writes, six commits: every write moved main, the last one to the
	// commit it returned.
	writes := []PutResult{put, patch, del, revertToPut, revertToPatch, revertToDelete}
	seen := map[string]bool{}
	for _, write := range writes {
		seen[write.CommitHash] = true
	}
	if len(seen) != len(writes) || charMainHead(t, repoPath) != revertToDelete.CommitHash {
		t.Fatalf("expected %d distinct commits ending at main, got %v (main %s)", len(writes), writes, charMainHead(t, repoPath))
	}
	commits, err := process().Git.NewStore(repoPath, gitrepo.StoreOptions{}).ListCommitHashes(ctx, "")
	if err != nil || len(commits) != len(writes) {
		t.Fatalf("append mode must keep one commit per write, got %d (%v)", len(commits), err)
	}
}

// TestPayloadsAreStoredAsCanonicalJSON pins what the client accepts as a
// document and returns from Get: any JSON value (objects, arrays, scalars and
// even null), rewritten in canonical form; PutJSON and PatchJSON marshal a Go
// value first, so the HTML-safe escapes of encoding/json come back as the
// characters themselves; an empty patch is a valid write; the collection and
// the document id are trimmed of surrounding spaces.
//
// The canonicalizer is one of the adapters core.Repo wires into the write
// use cases; the stored bytes are hashed, so a different canonical form
// would change every transaction hash from then on.
func TestPayloadsAreStoredAsCanonicalJSON(t *testing.T) {
	ctx := context.Background()
	client, _ := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)

	payloads := []struct{ in, want string }{
		{` {"b" : [1, 2 ,3], "a" : {"y":null,"x":true}} `, `{"a":{"x":true,"y":null},"b":[1,2,3]}`},
		{`[1, "two", {"k":3}]`, `[1,"two",{"k":3}]`},
		{`1`, `1`},
		{`"s"`, `"s"`},
		{`null`, `null`},
		{`{"s":"\u003ca\u0026b\u003e\u00e9"}`, `{"s":"<a&b>é"}`},
	}
	for _, tc := range payloads {
		result, err := client.Put(ctx, "misc", "doc", []byte(tc.in))
		put := charWrite(t, "Put "+tc.in, result, err)
		if got, want := charGet(t, client, "misc", "doc"), (Doc{Payload: json.RawMessage(tc.want), TxHash: put.TxHash, TxID: put.TxID, Op: "put"}); !reflect.DeepEqual(got, want) {
			t.Fatalf("Get after Put(%s) = %+v (payload %s), want payload %s", tc.in, got, got.Payload, tc.want)
		}
	}

	result, err := client.PutJSON(ctx, "misc", "json", map[string]any{"b": 1, "a": "<x&y>", "nested": []int{2, 1}})
	charWrite(t, "PutJSON", result, err)
	if got := charGet(t, client, "misc", "json"); string(got.Payload) != `{"a":"<x&y>","b":1,"nested":[2,1]}` {
		t.Fatalf("Get after PutJSON = %s", got.Payload)
	}
	result, err = client.PatchJSON(ctx, "misc", "json", []map[string]any{{"op": "add", "path": "/done", "value": true}, {"op": "remove", "path": "/b"}})
	patch := charWrite(t, "PatchJSON", result, err)
	if got := charGet(t, client, "misc", "json"); string(got.Payload) != `{"a":"<x&y>","done":true,"nested":[2,1]}` || got.Op != "merge" || got.TxID != patch.TxID {
		t.Fatalf("Get after PatchJSON = %+v (payload %s)", got, got.Payload)
	}

	// A patch without operations is still a transaction.
	result, err = client.Patch(ctx, "misc", "json", []byte(`[]`))
	empty := charWrite(t, "empty Patch", result, err)
	if got := charGet(t, client, "misc", "json"); string(got.Payload) != `{"a":"<x&y>","done":true,"nested":[2,1]}` || got.TxID != empty.TxID {
		t.Fatalf("Get after an empty patch = %+v (payload %s)", got, got.Payload)
	}
	if log := charLog(t, client, "misc", "json"); len(log) != 3 || log[0].Op != "patch" || log[0].TxHash != empty.TxHash {
		t.Fatalf("an empty patch must be logged as a patch, got %+v", log)
	}

	// Names are trimmed, and a collection may hold inner spaces and capitals.
	result, err = client.Put(ctx, "  Team Notes ", "\tn1\n", []byte(`{}`))
	charWrite(t, "Put with spaces around the names", result, err)
	if got := charGet(t, client, "Team Notes", "n1"); string(got.Payload) != `{}` {
		t.Fatalf("Get of the trimmed names = %s", got.Payload)
	}
	var null any = "untouched"
	result, err = client.Put(ctx, "misc", "null", []byte(`null`))
	charWrite(t, "Put null", result, err)
	if _, err := client.GetInto(ctx, "misc", "null", &null); err != nil || null != nil {
		t.Fatalf("GetInto of a null document = %v, target %v; want the target set to nil", err, null)
	}
}

// TestMissingAndDeletedDocumentErrors pins the two "no document" answers of
// the client. A document that never existed is ErrNotFound itself (not
// wrapped) from Get, GetInto, Patch, Delete, Revert, Log and LogPaginated. A
// deleted document is a different, unexported error with the text "document
// deleted" from Get, Patch and Delete, while Log, LogPaginated and Revert
// still work on it; for a deleted document the patch is not even parsed.
//
// Only "not found" and "invalid cursor" are translated to SDK errors by the
// client; code that rebuilds the translation from a table could map "deleted"
// to ErrNotFound or wrap ErrNotFound, and callers comparing with == or
// reading the text would break.
func TestMissingAndDeletedDocumentErrors(t *testing.T) {
	ctx := context.Background()
	client, _ := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, client, "users", "gone", "other")
	result, err := client.Delete(ctx, "users", "gone")
	del := charWrite(t, "Delete", result, err)

	var target map[string]any
	missing := map[string]func(collection, docID string) error{
		"Get":          func(c, d string) error { _, err := client.Get(ctx, c, d); return err },
		"GetInto":      func(c, d string) error { _, err := client.GetInto(ctx, c, d, &target); return err },
		"Patch":        func(c, d string) error { _, err := client.Patch(ctx, c, d, []byte(`[]`)); return err },
		"PatchJSON":    func(c, d string) error { _, err := client.PatchJSON(ctx, c, d, []any{}); return err },
		"Delete":       func(c, d string) error { _, err := client.Delete(ctx, c, d); return err },
		"Revert":       func(c, d string) error { _, err := client.Revert(ctx, c, d, RevertOptions{TxID: "x"}); return err },
		"Log":          func(c, d string) error { _, err := client.Log(ctx, c, d); return err },
		"LogPaginated": func(c, d string) error { _, err := client.LogPaginated(ctx, c, d, LogOptions{Limit: 1}); return err },
	}
	for name, call := range missing {
		// A document id that was never written, and a collection that does
		// not exist at all.
		for _, id := range [][2]string{{"users", "never"}, {"nowhere", "never"}} {
			if err := call(id[0], id[1]); err != ErrNotFound {
				t.Errorf("%s of %s/%s: error = %v, want ErrNotFound itself", name, id[0], id[1], err)
			}
		}
	}
	if target != nil {
		t.Fatalf("GetInto of a missing document must not touch its target, got %v", target)
	}
	if got, err := client.Patch(ctx, "users", "never", []byte(`{not json`)); err != ErrNotFound || got != (PutResult{}) {
		t.Fatalf("Patch of a missing document reports the document before the patch: %+v, %v", got, err)
	}

	deleted := map[string]func() error{
		"Get":     func() error { _, err := client.Get(ctx, "users", "gone"); return err },
		"GetInto": func() error { _, err := client.GetInto(ctx, "users", "gone", &target); return err },
		"Patch":   func() error { _, err := client.Patch(ctx, "users", "gone", []byte(`[]`)); return err },
		"Patch with invalid JSON": func() error {
			_, err := client.Patch(ctx, "users", "gone", []byte(`{not json`))
			return err
		},
		"Delete": func() error { _, err := client.Delete(ctx, "users", "gone"); return err },
	}
	for name, call := range deleted {
		err := call()
		if err == nil || err.Error() != "document deleted" {
			t.Errorf("%s of a deleted document: error = %v, want \"document deleted\"", name, err)
			continue
		}
		for _, sentinel := range []error{ErrNotFound, ErrInvalidJSON, ErrInvalidPatch} {
			if errors.Is(err, sentinel) {
				t.Errorf("%s of a deleted document must not match %v", name, sentinel)
			}
		}
	}

	// The history of a deleted document stays readable and it can be put
	// again or reverted.
	log := charLog(t, client, "users", "gone")
	if len(log) != 2 || log[0].Op != "delete" || log[0].TxHash != del.TxHash || log[1].Op != "put" {
		t.Fatalf("Log of a deleted document = %+v", log)
	}
	page, err := client.LogPaginated(ctx, "users", "gone", LogOptions{Limit: 1})
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Op != "delete" || page.NextCursor == "" {
		t.Fatalf("LogPaginated of a deleted document = %+v, %v", page, err)
	}
	result, err = client.Revert(ctx, "users", "gone", RevertOptions{TxHash: log[1].TxHash})
	charWrite(t, "Revert of a deleted document", result, err)
	if got := charGet(t, client, "users", "gone"); string(got.Payload) != `{"id":"gone"}` {
		t.Fatalf("Get after reverting the delete = %s", got.Payload)
	}
}

// TestDocumentInputErrors pins the errors for arguments the client rejects
// before it reads the repository, their texts and their order: collection
// ("collection is required", "invalid collection name"), document id ("doc
// id is required"), then the payload ("payload is required") or the
// transaction reference of Revert ("tx id or tx hash is required", "tx id
// and tx hash cannot be used together"). None of them matches an exported
// sentinel, so callers can only show the text.
//
// The seven calls share these checks: each use case runs locate
// (internal/app/doc), which checks the collection, the document id, then
// the use case's own check (the payload, or the reference of Revert). A
// change there changes an order or a text for every call at once.
func TestDocumentInputErrors(t *testing.T) {
	ctx := context.Background()
	client, _ := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, client, "users", "u1")

	calls := map[string]func(collection, docID string) error{
		"Get":          func(c, d string) error { _, err := client.Get(ctx, c, d); return err },
		"Put":          func(c, d string) error { _, err := client.Put(ctx, c, d, nil); return err },
		"Patch":        func(c, d string) error { _, err := client.Patch(ctx, c, d, nil); return err },
		"Delete":       func(c, d string) error { _, err := client.Delete(ctx, c, d); return err },
		"Revert":       func(c, d string) error { _, err := client.Revert(ctx, c, d, RevertOptions{}); return err },
		"Log":          func(c, d string) error { _, err := client.Log(ctx, c, d); return err },
		"LogPaginated": func(c, d string) error { _, err := client.LogPaginated(ctx, c, d, LogOptions{Cursor: "!"}); return err },
	}
	arguments := []struct{ collection, docID, want string }{
		{"", "", "collection is required"},
		{" \t", "u1", "collection is required"},
		{"a/b", "", "invalid collection name"},
		{`a\b`, "u1", "invalid collection name"},
		{"..", "u1", "invalid collection name"},
		{"tab\tname", "u1", "invalid collection name"},
		{strings.Repeat("c", 129), "u1", "invalid collection name"},
		{"users", "", "doc id is required"},
		{"users", " \n", "doc id is required"},
	}
	for name, call := range calls {
		for _, tc := range arguments {
			err := call(tc.collection, tc.docID)
			if err == nil || err.Error() != tc.want {
				t.Errorf("%s(%q, %q): error = %v, want %q", name, tc.collection, tc.docID, err, tc.want)
				continue
			}
			for _, sentinel := range []error{ErrNotFound, ErrInvalidJSON, ErrInvalidPatch, ErrInvalidCursor} {
				if errors.Is(err, sentinel) {
					t.Errorf("%s(%q, %q): %v must not match %v", name, tc.collection, tc.docID, err, sentinel)
				}
			}
		}
	}

	for _, payload := range [][]byte{nil, {}} {
		if _, err := client.Put(ctx, "users", "u1", payload); err == nil || err.Error() != "payload is required" {
			t.Errorf("Put without payload: error = %v", err)
		}
		if _, err := client.Patch(ctx, "users", "u1", payload); err == nil || err.Error() != "payload is required" {
			t.Errorf("Patch without payload: error = %v", err)
		}
	}
	// An empty patch of a missing document: the payload is checked first.
	if _, err := client.Patch(ctx, "users", "never", nil); err == nil || err.Error() != "payload is required" {
		t.Errorf("Patch without payload of a missing document: error = %v", err)
	}

	references := []struct {
		opts RevertOptions
		want string
	}{
		{RevertOptions{}, "tx id or tx hash is required"},
		{RevertOptions{TxID: " ", TxHash: "\t"}, "tx id or tx hash is required"},
		{RevertOptions{TxID: "a", TxHash: "b"}, "tx id and tx hash cannot be used together"},
		{RevertOptions{TxID: "01ARZ3NDEKTSV4RRFFQ69G5FAV"}, "transaction not found"},
		{RevertOptions{TxHash: strings.Repeat("0", 64)}, "transaction not found"},
	}
	for _, tc := range references {
		// The reference is checked before the document is looked up, except
		// for "transaction not found", which needs the document's history.
		for _, docID := range []string{"u1", "never"} {
			want := tc.want
			if docID == "never" && want == "transaction not found" {
				want = ErrNotFound.Error()
			}
			if _, err := client.Revert(ctx, "users", docID, tc.opts); err == nil || err.Error() != want {
				t.Errorf("Revert(%s, %+v): error = %v, want %q", docID, tc.opts, err, want)
			}
		}
	}
	// A reference is trimmed like the other arguments.
	log := charLog(t, client, "users", "u1")
	result, err := client.Revert(ctx, "users", "u1", RevertOptions{TxID: "  " + log[0].TxID + "\n"})
	charWrite(t, "Revert with spaces around the id", result, err)
}

// TestInvalidJSONAndPatchErrors pins which exported error each kind of bad
// input matches and the stable start of its message: text that is not JSON
// (or has a duplicate member, or trailing data) is ErrInvalidJSON for Put and
// Patch, "invalid JSON: canonicalize json: ..."; JSON that is not a patch
// document is ErrInvalidPatch, "invalid patch: decode patch: ..."; a patch
// that does not apply is ErrInvalidPatch, "invalid patch: apply patch: ...".
// Nothing is written by a failed call. PutJSON, PatchJSON and GetInto return
// the encoding/json error of the Go value as it is.
//
// The remainder of each message comes from the JSON libraries and is not
// pinned. Two layers add the prefixes: the use case the first part
// ("invalid JSON: ", "invalid patch: "), its adapter the second
// ("canonicalize json: " from canonicaljson; "decode patch: " and
// "apply patch: " from jsonpatch). A change to either changes what a
// caller reads.
func TestInvalidJSONAndPatchErrors(t *testing.T) {
	ctx := context.Background()
	client, repoPath := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	result, err := client.Put(ctx, "users", "u1", []byte(`{"name":"Ada"}`))
	charWrite(t, "Put", result, err)
	head := charMainHead(t, repoPath)

	check := func(what string, err error, sentinel error, prefix string) {
		t.Helper()
		if err == nil || !errors.Is(err, sentinel) || !strings.HasPrefix(err.Error(), prefix) || len(err.Error()) == len(prefix) {
			t.Errorf("%s: error = %v, want one matching %q that starts with %q", what, err, sentinel, prefix)
			return
		}
		for _, other := range []error{ErrInvalidJSON, ErrInvalidPatch, ErrNotFound, ErrSchemaViolation} {
			if other != sentinel && errors.Is(err, other) {
				t.Errorf("%s: %v must not match %q", what, err, other)
			}
		}
	}
	for _, payload := range []string{`{bad`, `{"a":1,"a":2}`, `{"a":1}{"b":2}`, "\ufeff{}", `{"a":01}`, `nul`} {
		_, err := client.Put(ctx, "users", "u1", []byte(payload))
		check("Put "+payload, err, ErrInvalidJSON, "invalid JSON: canonicalize json: ")
		_, err = client.Put(ctx, "users", "new", []byte(payload))
		check("Put of a new document "+payload, err, ErrInvalidJSON, "invalid JSON: canonicalize json: ")
		_, err = client.Patch(ctx, "users", "u1", []byte(payload))
		check("Patch "+payload, err, ErrInvalidJSON, "invalid JSON: canonicalize json: ")
	}
	for _, patch := range []string{`{"op":"remove","path":"/name"}`, `"remove"`, `[1]`} {
		_, err := client.Patch(ctx, "users", "u1", []byte(patch))
		check("Patch "+patch, err, ErrInvalidPatch, "invalid patch: decode patch: ")
	}
	for _, patch := range []string{
		`[{"op":"remove","path":"/missing"}]`,
		`[{"op":"replace","path":"/missing","value":1}]`,
		`[{"op":"test","path":"/name","value":"Grace"}]`,
		`[{"op":"add","path":"/a/b/c","value":1}]`,
	} {
		_, err := client.Patch(ctx, "users", "u1", []byte(patch))
		check("Patch "+patch, err, ErrInvalidPatch, "invalid patch: apply patch: ")
	}
	// Which of the two steps rejects an unknown operation is the patch
	// library's business.
	_, err = client.Patch(ctx, "users", "u1", []byte(`[{"op":"bogus","path":"/name"}]`))
	check("Patch with an unknown operation", err, ErrInvalidPatch, "invalid patch: ")

	if got := charMainHead(t, repoPath); got != head {
		t.Fatalf("a rejected write moved main from %s to %s", head, got)
	}
	if _, err := client.Get(ctx, "users", "new"); err != ErrNotFound {
		t.Fatalf("a rejected Put created the document: %v", err)
	}
	if got := charGet(t, client, "users", "u1"); string(got.Payload) != `{"name":"Ada"}` {
		t.Fatalf("a rejected write changed the document: %s", got.Payload)
	}

	var unsupported *json.UnsupportedTypeError
	if _, err := client.PutJSON(ctx, "users", "u1", make(chan int)); !errors.As(err, &unsupported) || err.Error() != "json: unsupported type: chan int" {
		t.Fatalf("PutJSON of a channel: error = %v", err)
	}
	if _, err := client.PatchJSON(ctx, "users", "u1", make(chan int)); !errors.As(err, &unsupported) || err.Error() != "json: unsupported type: chan int" {
		t.Fatalf("PatchJSON of a channel: error = %v", err)
	}
	var wrongType struct {
		Name int `json:"name"`
	}
	var mismatch *json.UnmarshalTypeError
	if meta, err := client.GetInto(ctx, "users", "u1", &wrongType); !errors.As(err, &mismatch) || meta != (DocMeta{}) {
		t.Fatalf("GetInto a target of the wrong type = %+v, %v; want a zero DocMeta and a *json.UnmarshalTypeError", meta, err)
	}
}

// charLogCursor encodes a document log cursor the way the client emits it:
// unpadded URL-safe base64 of the JSON object {"v","ts","h","n"}, here
// formatted from format and args, so a test can also build cursors the
// client never emits.
//
// Time: O(n) | Space: O(n), where n is the length of the formatted JSON.
func charLogCursor(format string, args ...any) string {
	return base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(format, args...)))
}

// TestLogPaginationAndCursorFormat pins LogPaginated on a document with five
// transactions: pages are cut newest first; NextCursor is empty when the page
// is short or its last entry is the first transaction of the document; a
// limit of zero or less means 100. It also pins the cursor itself, which
// applications store between calls: unpadded URL-safe base64 of
// {"v":2,"ts":<timestamp>,"h":"<tx hash>","n":"<timestamp>_<op>.txpb"} for
// the last entry of the page; a version 1 cursor ({"v","ts","h"}, emitted by
// earlier releases) is still accepted; anything that cannot be decoded, has
// another version, lacks the hash, names a path, or anchors on a transaction
// the document does not have is ErrInvalidCursor itself, with no detail; a
// missing document is reported before a bad cursor.
//
// A cursor issued before an upgrade must keep working after it, whatever
// changes in the pagination code (docapp.LogService.LogPaginated) or in the
// client's error translation (mapDocErr).
func TestLogPaginationAndCursorFormat(t *testing.T) {
	ctx := context.Background()
	client, _ := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	for i, write := range []string{`{"v":0}`, `[{"op":"replace","path":"/v","value":1}]`, `{"v":2}`, `[{"op":"replace","path":"/v","value":3}]`, `{"v":4}`} {
		var result PutResult
		var err error
		if i%2 == 0 {
			result, err = client.Put(ctx, "users", "u1", []byte(write))
		} else {
			result, err = client.Patch(ctx, "users", "u1", []byte(write))
		}
		charWrite(t, "write "+write, result, err)
	}
	log, err := client.Log(ctx, "users", "u1")
	if err != nil || len(log) != 5 {
		t.Fatalf("Log = %d entries, %v; want 5", len(log), err)
	}
	cursorOf := func(entry LogEntry) string {
		return charLogCursor(`{"v":2,"ts":%d,"h":%q,"n":"%d_%s.txpb"}`, entry.Timestamp, entry.TxHash, entry.Timestamp, entry.Op)
	}
	page := func(opts LogOptions) LogPage {
		t.Helper()
		got, err := client.LogPaginated(ctx, "users", "u1", opts)
		if err != nil {
			t.Fatalf("LogPaginated(%+v): %v", opts, err)
		}
		return got
	}

	if got, want := page(LogOptions{Limit: 2}), (LogPage{Entries: log[0:2], NextCursor: cursorOf(log[1])}); !reflect.DeepEqual(got, want) {
		t.Fatalf("page 1 =\n %+v\nwant\n %+v", got, want)
	}
	if got, want := page(LogOptions{Limit: 2, Cursor: cursorOf(log[1])}), (LogPage{Entries: log[2:4], NextCursor: cursorOf(log[3])}); !reflect.DeepEqual(got, want) {
		t.Fatalf("page 2 =\n %+v\nwant\n %+v", got, want)
	}
	if got, want := page(LogOptions{Limit: 2, Cursor: cursorOf(log[3])}), (LogPage{Entries: log[4:5]}); !reflect.DeepEqual(got, want) {
		t.Fatalf("page 3 =\n %+v\nwant\n %+v", got, want)
	}
	// A full page that ends at the first transaction has no next cursor; one
	// that ends before it has.
	if got, want := page(LogOptions{Limit: 5}), (LogPage{Entries: log}); !reflect.DeepEqual(got, want) {
		t.Fatalf("page of the whole log =\n %+v\nwant\n %+v", got, want)
	}
	if got, want := page(LogOptions{Limit: 4}), (LogPage{Entries: log[0:4], NextCursor: cursorOf(log[3])}); !reflect.DeepEqual(got, want) {
		t.Fatalf("page of four =\n %+v\nwant\n %+v", got, want)
	}
	for _, limit := range []int{0, -1} {
		if got, want := page(LogOptions{Limit: limit}), (LogPage{Entries: log}); !reflect.DeepEqual(got, want) {
			t.Fatalf("page with limit %d =\n %+v\nwant\n %+v", limit, got, want)
		}
	}
	// A cursor on the first transaction: an empty page, not an error.
	if got := page(LogOptions{Limit: 2, Cursor: cursorOf(log[4])}); len(got.Entries) != 0 || got.Entries == nil || got.NextCursor != "" {
		t.Fatalf("page after the first transaction = %#v, want an empty, non-nil list and no cursor", got)
	}

	// Cursors of earlier releases and cursors without a file name resume by
	// hash.
	for _, cursor := range []string{
		charLogCursor(`{"v":1,"ts":%d,"h":%q}`, log[1].Timestamp, log[1].TxHash),
		charLogCursor(`{"v":1,"ts":0,"h":%q,"n":"../ignored"}`, log[1].TxHash),
		charLogCursor(`{"v":2,"ts":%d,"h":%q}`, log[1].Timestamp, log[1].TxHash),
		charLogCursor(`{"v":2,"h":%q,"n":"0_put.txpb"}`, log[1].TxHash),
	} {
		if got, want := page(LogOptions{Limit: 2, Cursor: cursor}), (LogPage{Entries: log[2:4], NextCursor: cursorOf(log[3])}); !reflect.DeepEqual(got, want) {
			raw, _ := base64.RawURLEncoding.DecodeString(cursor)
			t.Fatalf("page after cursor %s =\n %+v\nwant\n %+v", raw, got, want)
		}
	}

	invalid := map[string]string{
		"not base64":         "!!!",
		"padded base64":      base64.URLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"v":1,"h":%q}`, log[1].TxHash))) + "=",
		"not JSON":           charLogCursor(`not json`),
		"version 0":          charLogCursor(`{"h":%q}`, log[1].TxHash),
		"version 3":          charLogCursor(`{"v":3,"ts":1,"h":%q}`, log[1].TxHash),
		"no hash":            charLogCursor(`{"v":1,"ts":1}`),
		"name with a slash":  charLogCursor(`{"v":2,"h":%q,"n":"../%d_put.txpb"}`, log[1].TxHash, log[1].Timestamp),
		"name is dot dot":    charLogCursor(`{"v":2,"h":%q,"n":".."}`, log[1].TxHash),
		"unknown hash":       charLogCursor(`{"v":1,"ts":1,"h":%q}`, strings.Repeat("0", 64)),
		"unknown hash at v2": charLogCursor(`{"v":2,"ts":%d,"h":%q,"n":"%d_%s.txpb"}`, log[1].Timestamp, strings.Repeat("0", 64), log[1].Timestamp, log[1].Op),
	}
	for name, cursor := range invalid {
		got, err := client.LogPaginated(ctx, "users", "u1", LogOptions{Limit: 2, Cursor: cursor})
		if err != ErrInvalidCursor || !reflect.DeepEqual(got, LogPage{}) {
			t.Errorf("%s: LogPaginated = %+v, %v; want a zero page and ErrInvalidCursor itself", name, got, err)
		}
		if _, err := client.LogPaginated(ctx, "users", "never", LogOptions{Limit: 2, Cursor: cursor}); err != ErrNotFound {
			t.Errorf("%s on a missing document: error = %v, want ErrNotFound", name, err)
		}
	}
}

// TestAmendModeDocumentResults pins the same calls in an amend repository,
// where a document keeps only its current transaction: Log has one entry
// with no parent; a patch is stored as a "merge" (the whole document), so Get
// returns the hash the patch returned; a transaction that was replaced cannot
// be reverted to ("transaction not found"); main keeps one commit however
// many writes were made.
//
// The history mode reaches each write through the client's wiring twice
// (the mode the client asks core.Repo to build each write use case with,
// and the store options New gives core.Process.Repo); wiring only one of
// them gives an append chain inside a single-commit history or the reverse.
func TestAmendModeDocumentResults(t *testing.T) {
	ctx := context.Background()
	client, repoPath := charOfflineClient(t, domain.StreamLayoutFlat, domain.HistoryModeAmend)

	result, err := client.Put(ctx, "users", "u1", []byte(`{"n":1}`))
	put := charWrite(t, "Put", result, err)
	if got, want := charLog(t, client, "users", "u1"), []LogEntry{{TxID: put.TxID, TxHash: put.TxHash, Op: "put"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Log after Put = %+v, want %+v", got, want)
	}

	result, err = client.Patch(ctx, "users", "u1", []byte(`[{"op":"replace","path":"/n","value":2}]`))
	patch := charWrite(t, "Patch", result, err)
	if got, want := charGet(t, client, "users", "u1"), (Doc{Payload: json.RawMessage(`{"n":2}`), TxHash: patch.TxHash, TxID: patch.TxID, Op: "merge"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after Patch = %+v (payload %s), want %+v", got, got.Payload, want)
	}
	if got, want := charLog(t, client, "users", "u1"), []LogEntry{{TxID: patch.TxID, TxHash: patch.TxHash, Op: "merge"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Log after Patch = %+v, want %+v", got, want)
	}
	if page, err := client.LogPaginated(ctx, "users", "u1", LogOptions{Limit: 1}); err != nil || len(page.Entries) != 1 || page.NextCursor != "" {
		t.Fatalf("LogPaginated = %+v, %v; want one entry and no cursor", page, err)
	}

	for _, opts := range []RevertOptions{{TxID: put.TxID}, {TxHash: put.TxHash}} {
		if _, err := client.Revert(ctx, "users", "u1", opts); err == nil || err.Error() != "transaction not found" {
			t.Fatalf("Revert(%+v) to a replaced transaction: error = %v, want \"transaction not found\"", opts, err)
		}
	}
	result, err = client.Revert(ctx, "users", "u1", RevertOptions{TxID: patch.TxID})
	revert := charWrite(t, "Revert to the current transaction", result, err)
	if got, want := charGet(t, client, "users", "u1"), (Doc{Payload: json.RawMessage(`{"n":2}`), TxHash: revert.TxHash, TxID: revert.TxID, Op: "put"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("Get after Revert = %+v (payload %s), want %+v", got, got.Payload, want)
	}

	result, err = client.Delete(ctx, "users", "u1")
	del := charWrite(t, "Delete", result, err)
	if got, want := charLog(t, client, "users", "u1"), []LogEntry{{TxID: del.TxID, TxHash: del.TxHash, Op: "delete"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Log after Delete = %+v, want %+v", got, want)
	}
	if _, err := client.Get(ctx, "users", "u1"); err == nil || err.Error() != "document deleted" {
		t.Fatalf("Get after Delete: error = %v", err)
	}

	if head := charMainHead(t, repoPath); head != del.CommitHash {
		t.Fatalf("main = %s, want the commit of the last write %s", head, del.CommitHash)
	}
	commits, err := process().Git.NewStore(repoPath, gitrepo.StoreOptions{}).ListCommitHashes(ctx, "")
	if err != nil || len(commits) != 1 || commits[0] != del.CommitHash {
		t.Fatalf("amend mode must keep a single commit, got %v (%v)", commits, err)
	}
}

// TestSchemaEnforcementThroughTheClient pins that Put, Patch and Revert of
// the client validate the resulting document when the collection enforces
// its schema: a violation matches ErrSchemaViolation, reads "document
// violates collection schema (<collection>): <path>: <reason>" and writes
// nothing; an accepted document records the schema version "sha256:" plus 16
// hex digits of the schema's SHA-256, visible in the index; a collection that
// does not enforce accepts anything and records no version.
//
// core.Repo attaches the validator by hand to three of the four write use
// cases (put, patch and revert; a delete writes no document): one left
// without it writes documents that violate the schema silently.
func TestSchemaEnforcementThroughTheClient(t *testing.T) {
	ctx := context.Background()
	client, repoPath := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	const schema = `{"type":"object","required":["title"],"properties":{"title":{"type":"string"}}}`
	store := process().Git.NewStore(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.WriteSchema(ctx, "tasks", []byte(schema), nil); err != nil {
		t.Fatalf("write schema: %v", err)
	}

	// Not enforced yet: a document without title is accepted.
	result, err := client.Put(ctx, "tasks", "t1", []byte(`{"n":1}`))
	loose := charWrite(t, "Put before enforcement", result, err)
	result, err = client.Put(ctx, "tasks", "t1", []byte(`{"title":"a"}`))
	charWrite(t, "Put before enforcement", result, err)

	if err := store.WriteCollectionPolicy(ctx, "tasks", domain.CollectionPolicy{EnforceSchema: true}); err != nil {
		t.Fatalf("write policy: %v", err)
	}
	head := charMainHead(t, repoPath)
	const missingTitle = "document violates collection schema (tasks): /: missing properties: 'title'"
	violations := map[string]func() error{
		"Put": func() error { _, err := client.Put(ctx, "tasks", "t2", []byte(`{"n":1}`)); return err },
		"Patch": func() error {
			_, err := client.Patch(ctx, "tasks", "t1", []byte(`[{"op":"remove","path":"/title"}]`))
			return err
		},
		"Revert": func() error { _, err := client.Revert(ctx, "tasks", "t1", RevertOptions{TxID: loose.TxID}); return err },
	}
	for name, call := range violations {
		err := call()
		if err == nil || !errors.Is(err, ErrSchemaViolation) || err.Error() != missingTitle {
			t.Errorf("%s of a violating document: error = %v, want %q matching ErrSchemaViolation", name, err, missingTitle)
		}
	}
	if _, err := client.Put(ctx, "tasks", "t2", []byte(`{"title":7}`)); !errors.Is(err, ErrSchemaViolation) ||
		err.Error() != "document violates collection schema (tasks): /title: expected string, but got number" {
		t.Errorf("Put of a title of the wrong type: error = %v", err)
	}
	if got := charMainHead(t, repoPath); got != head {
		t.Fatalf("a schema violation moved main from %s to %s", head, got)
	}

	result, err = client.Put(ctx, "tasks", "t2", []byte(`{"title":"b"}`))
	charWrite(t, "Put of a valid document", result, err)
	result, err = client.Put(ctx, "notes", "n1", []byte(`{"n":1}`))
	charWrite(t, "Put into a collection without schema", result, err)

	if err := client.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	if _, err := client.SyncIndex(ctx); err != nil {
		t.Fatalf("SyncIndex: %v", err)
	}
	sum := sha256.Sum256([]byte(schema))
	wantVersion := "sha256:" + hex.EncodeToString(sum[:])[:16]
	for id, want := range map[[2]string]string{{"tasks", "t2"}: wantVersion, {"tasks", "t1"}: "", {"notes", "n1"}: ""} {
		indexed, err := client.GetIndexed(ctx, id[0], id[1])
		if err != nil || indexed.SchemaVersion != want {
			t.Errorf("schema version of %s/%s = %q, %v; want %q", id[0], id[1], indexed.SchemaVersion, err, want)
		}
	}
}

// TestCanceledContextErrors pins what each call returns when its context is
// already canceled: context.Canceled itself from the document calls, Sync and
// Fetch; the same error behind "inspect repository: " from Doctor, "count
// objects: " from Maintain and "ping sqlite: " from OpenIndex, which leaves
// the index closed.
//
// Every I/O function takes a context (docs/refactor/PLAN.md, section 5);
// these are the places where the client stops on a canceled one, and where
// the cause must stay reachable with errors.Is.
func TestCanceledContextErrors(t *testing.T) {
	client, _ := charOfflineClient(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, client, "users", "u1")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	plain := map[string]func() error{
		"Get":          func() error { _, err := client.Get(ctx, "users", "u1"); return err },
		"Put":          func() error { _, err := client.Put(ctx, "users", "u1", []byte(`{}`)); return err },
		"Patch":        func() error { _, err := client.Patch(ctx, "users", "u1", []byte(`[]`)); return err },
		"Delete":       func() error { _, err := client.Delete(ctx, "users", "u1"); return err },
		"Log":          func() error { _, err := client.Log(ctx, "users", "u1"); return err },
		"LogPaginated": func() error { _, err := client.LogPaginated(ctx, "users", "u1", LogOptions{}); return err },
		"Sync":         func() error { _, err := client.Sync(ctx, SyncOptions{}); return err },
		"Fetch":        func() error { return client.Fetch(ctx) },
	}
	for name, call := range plain {
		if err := call(); err != context.Canceled {
			t.Errorf("%s with a canceled context: error = %v, want context.Canceled itself", name, err)
		}
	}

	wrapped := map[string]func() error{
		"inspect repository: context canceled": func() error { _, err := client.Doctor(ctx); return err },
		"count objects: context canceled":      func() error { _, err := client.Maintain(ctx, MaintainOptions{}); return err },
		"ping sqlite: context canceled":        func() error { return client.OpenIndex(ctx) },
	}
	for want, call := range wrapped {
		if err := call(); err == nil || err.Error() != want || !errors.Is(err, context.Canceled) {
			t.Errorf("error = %v, want %q wrapping context.Canceled", err, want)
		}
	}
	if _, err := client.DB(); err != ErrIndexNotOpen {
		t.Fatalf("a failed OpenIndex must leave the index closed, DB() = %v", err)
	}
	if got := charGet(t, client, "users", "u1"); string(got.Payload) != `{"id":"u1"}` {
		t.Fatalf("a canceled write changed the document: %s", got.Payload)
	}
}
