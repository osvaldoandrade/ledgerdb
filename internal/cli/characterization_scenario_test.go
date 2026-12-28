package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
)

// charTaskSchema is the JSON Schema the scenarios apply to the collection
// tasks: it requires a title, which is what an enforced schema rejects in
// TestCharacterizationLocalScenario.
const charTaskSchema = `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "required": ["title"],
  "properties": {
    "title": {"type": "string"},
    "status": {"type": "string"}
  }
}
`

// charManifestFraction matches a created_at with a fraction of a second.
// Read-only; compiled once for every charInit.
var charManifestFraction = regexp.MustCompile(`(?m)^created_at: .*\.[0-9]+Z$`)

// charInit records "ledgerdb init" and the db.yaml it writes.
//
// init stamps db.yaml with the current time in RFC 3339 with nanoseconds, and
// trailing zeros are not written. "status" prints that value, and the golden
// files pin it as <rfc3339nano>. Once in a million runs the clock reads a
// whole second and the fraction disappears; the repository is then created
// again, so that the tests do not depend on that coincidence.
//
// Time: O(k·i) | Space: O(m), where k ≤ 5 is the number of attempts (almost
// always one), i the cost of one init and m the size of db.yaml.
func charInit(t *testing.T, tr *charTranscript, repo string, args ...string) {
	t.Helper()
	tr.attempt(func() bool {
		tr.ok("init", append([]string{"--repo", repo, "init"}, args...)...)
		manifest, err := os.ReadFile(filepath.Join(repo, "db.yaml"))
		if err != nil {
			t.Fatalf("read db.yaml: %v", err)
		}
		if !charManifestFraction.Match(manifest) {
			if err := os.RemoveAll(repo); err != nil {
				t.Fatalf("remove %s: %v", repo, err)
			}
			return false
		}
		tr.note("db.yaml written by init", "db.yaml", string(manifest))
		return true
	})
}

// charTxBlobs returns the git blob hash of each transaction file of a
// document on refs/heads/main of a sharded repository, oldest first. These
// are the hashes "git ls-tree" shows and "inspect blob" takes. It fails the
// test when the document has no transaction directory.
//
// Time: O(d + x) | Space: O(x), where d is the depth of the directory of the
// document, one tree read per level, and x the number of its transaction
// files.
func charTxBlobs(t *testing.T, repo, collection, docID string) []string {
	t.Helper()
	tree, _ := contractMainTree(t, repo)
	sum := sha256.Sum256([]byte(collection + "/" + docID))
	docHash := hex.EncodeToString(sum[:])
	dir := "documents/" + collection + "/" + docHash[0:2] + "/" + docHash[2:4] + "/DOC_" + docHash + "/tx"
	txTree, err := tree.Tree(dir)
	if err != nil {
		t.Fatalf("transaction directory %s: %v", dir, err)
	}
	var hashes []string
	for _, entry := range txTree.Entries {
		// Entries are sorted by name, and a name starts with the timestamp.
		hashes = append(hashes, entry.Hash.String())
	}
	return hashes
}

// charMainFiles lists the files of the tree of refs/heads/main, one path a
// line, sorted, and fails the test when the tree cannot be walked.
//
// Time: O(f·log f) | Space: O(f), where f is the number of files of the tree,
// which it walks and sorts.
func charMainFiles(t *testing.T, repo string) string {
	t.Helper()
	tree, _ := contractMainTree(t, repo)
	var files []string
	if err := tree.Files().ForEach(func(file *object.File) error {
		files = append(files, file.Name)
		return nil
	}); err != nil {
		t.Fatalf("walk the tree of main: %v", err)
	}
	sort.Strings(files)
	return strings.Join(files, "\n") + "\n"
}

// TestCharacterizationLocalScenario pins the text output and the exit code of
// the commands a single user runs on a repository without a remote: init,
// status, collection apply, doc put/get/patch/delete/revert/log, inspect
// blob, diff, integrity verify (plain, --deep, --incremental, --since), index
// sync in both modes, query explain, doctor (ok and warn), maintenance
// snapshot, migrate apply/status, truncate --dry-run, schema scaffold and
// version. Where the JSON output of a command is not part of the contract
// tests, the step is repeated with --json.
//
// None of these needs the git binary. Every use case comes from the
// composition root (internal/wire, through Deps), configured with the
// Config of the invocation: a service built with the wrong layout, history
// mode, clock or store, or a result rendered by a different writer, changes
// a line of this transcript.
func TestCharacterizationLocalScenario(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "state.db")
	historyDB := filepath.Join(work, "history.db")
	defaultDB := filepath.Join(repo, "index.db")
	schema := charWriteFile(t, filepath.Join(work, "tasks.schema.json"), charTaskSchema)
	payload := charWriteFile(t, filepath.Join(work, "t2.json"), "{\"title\": \"two\", \"status\": \"todo\"}\n")
	scaffold := filepath.Join(work, "scaffold")
	if err := os.MkdirAll(scaffold, 0o755); err != nil {
		t.Fatal(err)
	}

	tr := newCharTranscript(t, "local_scenario")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<db>", db)
	tr.scrub.path("<history-db>", historyDB)
	tr.scrub.path("<schema>", schema)
	tr.scrub.path("<payload>", payload)
	tr.scrub.path("<scaffold>", scaffold)
	// schema scaffold joins its default path with the separator of the
	// operating system.
	tr.scrub.literal(filepath.Join("schemas", "tasks.json"), "schemas/tasks.json")
	tr.scrub.literal(filepath.Join("out", "notes.json"), "out/notes.json")
	sizes := []charRule{charSizes}
	run := func(title string, args ...string) charResult {
		t.Helper()
		return tr.ok(title, append([]string{"--repo", repo}, args...)...)
	}
	asJSON := func(title string, args ...string) charResult {
		t.Helper()
		return tr.json(title, append([]string{"--repo", repo, "--json"}, args...)...)
	}
	fail := func(title string, code int, args ...string) charResult {
		t.Helper()
		return tr.fails(title, code, append([]string{"--repo", repo}, args...)...)
	}

	charInit(t, tr, repo, "--name", "demo")
	run("status before the first write", "status")
	tr.step("doctor on a repository without commits", 0, sizes, "--repo", repo, "doctor")
	run("integrity verify on a repository without commits", "integrity", "verify")
	run("index sync on a repository without commits", "index", "sync", "--db", db, "--fetch=false")

	// Collections and documents.
	run("collection apply", "collection", "apply", "tasks", "--schema", schema, "--indexes", "status")
	putT1 := run("doc put with an inline payload", "doc", "put", "tasks", "t1", "--payload", `{"title": "one", "status": "todo", "n": 1.50}`)
	run("status after the first write", "status")
	run("doc get prints canonical JSON", "doc", "get", "tasks", "t1")
	putT2 := run("doc put with a payload file", "doc", "put", "tasks", "t2", "--file", payload)
	patchT1 := run("doc patch", "doc", "patch", "tasks", "t1", "--ops", `[{"op":"replace","path":"/status","value":"done"}]`)
	run("doc get after the patch", "doc", "get", "tasks", "t1")
	run("doc log", "doc", "log", "tasks", "t1")
	firstPage := run("doc log, first page", "doc", "log", "tasks", "t1", "--limit", "1")
	asJSON("doc log, first page, --json", "doc", "log", "tasks", "t1", "--limit", "1")
	run("doc log, second page", "doc", "log", "tasks", "t1", "--limit", "1", "--cursor", charField(t, firstPage.Stdout, "next-cursor"))
	run("doc delete", "doc", "delete", "tasks", "t1")
	fail("doc get of a deleted document", ExitNotFound, "doc", "get", "tasks", "t1")
	run("doc log after the delete", "doc", "log", "tasks", "t1")
	run("doc revert to a transaction id", "doc", "revert", "tasks", "t1", "--tx-id", charField(t, putT1.Stdout, "Tx ID"))
	run("doc get after the revert", "doc", "get", "tasks", "t1")
	run("doc revert to a transaction hash", "doc", "revert", "tasks", "t1", "--tx-hash", charField(t, patchT1.Stdout, "Tx Hash"))
	run("doc get after the second revert", "doc", "get", "tasks", "t1")
	run("doc log after the reverts", "doc", "log", "tasks", "t1")

	blobs := charTxBlobs(t, repo, "tasks", "t1")
	if len(blobs) != 5 {
		t.Fatalf("tasks/t1 has %d transaction files, want 5 (put, patch, delete and two reverts)", len(blobs))
	}
	run("inspect blob of a put", "inspect", "blob", blobs[0])
	run("inspect blob of a patch", "inspect", "blob", blobs[1])
	run("inspect blob of a delete", "inspect", "blob", blobs[2])

	// A collection that enforces its schema rejects a document.
	run("collection apply --enforce-schema", "collection", "apply", "tasks", "--schema", schema, "--indexes", "status", "--enforce-schema")
	fail("doc put that violates an enforced schema", ExitInvalid, "doc", "put", "tasks", "t9", "--payload", `{"status": "todo"}`)
	run("collection apply --enforce-schema=false", "collection", "apply", "tasks", "--schema", schema, "--indexes", "status", "--enforce-schema=false")

	// More history: a document with a chain of patches, one added and one
	// deleted since the commit of t2.
	run("doc put of a third document", "doc", "put", "tasks", "t3", "--payload", `{"title": "three", "n": 0}`)
	for _, n := range []string{"1", "2", "3"} {
		tr.setup("--repo", repo, "doc", "patch", "tasks", "t3", "--ops", `[{"op":"replace","path":"/n","value":`+n+`}]`)
	}
	tr.setup("--repo", repo, "doc", "put", "tasks", "t4", "--payload", `{"title": "four"}`)
	tr.setup("--repo", repo, "doc", "delete", "tasks", "t2")

	base := charField(t, putT2.Stdout, "Commit")
	run("diff between a commit and main", "diff", base, "main")
	// Pinned as is: the diff takes the newest transaction of a document among
	// the files of documents/ and of state/, and breaks a tie on the time by
	// the larger hash. After a patch the two files differ and share their
	// time, so to_hash of t3 is the hash of the patch in one run and the hash
	// of the state entry in another. eitherHash hides which.
	eitherHash := charRule{
		regexp.MustCompile(`("doc_id": "t3",\s+"to_hash": ")[0-9a-f]{64}"`),
		`${1}<the patch or the state entry>"`,
	}
	tr.step("diff between a commit and main, --json", 0, []charRule{eitherHash},
		"--repo", repo, "--json", "diff", base, "main")
	// Pinned as is: --limit keeps the documents the diff happens to visit
	// first, not the first by id, so which of t3 and t4 is listed changes from
	// run to run. Only the counts are stable. eitherAdded hides which.
	eitherAdded := charRule{regexp.MustCompile(`(?m)^    - t[34]$`), "    - <t3 or t4>"}
	tr.step("diff --limit caps the documents listed", 0, []charRule{eitherAdded},
		"--repo", repo, "diff", base, "main", "--limit", "1")
	run("diff --collection without changes", "diff", base, "main", "--collection", "other")
	run("diff of a ref with itself", "diff", "main", "main")

	run("integrity verify", "integrity", "verify")
	run("integrity verify --deep", "integrity", "verify", "--deep")
	run("integrity verify --incremental, first run", "integrity", "verify", "--incremental")
	run("integrity verify --incremental, nothing new", "integrity", "verify", "--incremental")
	asJSON("integrity verify --incremental, --json", "integrity", "verify", "--incremental")
	run("integrity verify --since", "integrity", "verify", "--since", base)
	asJSON("integrity verify --since, --json", "integrity", "verify", "--since", base)

	// The SQLite sidecar.
	run("index sync, state mode", "index", "sync", "--db", db, "--fetch=false")
	run("index sync, state mode, nothing new", "index", "sync", "--db", db, "--fetch=false")
	run("index sync, history mode", "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false")
	run("index sync, history mode, nothing new", "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false")
	// Pinned as is: without --fetch=false and without an origin the output
	// still says "Fetched: true".
	run("index sync with the default --fetch and no origin", "index", "sync", "--db", db)
	const byStatus = `SELECT doc_id FROM collection_tasks WHERE json_extract(payload, '$.status') = 'todo'`
	run("query explain", "query", "explain", "--db", db, byStatus)
	asJSON("query explain, --json", "query", "explain", "--db", db, byStatus)
	run("query explain of a compound query", "query", "explain", "--db", db, "SELECT 1 UNION ALL SELECT 2")
	run("query explain of a statement without a plan", "query", "explain", "--db", db, "PRAGMA user_version")
	asJSON("query explain of a statement without a plan, --json", "query", "explain", "--db", db, "PRAGMA user_version")
	// Without --db the sidecar is index.db in the repository directory.
	tr.setup("--repo", repo, "index", "sync", "--db", defaultDB, "--fetch=false")
	run("query explain with the default sidecar path", "query", "explain", "SELECT doc_id FROM collection_tasks WHERE doc_id = 't1'")

	// doctor: its exit code is the health of the repository.
	tr.step("doctor --db on a healthy repository", 0, sizes, "--repo", repo, "doctor", "--db", db)
	asJSON("doctor --db on a healthy repository, --json", "doctor", "--db", db)
	tr.setup("--repo", repo, "doc", "put", "tasks", "t5", "--payload", `{"title": "five"}`)
	tr.step("doctor --db with a sidecar behind main exits 1", doctorExitWarn, sizes, "--repo", repo, "doctor", "--db", db)
	tr.step("doctor --db with a sidecar behind main exits 1, --json", doctorExitWarn, charJSON, "--repo", repo, "--json", "doctor", "--db", db)

	// Snapshots: t3 is the only document whose read replays more than two
	// transactions.
	run("maintenance snapshot --dry-run", "maintenance", "snapshot", "--threshold", "2", "--dry-run")
	asJSON("maintenance snapshot --dry-run, --json", "maintenance", "snapshot", "--threshold", "2", "--dry-run")
	run("maintenance snapshot", "maintenance", "snapshot", "--threshold", "2")
	run("maintenance snapshot, nothing left", "maintenance", "snapshot", "--threshold", "2")
	run("doc log shows the snapshot as a merge", "doc", "log", "tasks", "t3", "--limit", "2")
	run("doc get after the snapshot", "doc", "get", "tasks", "t3")

	// Migrations.
	run("migrate status without migrations", "migrate", "status")
	run("migrate apply without migrations", "migrate", "apply")
	asJSON("migrate apply without migrations, --json", "migrate", "apply")
	charWriteFile(t, filepath.Join(repo, "migrations", "0001_tasks_priority.json"),
		`{"collection":"tasks","schema":{"type":"object","required":["title"]},"indexes":["status","priority"]}`)
	charWriteFile(t, filepath.Join(repo, "migrations", "0002_notes.json"),
		`{"collection":"notes","schema":{"type":"object"},"indexes":[]}`)
	run("migrate status with pending migrations", "migrate", "status")
	run("migrate apply --dry-run", "migrate", "apply", "--dry-run")
	asJSON("migrate apply --dry-run, --json", "migrate", "apply", "--dry-run")
	run("migrate apply --target", "migrate", "apply", "--target", "1")
	run("migrate status after the first migration", "migrate", "status")
	asJSON("migrate status after the first migration, --json", "migrate", "status")
	run("migrate apply", "migrate", "apply")
	run("migrate apply, nothing left", "migrate", "apply")
	run("migrate status after every migration", "migrate", "status")
	manifest, err := os.ReadFile(filepath.Join(repo, "db.yaml"))
	if err != nil {
		t.Fatalf("read db.yaml: %v", err)
	}
	tr.note("db.yaml after the migrations", "db.yaml", string(manifest))

	// truncate only plans here: recording the plan uses the git binary.
	run("truncate --dry-run", "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run")
	asJSON("truncate --dry-run, --json", "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run")
	run("truncate --dry-run --collection", "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run", "--collection", "notes")
	fail("truncate without --yes or --dry-run", ExitInvalid, "truncate", "--before", "2100-01-01T00:00:00Z")
	fail("truncate without --before", ExitInvalid, "truncate", "--dry-run")
	fail("truncate with a threshold that is not one", ExitInvalid, "truncate", "--before", "soon", "--dry-run")

	// schema scaffold works on files of the current directory.
	t.Chdir(scaffold)
	full := run("schema scaffold to stdout", "schema", "scaffold", "tasks", "--output", "-")
	run("schema scaffold --minimal to stdout", "schema", "scaffold", "notes", "--minimal", "-o", "-")
	run("schema scaffold to its default path", "schema", "scaffold", "tasks")
	written, err := os.ReadFile(filepath.Join(scaffold, "schemas", "tasks.json"))
	if err != nil || string(written) != full.Stdout {
		t.Fatalf("schemas/tasks.json differs from the schema printed with --output - (%v):\n%s", err, written)
	}
	fail("schema scaffold keeps an existing file", ExitInvalid, "schema", "scaffold", "tasks")
	run("schema scaffold --force", "schema", "scaffold", "tasks", "--force", "--minimal")
	if written, err := os.ReadFile(filepath.Join(scaffold, "schemas", "tasks.json")); err != nil || !strings.Contains(string(written), `"title": "tasks"`) || strings.Contains(string(written), "properties") {
		t.Fatalf("--force did not replace schemas/tasks.json with the minimal schema (%v):\n%s", err, written)
	}
	run("schema scaffold --output creates the directory", "schema", "scaffold", "notes", "--minimal", "--output", filepath.Join("out", "notes.json"))
	if _, err := os.Stat(filepath.Join(scaffold, "out", "notes.json")); err != nil {
		t.Fatalf("--output did not write out/notes.json: %v", err)
	}
	fail("schema scaffold of an invalid name", ExitInvalid, "schema", "scaffold", "bad/name")

	tr.ok("version", "version")
	tr.ok("--version", "--version")
	tr.finish()
}

// TestCharacterizationRepairManifest pins "repair manifest" and what the
// other commands say while db.yaml is missing, contradicts the documents, or
// cannot be inferred because the documents mix two layouts: which of them
// still run, their exit codes (doctor: 1 for a missing db.yaml, 2 for a wrong
// one; repair: 2 when it needs a format, 4 when it needs --force) and the
// remedy each message names.
//
// These are the commands that must work on a repository the pre-run of the
// root cannot open, each through a pre-run of its own (RootOptions.bind,
// which resolves --repo without loading the manifest), and repair reaches
// the git adapter through the composition root (the manifest repair store of
// internal/wire).
func TestCharacterizationRepairManifest(t *testing.T) {
	charIsolate(t)
	repo := filepath.Join(t.TempDir(), "ledger")

	tr := newCharTranscript(t, "repair_manifest")
	tr.scrub.path("<repo>", repo)
	sizes := []charRule{charSizes}
	run := func(title string, args ...string) charResult {
		t.Helper()
		return tr.ok(title, append([]string{"--repo", repo}, args...)...)
	}
	fail := func(title string, code int, args ...string) charResult {
		t.Helper()
		return tr.fails(title, code, append([]string{"--repo", repo}, args...)...)
	}
	removeManifest := func() {
		t.Helper()
		if err := os.Remove(filepath.Join(repo, "db.yaml")); err != nil {
			t.Fatalf("remove db.yaml: %v", err)
		}
	}

	charInit(t, tr, repo, "--name", "demo")
	run("repair manifest on a repository without documents", "repair", "manifest")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)
	run("repair manifest on a healthy repository", "repair", "manifest")
	tr.json("repair manifest on a healthy repository, --json", "--repo", repo, "--json", "repair", "manifest")
	fail("repair manifest with a layout that does not exist", ExitInvalid, "repair", "manifest", "--layout", "diagonal")

	// db.yaml is missing: the format is read from the documents.
	removeManifest()
	run("status without db.yaml", "status")
	tr.step("doctor without db.yaml exits 1", doctorExitWarn, sizes, "--repo", repo, "doctor")
	run("doc get without db.yaml", "doc", "get", "tasks", "t1")
	run("repair manifest writes a missing db.yaml", "repair", "manifest")

	// db.yaml contradicts the documents.
	fail("repair manifest refuses to contradict the documents", ExitConflict, "repair", "manifest", "--layout", "flat")
	run("repair manifest --force", "repair", "manifest", "--layout", "flat", "--force")
	tr.step("doctor with a db.yaml that contradicts the documents exits 2", doctorExitCritical, sizes, "--repo", repo, "doctor")
	fail("repair manifest refuses to contradict db.yaml", ExitConflict, "repair", "manifest")
	tr.json("repair manifest --force restores the detected format, --json", "--repo", repo, "--json", "repair", "manifest", "--force")

	// The documents mix two layouts: one collection written while db.yaml
	// said flat. Without db.yaml nothing tells which one is right.
	tr.setup("--repo", repo, "repair", "manifest", "--layout", "flat", "--force")
	tr.setup("--repo", repo, "doc", "put", "flatdocs", "f1", "--payload", `{"title": "flat"}`)
	removeManifest()
	fail("doc get when the documents mix layouts", ExitInvalid, "doc", "get", "tasks", "t1")
	fail("status when the documents mix layouts", ExitInvalid, "status")
	tr.step("doctor when the documents mix layouts exits 2", doctorExitCritical, sizes, "--repo", repo, "doctor")
	fail("repair manifest needs to be told the format", ExitInvalid, "repair", "manifest")
	fail("repair manifest needs --force for an ambiguous repository", ExitConflict, "repair", "manifest", "--layout", "sharded", "--history-mode", "append")
	run("repair manifest --force on an ambiguous repository", "repair", "manifest", "--layout", "sharded", "--history-mode", "append", "--force")
	run("doc get once db.yaml is back", "doc", "get", "tasks", "t1")
	manifest, err := os.ReadFile(filepath.Join(repo, "db.yaml"))
	if err != nil {
		t.Fatalf("read db.yaml: %v", err)
	}
	tr.note("db.yaml written by repair manifest", "db.yaml", string(manifest))
	tr.note("files of refs/heads/main", "tree", charMainFiles(t, repo))
	tr.finish()
}

// charBackupFraction matches the created_at of a backup.json that has a
// fraction of a second. Read-only; compiled once for every
// charBackupHasFraction.
var charBackupFraction = regexp.MustCompile(`"created_at": "[^"]*\.[0-9]+Z"`)

// charBackupHasFraction reports whether the archive records its creation time
// with a fraction of a second. "backup verify" prints that time, pinned as
// <rfc3339nano>; see charInit for the one run in a million where it has none.
//
// Time: O(a) | Space: O(m), where a is the size of the archive, read up to
// backup.json (extractBackupEntry), and m the size of backup.json.
func charBackupHasFraction(t *testing.T, archive string) bool {
	t.Helper()
	manifest, err := os.ReadFile(extractBackupEntry(t, archive, "backup.json"))
	if err != nil {
		t.Fatalf("read backup.json: %v", err)
	}
	return charBackupFraction.Match(manifest)
}

// charOnlyFile returns the one entry of dir whose name matches pattern, and
// fails the test when there is none or more than one.
//
// Time: O(e) | Space: O(e), where e is the number of entries of dir.
func charOnlyFile(t *testing.T, dir, pattern string) string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, pattern))
	if err != nil || len(matches) != 1 {
		t.Fatalf("want one %s in %s, got %v (%v)", pattern, dir, matches, err)
	}
	return matches[0]
}

// TestCharacterizationMaintenanceAndBackupScenario pins the text output, the
// JSON output and the exit code of the commands that run the git binary on a
// repository without a remote: stats, maintenance gc, maintenance run (plain
// and with --full --fsck --db), truncate --yes, backup (default name, and
// --output with a sidecar), backup verify and restore (default target,
// --target and --skip-verify), with doctor reading the maintenance record
// afterwards.
//
// These commands are built from the most adapters (the git store, the
// maintainer, the SQLite probe, the bundle writer, the clock, the build
// version), all wired by the composition root (internal/wire). A missing or
// swapped dependency shows up here as a different number, strategy, note or
// version line.
func TestCharacterizationMaintenanceAndBackupScenario(t *testing.T) {
	// full-cruft, the strategy of "maintenance run --full", needs git 2.37.
	charRequireGit(t, 2, 37)
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "index.db")
	archive := filepath.Join(work, "with-sidecar.tar.gz")
	jsonArchive := filepath.Join(work, "third.tar.gz")
	restored := filepath.Join(work, "restored-copy")
	jsonRestored := filepath.Join(work, "restored-third")
	cwd := filepath.Join(work, "cwd")
	if err := os.MkdirAll(cwd, 0o755); err != nil {
		t.Fatal(err)
	}
	schema := charWriteFile(t, filepath.Join(work, "tasks.schema.json"), charTaskSchema)

	tr := newCharTranscript(t, "maintenance_backup_scenario")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<db>", db)
	tr.scrub.path("<archive>", archive)
	tr.scrub.path("<third-archive>", jsonArchive)
	tr.scrub.path("<restored>", restored)
	tr.scrub.path("<third-restored>", jsonRestored)
	tr.scrub.path("<cwd>", cwd)
	tr.scrub.path("<schema>", schema)
	sizes := []charRule{charSizes}
	run := func(title string, args ...string) charResult {
		t.Helper()
		return tr.ok(title, append([]string{"--repo", repo}, args...)...)
	}
	asJSON := func(title string, args ...string) charResult {
		t.Helper()
		return tr.json(title, append([]string{"--repo", repo, "--json"}, args...)...)
	}
	// The default paths of backup and restore are relative to the current
	// directory. It is also where "maintenance gc --prune" runs git to check
	// its value (TestCharacterizationGCPruneWorkingDirectory), so the scenario
	// runs in a directory that is no part of a git repository.
	t.Chdir(cwd)

	charInit(t, tr, repo, "--name", "demo")
	// Pinned as is: stats prints the Replication section with zeros when the
	// repository has no origin; its "(no origin/main)" line is never reached,
	// and the JSON says "has_remote": true.
	tr.step("stats on a repository without commits", 0, sizes, "--repo", repo, "stats")

	tr.setup("--repo", repo, "collection", "apply", "tasks", "--schema", schema, "--indexes", "status")
	tr.setup("--repo", repo, "doc", "put", "tasks", "t1", "--payload", `{"title": "one", "status": "todo"}`)
	tr.setup("--repo", repo, "doc", "put", "tasks", "t2", "--payload", `{"title": "two"}`)
	tr.setup("--repo", repo, "doc", "patch", "tasks", "t1", "--ops", `[{"op":"replace","path":"/status","value":"done"}]`)
	tr.setup("--repo", repo, "doc", "put", "notes", "n1", "--payload", `{"text": "hello"}`)
	// Pinned as is: stats counts a deleted document in Docs.
	tr.setup("--repo", repo, "doc", "delete", "tasks", "t2")
	tr.setup("--repo", repo, "index", "sync", "--db", db, "--fetch=false")

	tr.step("stats", 0, sizes, "--repo", repo, "stats")
	asJSON("stats, --json", "stats")
	tr.step("stats --collection", 0, sizes, "--repo", repo, "stats", "--collection", "notes")
	tr.step("stats --collection without documents", 0, sizes, "--repo", repo, "stats", "--collection", "other")

	// Maintenance. gc leaves one pack, so the numbers below do not depend on
	// how a git version rolls small packs up.
	run("maintenance gc", "maintenance", "gc")
	run("maintenance gc --prune", "maintenance", "gc", "--prune", "now")
	asJSON("maintenance gc --prune, --json", "maintenance", "gc", "--prune", "now")
	asJSON("maintenance gc, --json", "maintenance", "gc")
	// The durations of "maintenance run": "in 81ms" on the first line, and
	// the third column of each step line.
	durations := []charRule{
		charSizes,
		{regexp.MustCompile(`(?m)^(Maintenance \S+ \(\S+\) in )\S+$`), "${1}<duration>"},
		{regexp.MustCompile(`(?m)^(  \S+ +(?:ok|skipped|failed) +)[0-9][0-9a-zµ.]*`), "${1}<duration>"},
	}
	tr.step("maintenance run", 0, durations, "--repo", repo, "maintenance", "run")
	asJSON("maintenance run, --json", "maintenance", "run")
	// The plan commit of truncate is one loose object for the next run.
	run("truncate --yes records the plan", "truncate", "--before", "2100-01-01T00:00:00Z", "--yes")
	truncated := time.Now()
	tr.step("stats after truncate and maintenance", 0, sizes, "--repo", repo, "stats")
	tr.step("maintenance run --full --fsck --db", 0, durations, "--repo", repo, "maintenance", "run", "--full", "--fsck", "--db", db)
	asJSON("maintenance run --full --fsck --db, --json", "maintenance", "run", "--full", "--fsck", "--db", db)
	tr.step("doctor reports the last maintenance run", 0, sizes, "--repo", repo, "doctor", "--db", db)
	asJSON("doctor reports the last maintenance run, --json", "doctor", "--db", db)

	// backup and restore with their default paths, which are relative to the
	// current directory and named after the time.
	stamp := regexp.MustCompile(`[0-9]{8}T[0-9]{6}Z`)
	// bundleSize replaces the byte count of the git bundle in a backup.
	bundleSize := []charRule{{regexp.MustCompile(`(?m)^(Bundle Size: )[0-9]+$`), "${1}<bytes>"}}
	var defaultArchive string
	tr.attempt(func() bool {
		tr.step("backup to its default path", 0, bundleSize, "--repo", repo, "backup")
		defaultArchive = charOnlyFile(t, cwd, "ledgerdb-backup-*.tar.gz")
		if !charBackupHasFraction(t, defaultArchive) {
			if err := os.Remove(defaultArchive); err != nil {
				t.Fatal(err)
			}
			return false
		}
		return true
	})
	// The arguments below name the archive: show its time as the output does.
	tr.scrub.literal(stamp.FindString(filepath.Base(defaultArchive)), "<stamp>")
	tr.ok("backup verify", "backup", "verify", defaultArchive)
	tr.ok("restore to its default target", "restore", "--input", defaultArchive)
	defaultTarget := charOnlyFile(t, cwd, "restored-*")
	tr.scrub.literal(stamp.FindString(filepath.Base(defaultTarget)), "<stamp>")
	tr.ok("status of the restored repository", "--repo", defaultTarget, "status")
	tr.ok("doc get from the restored repository", "--repo", defaultTarget, "doc", "get", "tasks", "t1")

	// A backup with the sidecar. The write in between makes its bundle differ
	// from the first one.
	tr.setup("--repo", repo, "doc", "put", "tasks", "t3", "--payload", `{"title": "three"}`)
	tr.setup("--repo", repo, "index", "sync", "--db", db, "--fetch=false")
	tr.attempt(func() bool {
		tr.step("backup --output --include-sidecar", 0, bundleSize,
			"--repo", repo, "backup", "--output", archive, "--include-sidecar", "--sidecar-path", db)
		return charBackupHasFraction(t, archive)
	})
	tr.ok("backup verify of an archive with a sidecar", "backup", "verify", archive)
	tr.ok("restore --target --skip-verify", "restore", "-i", archive, "--target", restored, "--skip-verify")
	// Pinned as is: a target that is not empty is an internal error (exit 1),
	// although it is the caller's mistake.
	tr.fails("restore into a directory that is not empty", ExitInternal, "restore", "-i", archive, "--target", restored)

	// The same three commands with --json, on a third bundle.
	tr.setup("--repo", repo, "doc", "put", "tasks", "t4", "--payload", `{"title": "four"}`)
	tr.attempt(func() bool {
		asJSON("backup, --json", "backup", "--output", jsonArchive)
		return charBackupHasFraction(t, jsonArchive)
	})
	tr.json("backup verify, --json", "--json", "backup", "verify", jsonArchive)
	tr.json("restore, --json", "--json", "restore", "--input", jsonArchive, "--target", jsonRestored)

	// truncate names its branches after the second: a second plan within the
	// same second would collide with the first.
	for time.Now().Unix() == truncated.Unix() {
		time.Sleep(10 * time.Millisecond)
	}
	asJSON("truncate --yes, --json", "truncate", "--before", "2100-01-01T00:00:00Z", "--yes", "--collection", "tasks")

	// stats without db.yaml.
	if err := os.Remove(filepath.Join(repo, "db.yaml")); err != nil {
		t.Fatalf("remove db.yaml: %v", err)
	}
	tr.step("stats without db.yaml", 0, sizes, "--repo", repo, "stats", "--collection", "notes")
	asJSON("stats without db.yaml, --json", "stats", "--collection", "notes")
	tr.finish()
}

// charRemote creates at path the empty bare repository, with main as its
// default branch, that stands in for origin. A fetch from, or a push to, a
// local path runs git-upload-pack and git-receive-pack. It fails the test
// when the repository cannot be created.
//
// Time: O(1) | Space: O(1): the few files of an empty bare repository.
func charRemote(t *testing.T, path string) {
	t.Helper()
	if _, err := git.PlainInitWithOptions(path, &git.PlainInitOptions{
		Bare:        true,
		InitOptions: git.InitOptions{DefaultBranch: plumbing.ReferenceName("refs/heads/main")},
	}); err != nil {
		t.Fatalf("init remote: %v", err)
	}
}

// TestCharacterizationRemoteScenario pins the text output and the exit code
// of the commands that talk to origin, with a bare repository on disk as
// origin (no network): init --remote, writes that publish themselves, push,
// sync (nothing to do, publish, fast-forward, replay), clone into a given
// path and into the default one, and a document changed on both sides: the
// rejected push, the sync conflict in text and in JSON (with its details),
// and its resolution with theirs and with ours. stats and doctor report the
// replication state along the way.
//
// sync, push and the automatic sync of writes reach origin through the
// Remote port of the CLI, whose vocabulary is the domain's
// (domain.SyncOptions, domain.SyncResult, domain.ConflictPolicy), and the
// conflict is classified by the domain error it matches
// (domain.ErrSyncConflict): a mapping slip changes a line, a field or the
// exit code pinned here.
//
// The path of the clone is given here; TestCharacterizationCloneDefaultPath
// pins the one clone derives from the URL.
func TestCharacterizationRemoteScenario(t *testing.T) {
	charRequireGit(t, 2, 0)
	charIsolate(t)
	work := t.TempDir()
	remote := filepath.Join(work, "origin.git")
	a := filepath.Join(work, "a")
	b := filepath.Join(work, "b")
	charRemote(t, remote)

	// objectCounts hides how many loose objects and packs a repository holds
	// once it has fetched: a fetch stores what the transport hands over,
	// which is not LedgerDB's to decide.
	objectCounts := []charRule{
		charSizes,
		{regexp.MustCompile(`[0-9]+ loose objects`), "<n> loose objects"},
		{regexp.MustCompile(`[0-9]+ packs`), "<n> packs"},
		{regexp.MustCompile(`(?m)^(  Loose Objects: )[0-9]+$`), "${1}<n>"},
		{regexp.MustCompile(`(?m)^(  Pack Count: )[0-9]+$`), "${1}<n>"},
	}

	tr := newCharTranscript(t, "remote_scenario")
	tr.scrub.path("<origin>", remote)
	tr.scrub.path("<a>", a)
	tr.scrub.path("<b>", b)
	onA := func(title string, args ...string) charResult {
		t.Helper()
		return tr.ok(title, append([]string{"--repo", a}, args...)...)
	}
	onB := func(title string, args ...string) charResult {
		t.Helper()
		return tr.ok(title, append([]string{"--repo", b}, args...)...)
	}

	charInit(t, tr, a, "--name", "team", "--remote", remote)
	onA("sync with an empty origin", "sync")
	onA("push with nothing to push", "push")
	// A write fetches, commits and publishes: nothing of that is printed.
	onA("doc put publishes itself", "doc", "put", "users", "seed", "--payload", `{"v": 0}`)
	onA("sync when origin already has everything", "sync")
	tr.json("sync when origin already has everything, --json", "--repo", a, "--json", "sync")
	onA("doc put --sync=false stays local", "--sync=false", "doc", "put", "users", "alice", "--payload", `{"v": 1}`)
	tr.step("stats with a commit origin lacks", 0, objectCounts, "--repo", a, "stats")
	tr.step("doctor with a commit origin lacks exits 1", doctorExitWarn, objectCounts, "--repo", a, "doctor")
	onA("push publishes local commits", "push")
	tr.json("push, --json", "--repo", a, "--json", "push")
	tr.setup("--repo", a, "--sync=false", "doc", "put", "users", "bob", "--payload", `{"v": 1}`)
	onA("sync publishes local commits", "sync")

	// clone. git does not version db.yaml: the clone gets one from the
	// documents, named after its directory and without a creation time.
	tr.ok("clone into a path", "clone", remote, b)
	onB("status of a clone", "status")
	onB("doc get from a clone", "doc", "get", "users", "alice")

	// b publishes a commit; a fast-forwards to it.
	tr.setup("--repo", b, "doc", "put", "users", "carol", "--payload", `{"v": 1}`)
	onA("sync fast-forwards to origin", "sync")

	// Both sides add a commit to different documents: a replays its own on top.
	tr.setup("--repo", b, "doc", "put", "users", "dave", "--payload", `{"v": 1}`)
	tr.setup("--repo", a, "--sync=false", "doc", "put", "users", "erin", "--payload", `{"v": 1}`)
	onA("sync replays local commits on top of origin", "sync")
	onB("sync of the other side fast-forwards", "sync")

	// Both sides change the same document.
	tr.setup("--repo", b, "doc", "put", "users", "seed", "--payload", `{"v": "theirs"}`)
	tr.setup("--repo", a, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v": "ours"}`)
	tr.fails("push when origin moved", ExitConflict, "--repo", a, "push")
	tr.fails("push when origin moved, --json", ExitConflict, "--repo", a, "--json", "push")
	tr.fails("sync conflict", ExitConflict, "--repo", a, "sync")
	tr.fails("sync conflict, --json", ExitConflict, "--repo", a, "--json", "sync")
	// Pinned as is: a write that syncs is committed and prints its result
	// before the sync fails, so it exits 4 with the document stored locally.
	tr.fails("doc put of another document while the conflict stands", ExitConflict, "--repo", a, "doc", "put", "users", "frank", "--payload", `{"v": 1}`)
	onA("doc get of the document that put wrote", "--sync=false", "doc", "get", "users", "frank")
	tr.step("doctor with diverged histories exits 1", doctorExitWarn, objectCounts, "--repo", a, "doctor")
	tr.fails("sync with an unknown policy", ExitInvalid, "--repo", a, "sync", "--on-conflict", "mine")
	onA("sync --on-conflict theirs", "sync", "--on-conflict", "theirs")
	onA("doc get after theirs", "doc", "get", "users", "seed")

	tr.setup("--repo", b, "doc", "put", "users", "seed", "--payload", `{"v": "theirs again"}`)
	tr.setup("--repo", a, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v": "ours again"}`)
	onA("sync --on-conflict ours", "sync", "--on-conflict", "ours")
	onA("doc get after ours", "doc", "get", "users", "seed")

	tr.setup("--repo", b, "sync")
	tr.setup("--repo", b, "doc", "put", "users", "seed", "--payload", `{"v": "theirs once more"}`)
	tr.setup("--repo", a, "--sync=false", "doc", "put", "users", "seed", "--payload", `{"v": "ours once more"}`)
	tr.json("sync --on-conflict theirs, --json", "--repo", a, "--json", "sync", "--on-conflict", "theirs")
	tr.step("stats in sync with origin", 0, objectCounts, "--repo", a, "stats")
	tr.step("doctor in sync with origin", 0, objectCounts, "--repo", a, "doctor")
	tr.finish()
}

// TestCharacterizationCloneDefaultPath pins where "ledgerdb clone <url>" puts
// the clone when no path is given: a directory of the current directory named
// after the last part of the URL, without ".git" and whatever slash ends it;
// a directory that exists and an origin without commits fail (exit 1), and a
// URL that has no last part is rejected before anything is fetched (exit 2).
//
// It does not run on Windows: the name is what follows the last "/" or ":"
// of the URL, so for a local path written with backslashes clone finds no
// usable name (internal/app/repo/clone_service.go, defaultCloneDir), and the
// transcript would differ. The clone service gets its cloner from the
// composition root, and the path it derives is relative to the working
// directory.
func TestCharacterizationCloneDefaultPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("clone derives no directory name from a local path written with backslashes")
	}
	charRequireGit(t, 2, 0)
	charIsolate(t)
	work := t.TempDir()
	remote := filepath.Join(work, "origin.git")
	empty := filepath.Join(work, "empty.git")
	seed := filepath.Join(work, "seed")
	cwd := filepath.Join(work, "cwd")
	if err := os.MkdirAll(cwd, 0o755); err != nil {
		t.Fatal(err)
	}
	charRemote(t, remote)
	charRemote(t, empty)

	tr := newCharTranscript(t, "clone_default_path")
	tr.scrub.path("<origin>", remote)
	tr.scrub.path("<empty-origin>", empty)
	tr.scrub.path("<cwd>", cwd)
	tr.setup("--repo", seed, "init", "--name", "team", "--layout", "flat", "--remote", remote)
	tr.setup("--repo", seed, "doc", "put", "users", "alice", "--payload", `{"v": 1}`)

	t.Chdir(cwd)
	tr.ok("clone without a path", "clone", remote)
	tr.ok("status of the clone", "--repo", filepath.Join(cwd, "origin"), "status")
	tr.ok("doc get from the clone", "--repo", filepath.Join(cwd, "origin"), "doc", "get", "users", "alice")
	tr.fails("clone into a directory that exists", ExitInternal, "clone", remote)
	// Pinned as is: the help of clone promises a manifest with the defaults
	// "when there are no documents yet", but an origin without commits cannot
	// be cloned at all.
	tr.fails("clone of an origin without commits", ExitInternal, "clone", empty+"/")
	tr.fails("clone of a URL without a name", ExitInvalid, "clone", "https://example.com/.git")
	tr.finish()
}

// TestCharacterizationFlatAmendScenario pins what the commands print on a
// repository created with --layout flat --history-mode amend: the layout and
// the history mode are read from db.yaml by the pre-run of the root and
// reach every use case in the Config of the invocation, so a command that
// received the defaults instead would write to another path or keep history
// it must not keep. In amend mode a write replaces the document's
// transaction and its commit has no parent: the log has one entry, a patch
// is stored as the whole document (op merge), and the tree of main holds one
// transaction file per document.
func TestCharacterizationFlatAmendScenario(t *testing.T) {
	charIsolate(t)
	work := t.TempDir()
	repo := filepath.Join(work, "ledger")
	db := filepath.Join(work, "index.db")
	historyDB := filepath.Join(work, "history.db")

	tr := newCharTranscript(t, "flat_amend_scenario")
	tr.scrub.path("<repo>", repo)
	tr.scrub.path("<db>", db)
	tr.scrub.path("<history-db>", historyDB)
	run := func(title string, args ...string) charResult {
		t.Helper()
		return tr.ok(title, append([]string{"--repo", repo}, args...)...)
	}

	charInit(t, tr, repo, "--layout", "flat", "--history-mode", "amend")
	run("status", "status")
	run("doc put", "doc", "put", "tasks", "t1", "--payload", `{"title": "one"}`)
	run("index sync", "index", "sync", "--db", db, "--fetch=false")
	run("index sync, history mode", "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false")
	run("doc put replaces the transaction", "doc", "put", "tasks", "t1", "--payload", `{"title": "one", "v": 2}`)
	run("doc patch", "doc", "patch", "tasks", "t1", "--ops", `[{"op":"add","path":"/done","value":true}]`)
	run("doc get", "doc", "get", "tasks", "t1")
	run("doc log has one entry", "doc", "log", "tasks", "t1")
	run("doc put of a second document", "doc", "put", "tasks", "t2", "--payload", `{"title": "two"}`)
	run("doc delete", "doc", "delete", "tasks", "t2")
	run("index sync after amended writes", "index", "sync", "--db", db, "--fetch=false")
	// The commit the history index stopped at is gone: in amend mode the
	// index is rebuilt without --auto-rebuild.
	run("index sync, history mode, after amended writes", "index", "sync", "--db", historyDB, "--mode", "history", "--fetch=false")
	run("integrity verify --deep", "integrity", "verify", "--deep")
	run("truncate --dry-run", "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run")
	tr.step("doctor", 0, []charRule{charSizes}, "--repo", repo, "doctor", "--db", db)
	run("repair manifest detects the format", "repair", "manifest")
	tr.note("files of refs/heads/main", "tree", charMainFiles(t, repo))
	tr.finish()
}
