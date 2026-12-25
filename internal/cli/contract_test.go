package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/spf13/pflag"

	// The sidecar assertions read the SQLite index directly, like external consumers do.
	_ "modernc.org/sqlite"
)

// The contract tests pin what external tools (desktop applications above all)
// depend on: exit codes, the JSON shape of stdout and stderr, the tree layout
// of refs/heads/main and the SQLite sidecar schema. Golden files store shapes
// (keys and JSON value types, recursively), never volatile values such as
// hashes or timestamps. After an intentional change regenerate them with:
//
//	go test ./internal/cli -run Contract -update
//
// Removing or renaming a key, changing a value type or an exit code breaks
// consumers; adding keys is allowed but must still be recorded.
var updateGolden = flag.Bool("update", false, "rewrite the CLI contract golden files under testdata/contract")

const contractGoldenDir = "testdata/contract"

const (
	contractCollection = "tasks"
	contractDocID      = "task-1"
)

const contractSchema = `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "required": ["title", "kind", "status"],
  "properties": {
    "title": {"type": "string"},
    "kind": {"type": "string"},
    "status": {"type": "string"},
    "tags": {"type": "array", "items": {"type": "string"}},
    "estimate": {"type": "number"},
    "done": {"type": "boolean"},
    "owner": {"type": "object"},
    "due": {"type": ["string", "null"]}
  }
}`

// contractPayload uses every JSON value type, so the doc and snapshot shapes
// in the goldens prove that payloads come back as JSON, not as strings.
const contractPayload = `{"title":"Contract fixture","kind":"task","status":"todo","tags":["cli","contract"],"estimate":3,"done":false,"owner":{"id":"u-1","name":"Ana"},"due":null}`

var (
	hexCommitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)
	hexTxHashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	txFilePattern    = regexp.MustCompile(`^[0-9]+_(put|patch|delete|merge)\.txpb$`)
)

func TestCLIContract(t *testing.T) {
	isolateCLIEnv(t)

	work := t.TempDir()
	c := &contractRunner{t: t, vars: map[string]string{
		"<repo>":    filepath.Join(work, "ledger.git"),
		"<schema>":  writeContractFile(t, work, "task.schema.json", contractSchema),
		"<payload>": writeContractFile(t, work, "task.json", contractPayload),
		"<db>":      filepath.Join(work, "index.db"),
		"<clone>":   filepath.Join(work, "clone.git"),
	}}
	repo := c.vars["<repo>"]
	db := c.vars["<db>"]
	global := []string{"--json", "--repo", "<repo>", "--sync=false"}
	run := func(name string, args ...string) contractResult {
		t.Helper()
		return c.step(name, append(append([]string{}, global...), args...)...)
	}

	res := run("init", "init", "--name", "contract", "--layout", "sharded", "--history-mode", "append")
	contractExit(t, "init", res, 0)

	res = run("collection_apply", "collection", "apply", contractCollection, "--schema", "<schema>", "--indexes", "kind,status")
	contractExit(t, "collection apply", res, 0)

	put := run("doc_put", "doc", "put", contractCollection, contractDocID, "--file", "<payload>")
	contractExit(t, "doc put", put, 0)
	contractMatch(t, "doc put commit", contractString(t, put.Stdout, "commit"), hexCommitPattern)
	contractMatch(t, "doc put tx_hash", contractString(t, put.Stdout, "tx_hash"), hexTxHashPattern)
	putTxID := contractString(t, put.Stdout, "tx_id")
	if putTxID == "" {
		t.Fatal("doc put: empty tx_id")
	}

	tree, head := contractMainTree(t, repo)
	if head != contractString(t, put.Stdout, "commit") {
		t.Fatalf("doc put reported commit %s, refs/heads/main is %s", contractString(t, put.Stdout, "commit"), head)
	}
	c.vars["<put-state-blob>"] = assertStreamLayout(t, tree, contractCollection, contractDocID, []string{"put"})

	get := run("doc_get", "doc", "get", contractCollection, contractDocID)
	contractExit(t, "doc get", get, 0)
	contractJSONValue(t, "doc get doc", get.Stdout["doc"], contractPayload)
	contractEqual(t, "doc get op", contractString(t, get.Stdout, "op"), "put")
	contractEqual(t, "doc get tx_id", contractString(t, get.Stdout, "tx_id"), putTxID)
	contractMatch(t, "doc get tx_hash", contractString(t, get.Stdout, "tx_hash"), hexTxHashPattern)

	inspect := run("inspect_blob_put", "inspect", "blob", "<put-state-blob>")
	contractExit(t, "inspect blob (put)", inspect, 0)
	contractEqual(t, "inspect object_hash", contractString(t, inspect.Stdout, "object_hash"), c.vars["<put-state-blob>"])
	contractEqual(t, "inspect collection", contractString(t, inspect.Stdout, "collection"), contractCollection)
	contractEqual(t, "inspect doc_id", contractString(t, inspect.Stdout, "doc_id"), contractDocID)
	contractEqual(t, "inspect op", contractString(t, inspect.Stdout, "op"), "put")
	contractEqual(t, "inspect tx_id", contractString(t, inspect.Stdout, "tx_id"), putTxID)
	contractJSONValue(t, "inspect snapshot", inspect.Stdout["snapshot"], contractPayload)

	sync := run("index_sync", "index", "sync", "--db", "<db>", "--mode", "state", "--batch-commits", "200", "--fast", "--fetch=false")
	contractExit(t, "index sync", sync, 0)
	assertSidecarContract(t, db)
	assertSidecarDoc(t, db, head, true)

	del := run("doc_delete", "doc", "delete", contractCollection, contractDocID)
	contractExit(t, "doc delete", del, 0)
	tree, head = contractMainTree(t, repo)
	contractEqual(t, "doc delete commit", contractString(t, del.Stdout, "commit"), head)
	c.vars["<delete-state-blob>"] = assertStreamLayout(t, tree, contractCollection, contractDocID, []string{"put", "delete"})

	gone := run("doc_get_deleted", "doc", "get", contractCollection, contractDocID)
	contractExit(t, "doc get (deleted)", gone, ExitNotFound)
	if gone.Stdout != nil {
		t.Fatalf("doc get (deleted): unexpected stdout %v", gone.Stdout)
	}
	contractEqual(t, "doc get (deleted) kind", contractString(t, gone.Stderr, "kind"), string(KindNotFound))
	contractEqual(t, "doc get (deleted) code", contractNumber(t, gone.Stderr, "code"), fmt.Sprint(ExitNotFound))

	tombstone := run("inspect_blob_delete", "inspect", "blob", "<delete-state-blob>")
	contractExit(t, "inspect blob (delete)", tombstone, 0)
	contractEqual(t, "inspect tombstone op", contractString(t, tombstone.Stdout, "op"), "delete")
	if _, ok := tombstone.Stdout["snapshot"]; ok {
		t.Fatal("inspect blob (delete): a tombstone must not carry a snapshot")
	}

	resync := run("index_sync_incremental", "index", "sync", "--db", "<db>", "--mode", "state", "--batch-commits", "200", "--fast", "--fetch=false")
	contractExit(t, "index sync (incremental)", resync, 0)
	assertSidecarContract(t, db)
	assertSidecarDoc(t, db, head, false)

	verify := run("integrity_verify", "integrity", "verify")
	contractExit(t, "integrity verify", verify, 0)
	contractEqual(t, "integrity verify streams", contractNumber(t, verify.Stdout, "streams"), "1")
	contractEqual(t, "integrity verify valid", contractNumber(t, verify.Stdout, "valid"), "1")

	status := run("status", "status")
	contractExit(t, "status", status, 0)
	// `init` leaves the bare repository's HEAD on refs/heads/master (go-git's
	// default) while every write goes to refs/heads/main, so status cannot
	// resolve a head today. Whenever it reports one, it must be main.
	if _, reported := status.Stdout["head"]; reported {
		contractEqual(t, "status head", contractString(t, status.Stdout, "head"), head)
	}
	manifest, ok := status.Stdout["manifest"].(map[string]any)
	if !ok {
		t.Fatalf("status: manifest missing or not an object: %v", status.Stdout["manifest"])
	}
	contractEqual(t, "status manifest name", contractString(t, manifest, "name"), "contract")
	contractEqual(t, "status manifest stream_layout", contractString(t, manifest, "stream_layout"), "sharded")
	contractEqual(t, "status manifest history_mode", contractString(t, manifest, "history_mode"), "append")

	invalid := run("doc_get_invalid_collection", "doc", "get", "bad/collection", contractDocID)
	contractExit(t, "doc get (invalid collection)", invalid, ExitInvalid)
	contractEqual(t, "doc get (invalid collection) kind", contractString(t, invalid.Stderr, "kind"), string(KindValidation))

	version := run("version", "version")
	contractExit(t, "version", version, 0)

	t.Run("clone", func(t *testing.T) {
		// Cloning a local path goes through git-upload-pack.
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git not available")
		}
		// A clone follows the remote HEAD. Real remotes (GitHub) default to
		// main, but `init` leaves HEAD on the unborn refs/heads/master, which
		// clone rejects with "reference not found"; point it at main like a
		// hosted remote would.
		pointHeadAtMain(t, repo)
		c := &contractRunner{t: t, vars: c.vars}
		res := c.step("clone", "--json", "--sync=false", "clone", "<repo>", "<clone>")
		contractExit(t, "clone", res, 0)
		_, cloneHead := contractMainTree(t, c.vars["<clone>"])
		contractEqual(t, "clone refs/heads/main", cloneHead, head)
	})
}

// isolateCLIEnv clears environment defaults the root command reads, so a
// developer's shell (signing keys, auto-sync, log format) cannot change what
// the contract observes.
func isolateCLIEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"LEDGERDB_GIT_SIGN",
		"LEDGERDB_GIT_SIGN_KEY",
		"LEDGERDB_AUTO_SYNC",
		"LEDGERDB_LOG_LEVEL",
		"LEDGERDB_LOG_FORMAT",
		"LEDGERDB_DURABILITY",
	} {
		t.Setenv(key, "")
	}
}

// invocationOutput is what a spawned `ledgerdb` process would have produced.
type invocationOutput struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// invokeCLI runs a fresh cobra tree in-process exactly like Execute does
// (error normalization, JSON errors on stderr, exit code), minus os.Args and
// os.Exit.
func invokeCLI(t *testing.T, args ...string) invocationOutput {
	t.Helper()
	cmd := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetArgs(args)
	cmd.SetIn(strings.NewReader(""))
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)

	code := 0
	if err := cmd.ExecuteContext(context.Background()); err != nil && !errors.Is(err, pflag.ErrHelp) {
		exitErr := NormalizeError(err)
		if writeErr := writeCLIError(cmd.ErrOrStderr(), exitErr, flagBool(cmd, "json")); writeErr != nil {
			t.Fatalf("write CLI error: %v", writeErr)
		}
		code = exitErr.Code
	}
	return invocationOutput{Stdout: stdout.String(), Stderr: stderr.String(), ExitCode: code}
}

// contractGolden is the on-disk form of one pinned invocation. Stdout and
// Stderr hold JSON shapes; JSON null means the stream must stay empty.
type contractGolden struct {
	Args     []string `json:"args"`
	ExitCode int      `json:"exit_code"`
	Stdout   any      `json:"stdout"`
	Stderr   any      `json:"stderr"`
}

// contractResult exposes the decoded output so tests can assert on values the
// goldens deliberately ignore.
type contractResult struct {
	ExitCode int
	Stdout   map[string]any
	Stderr   map[string]any
}

type contractRunner struct {
	t *testing.T
	// vars maps whole-argument placeholders (kept in the goldens) to the
	// volatile values used at run time (temp paths, blob hashes).
	vars map[string]string
}

func (c *contractRunner) step(name string, args ...string) contractResult {
	c.t.Helper()
	out := invokeCLI(c.t, c.expand(args)...)

	stdout, hasStdout, err := decodeOutputStream(out.Stdout)
	if err != nil {
		c.t.Fatalf("%s: stdout is not a single JSON document: %v\n%s", name, err, out.Stdout)
	}
	stderr, hasStderr, err := decodeOutputStream(out.Stderr)
	if err != nil {
		c.t.Fatalf("%s: stderr is not a single JSON document: %v\n%s", name, err, out.Stderr)
	}

	got := normalizeGolden(c.t, contractGolden{
		Args:     args,
		ExitCode: out.ExitCode,
		Stdout:   streamShape(stdout, hasStdout),
		Stderr:   streamShape(stderr, hasStderr),
	})
	c.compareGolden(name, got)

	return contractResult{ExitCode: out.ExitCode, Stdout: asJSONObject(stdout), Stderr: asJSONObject(stderr)}
}

func (c *contractRunner) expand(args []string) []string {
	expanded := make([]string, len(args))
	for i, arg := range args {
		if value, ok := c.vars[arg]; ok {
			expanded[i] = value
			continue
		}
		expanded[i] = arg
	}
	return expanded
}

func (c *contractRunner) compareGolden(name string, got contractGolden) {
	c.t.Helper()
	path := filepath.Join(contractGoldenDir, name+".golden.json")
	if *updateGolden {
		writeGolden(c.t, path, got)
		return
	}

	data, err := os.ReadFile(path)
	if err != nil {
		c.t.Fatalf("%s: read golden (create it with -update): %v", name, err)
	}
	var want contractGolden
	if err := json.Unmarshal(data, &want); err != nil {
		c.t.Fatalf("%s: parse golden %s: %v", name, path, err)
	}
	if reflect.DeepEqual(want, got) {
		return
	}

	breaking, additive := goldenDiff(want, got)
	var report strings.Builder
	for _, line := range breaking {
		report.WriteString("\n  BREAKING  " + line)
	}
	for _, line := range additive {
		report.WriteString("\n  additive  " + line)
	}
	c.t.Errorf("%s: CLI output no longer matches %s:%s\n"+
		"Breaking changes (removed keys, changed types or exit codes) break consumers that read them and must not ship.\n"+
		"Additive changes are allowed by the contract; record them with: go test ./internal/cli -run Contract -update",
		name, path, report.String())
}

func writeGolden(t *testing.T, path string, golden contractGolden) {
	t.Helper()
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	// Placeholders such as <repo> must stay readable in the goldens.
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(golden); err != nil {
		t.Fatalf("encode golden %s: %v", path, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create golden dir: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write golden %s: %v", path, err)
	}
}

// normalizeGolden round-trips a golden through JSON so in-memory values have
// the same dynamic types as values decoded from disk.
func normalizeGolden(t *testing.T, golden contractGolden) contractGolden {
	t.Helper()
	data, err := json.Marshal(golden)
	if err != nil {
		t.Fatalf("encode golden: %v", err)
	}
	var normalized contractGolden
	if err := json.Unmarshal(data, &normalized); err != nil {
		t.Fatalf("decode golden: %v", err)
	}
	return normalized
}

// decodeOutputStream parses a whole output stream as exactly one JSON document.
// present is false when the stream is empty.
func decodeOutputStream(stream string) (value any, present bool, err error) {
	if strings.TrimSpace(stream) == "" {
		return nil, false, nil
	}
	decoder := json.NewDecoder(strings.NewReader(stream))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, true, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, true, errors.New("unexpected data after the JSON document")
	}
	return value, true, nil
}

// streamShape returns nil (golden `null`) for an empty stream, otherwise the
// shape of the document.
func streamShape(value any, present bool) any {
	if !present {
		return nil
	}
	return jsonShape(value)
}

// jsonShape replaces every scalar by its JSON type name. Arrays keep the
// distinct shapes of their elements, so a golden pins what an element looks
// like rather than how many there are.
func jsonShape(value any) any {
	switch v := value.(type) {
	case map[string]any:
		shape := make(map[string]any, len(v))
		for key, child := range v {
			shape[key] = jsonShape(child)
		}
		return shape
	case []any:
		elements := []any{}
		for _, child := range v {
			childShape := jsonShape(child)
			if !containsShape(elements, childShape) {
				elements = append(elements, childShape)
			}
		}
		return elements
	case string:
		return "string"
	case json.Number, float64:
		return "number"
	case bool:
		return "boolean"
	case nil:
		return "null"
	default:
		return fmt.Sprintf("unsupported %T", v)
	}
}

func containsShape(shapes []any, shape any) bool {
	for _, existing := range shapes {
		if reflect.DeepEqual(existing, shape) {
			return true
		}
	}
	return false
}

// goldenDiff classifies differences: anything a parser could trip over is
// breaking, new keys or new output are additive.
func goldenDiff(want, got contractGolden) (breaking, additive []string) {
	if !reflect.DeepEqual(want.Args, got.Args) {
		breaking = append(breaking, fmt.Sprintf("invocation changed from %q to %q (test edit?)", want.Args, got.Args))
	}
	if want.ExitCode != got.ExitCode {
		breaking = append(breaking, fmt.Sprintf("exit code changed from %d to %d", want.ExitCode, got.ExitCode))
	}
	for _, stream := range []struct {
		name      string
		want, got any
	}{{"stdout", want.Stdout, got.Stdout}, {"stderr", want.Stderr, got.Stderr}} {
		b, a := shapeDiff(stream.name, stream.want, stream.got)
		breaking = append(breaking, b...)
		additive = append(additive, a...)
	}
	return breaking, additive
}

func shapeDiff(path string, want, got any) (breaking, additive []string) {
	if reflect.DeepEqual(want, got) {
		return nil, nil
	}
	switch w := want.(type) {
	case nil:
		return nil, []string{path + ": output added"}
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			break
		}
		for _, key := range sortedShapeKeys(w) {
			child, present := g[key]
			if !present {
				breaking = append(breaking, path+"."+key+": removed")
				continue
			}
			b, a := shapeDiff(path+"."+key, w[key], child)
			breaking = append(breaking, b...)
			additive = append(additive, a...)
		}
		for _, key := range sortedShapeKeys(g) {
			if _, present := w[key]; !present {
				additive = append(additive, path+"."+key+": added")
			}
		}
		return breaking, additive
	case []any:
		if g, ok := got.([]any); ok && len(w) == 1 && len(g) == 1 {
			return shapeDiff(path+"[]", w[0], g[0])
		}
	}
	return []string{fmt.Sprintf("%s: changed from %s to %s", path, shapeLabel(want), shapeLabel(got))}, nil
}

func shapeLabel(shape any) string {
	switch s := shape.(type) {
	case nil:
		return "no output"
	case string:
		return s
	case map[string]any:
		return "an object"
	default:
		data, _ := json.Marshal(s)
		return string(data)
	}
}

func sortedShapeKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func asJSONObject(value any) map[string]any {
	object, _ := value.(map[string]any)
	return object
}

// contractMainTree returns the tree and commit hash of refs/heads/main.
func contractMainTree(t *testing.T, repoPath string) (*object.Tree, string) {
	t.Helper()
	repo, err := git.PlainOpen(repoPath)
	if err != nil {
		t.Fatalf("open %s: %v", repoPath, err)
	}
	ref, err := repo.Reference(plumbing.NewBranchReferenceName("main"), true)
	if err != nil {
		t.Fatalf("resolve refs/heads/main: %v", err)
	}
	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		t.Fatalf("read main commit: %v", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		t.Fatalf("read main tree: %v", err)
	}
	return tree, ref.Hash().String()
}

func pointHeadAtMain(t *testing.T, repoPath string) {
	t.Helper()
	repo, err := git.PlainOpen(repoPath)
	if err != nil {
		t.Fatalf("open %s: %v", repoPath, err)
	}
	head := plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("main"))
	if err := repo.Storer.SetReference(head); err != nil {
		t.Fatalf("point HEAD at main: %v", err)
	}
}

// assertStreamLayout pins the on-disk layout consumers read straight from git:
// only `documents` and `state` at the root, sharded stream directories named
// after sha256("<collection>/<doc id>"), a HEAD file per stream naming its
// newest tx file, and a materialized state entry. It returns the git blob hash
// of the state entry (`state/.../tx/current.txpb`).
func assertStreamLayout(t *testing.T, tree *object.Tree, collection, docID string, wantOps []string) string {
	t.Helper()
	var roots []string
	for _, entry := range tree.Entries {
		if entry.Mode != filemode.Dir {
			t.Errorf("tree root entry %q is not a directory", entry.Name)
		}
		roots = append(roots, entry.Name)
	}
	if !reflect.DeepEqual(roots, []string{"documents", "state"}) {
		t.Fatalf("tree root must contain exactly [documents state] (consumers reject anything else), got %q", roots)
	}

	sum := sha256.Sum256([]byte(collection + "/" + docID))
	docHash := hex.EncodeToString(sum[:])
	shard := docHash[0:2] + "/" + docHash[2:4] + "/DOC_" + docHash
	streamDir := "documents/" + collection + "/" + shard
	stateDir := "state/" + collection + "/" + shard

	txTree, err := tree.Tree(streamDir + "/tx")
	if err != nil {
		t.Fatalf("stream tx directory %s/tx: %v", streamDir, err)
	}
	var txNames, ops []string
	for _, entry := range txTree.Entries {
		match := txFilePattern.FindStringSubmatch(entry.Name)
		if match == nil {
			t.Fatalf("tx file %q does not match <unixnano>_<op>.txpb", entry.Name)
		}
		txNames = append(txNames, entry.Name)
		ops = append(ops, match[1])
	}
	if !reflect.DeepEqual(ops, wantOps) {
		t.Fatalf("stream tx files %q: want ops %q", txNames, wantOps)
	}
	if head := contractTreeFile(t, tree, streamDir+"/HEAD"); strings.TrimSpace(head) != "tx/"+txNames[len(txNames)-1] {
		t.Fatalf("stream HEAD = %q, want it to name the newest tx file tx/%s", head, txNames[len(txNames)-1])
	}

	if head := contractTreeFile(t, tree, stateDir+"/HEAD"); strings.TrimSpace(head) != "tx/current.txpb" {
		t.Fatalf("state HEAD = %q, want tx/current.txpb", head)
	}
	state, err := tree.File(stateDir + "/tx/current.txpb")
	if err != nil {
		t.Fatalf("state entry %s/tx/current.txpb: %v", stateDir, err)
	}
	return state.Hash.String()
}

func contractTreeFile(t *testing.T, tree *object.Tree, path string) string {
	t.Helper()
	file, err := tree.File(path)
	if err != nil {
		t.Fatalf("tree file %s: %v", path, err)
	}
	content, err := file.Contents()
	if err != nil {
		t.Fatalf("read tree file %s: %v", path, err)
	}
	return content
}

// assertSidecarContract checks the tables and columns external readers query.
// Extra tables and columns are allowed.
func assertSidecarContract(t *testing.T, dbPath string) {
	t.Helper()
	db := openContractSidecar(t, dbPath)
	required := []struct {
		table   string
		columns []string
	}{
		{"ledger_index_state", []string{"id", "last_commit", "last_state_tree"}},
		{"collection_registry", []string{"collection", "table_name"}},
		{"collection_" + contractCollection, []string{"doc_id", "payload", "tx_hash", "tx_id", "op", "schema_version", "updated_at", "deleted"}},
	}
	for _, want := range required {
		columns := map[string]bool{}
		rows, err := db.Query("SELECT name FROM pragma_table_info(?)", want.table)
		if err != nil {
			t.Fatalf("sidecar table_info(%s): %v", want.table, err)
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatalf("scan table_info(%s): %v", want.table, err)
			}
			columns[name] = true
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("close table_info(%s): %v", want.table, err)
		}
		if len(columns) == 0 {
			t.Fatalf("sidecar table %s is missing", want.table)
		}
		for _, column := range want.columns {
			if !columns[column] {
				t.Errorf("sidecar table %s lacks column %s", want.table, column)
			}
		}
	}

	var tableName string
	if err := db.QueryRow("SELECT table_name FROM collection_registry WHERE collection = ?", contractCollection).Scan(&tableName); err != nil {
		t.Fatalf("collection_registry row for %s: %v", contractCollection, err)
	}
	contractEqual(t, "collection_registry table_name", tableName, "collection_"+contractCollection)
}

// assertSidecarDoc checks what a reader sees after a sync: the index is at
// head, and the document is either live with a readable payload or gone.
func assertSidecarDoc(t *testing.T, dbPath, head string, live bool) {
	t.Helper()
	db := openContractSidecar(t, dbPath)

	var lastCommit string
	if err := db.QueryRow("SELECT last_commit FROM ledger_index_state WHERE id = 1").Scan(&lastCommit); err != nil {
		t.Fatalf("read ledger_index_state: %v", err)
	}
	contractEqual(t, "ledger_index_state.last_commit", lastCommit, head)

	var payload string
	err := db.QueryRow(`SELECT CAST(payload AS TEXT) FROM "collection_`+contractCollection+`" WHERE doc_id = ? AND deleted = 0`, contractDocID).Scan(&payload)
	switch {
	case live && err != nil:
		t.Fatalf("live sidecar row for %s: %v", contractDocID, err)
	case live:
		contractJSONText(t, "sidecar payload", payload, contractPayload)
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		t.Fatalf("query sidecar row for %s: %v", contractDocID, err)
	default:
		t.Fatalf("deleted document %s is still live in the sidecar", contractDocID)
	}
}

func openContractSidecar(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sidecar: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close sidecar: %v", err)
		}
	})
	return db
}

func writeContractFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

func contractExit(t *testing.T, label string, res contractResult, want int) {
	t.Helper()
	if res.ExitCode != want {
		t.Fatalf("%s: exit code %d, want %d (stderr: %v)", label, res.ExitCode, want, res.Stderr)
	}
}

func contractEqual(t *testing.T, label, got, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %q, want %q", label, got, want)
	}
}

func contractMatch(t *testing.T, label, got string, pattern *regexp.Regexp) {
	t.Helper()
	if !pattern.MatchString(got) {
		t.Fatalf("%s = %q, want it to match %s", label, got, pattern)
	}
}

// contractJSONText compares JSON semantically: canonicalization may reorder
// keys, but the document must carry the same values.
func contractJSONText(t *testing.T, label, got, want string) {
	t.Helper()
	var gotValue, wantValue any
	if err := json.Unmarshal([]byte(want), &wantValue); err != nil {
		t.Fatalf("%s: bad fixture: %v", label, err)
	}
	if err := json.Unmarshal([]byte(got), &gotValue); err != nil {
		t.Fatalf("%s: not JSON: %v (%s)", label, err, got)
	}
	if !reflect.DeepEqual(gotValue, wantValue) {
		t.Fatalf("%s = %s, want %s", label, got, want)
	}
}

// contractJSONValue compares an already decoded value, so a payload that came
// back double-encoded as a JSON string fails.
func contractJSONValue(t *testing.T, label string, got any, want string) {
	t.Helper()
	data, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("%s: re-encode: %v", label, err)
	}
	contractJSONText(t, label, string(data), want)
}

func contractString(t *testing.T, object map[string]any, key string) string {
	t.Helper()
	value, ok := object[key].(string)
	if !ok {
		t.Fatalf("JSON key %q is missing or not a string in %v", key, object)
	}
	return value
}

func contractNumber(t *testing.T, object map[string]any, key string) string {
	t.Helper()
	value, ok := object[key].(json.Number)
	if !ok {
		t.Fatalf("JSON key %q is missing or not a number in %v", key, object)
	}
	return value.String()
}
