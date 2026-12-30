package gitrepo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// rawTree encodes entries as git stores a tree, in the order given: the
// input of treeEntryAt. Modes are written as go-git writes them (%o).
func rawTree(entries ...object.TreeEntry) []byte {
	var data bytes.Buffer
	for _, e := range entries {
		fmt.Fprintf(&data, "%o %s\x00", uint32(e.Mode), e.Name)
		data.Write(e.Hash[:])
	}
	return data.Bytes()
}

// goGitEntry is go-git's lookup of name in the tree data encodes: the
// reference treeEntryAt must agree with. decoded is false when go-git
// refuses the bytes.
func goGitEntry(t testing.TB, data []byte, name string) (id plumbing.Hash, found, decoded bool) {
	t.Helper()
	obj := &plumbing.MemoryObject{}
	obj.SetType(plumbing.TreeObject)
	if _, err := obj.Write(data); err != nil {
		t.Fatal(err)
	}
	tree := &object.Tree{}
	if err := tree.Decode(obj); err != nil {
		return id, false, false
	}
	entry, err := tree.FindEntry(name)
	if err != nil {
		return id, false, true
	}
	return entry.Hash, true, true
}

// TestTreeEntryAtAnswersAsGoGit checks the scan of a stored tree against
// go-git's lookup in the decoded one, for every name of trees that hold
// what makes the two differ when the scan is wrong: a file and a directory
// that share a prefix (git sorts the directory as if its name ended in
// "/"), names that are prefixes of each other, two entries of one name, and
// entries out of order, which go-git's lookup stops at.
func TestTreeEntryAtAnswersAsGoGit(t *testing.T) {
	t.Parallel()
	id := func(n byte) plumbing.Hash { return plumbing.Hash{n, 0, n} } // a zero byte inside: ids are not text
	file := func(name string, n byte) object.TreeEntry {
		return object.TreeEntry{Name: name, Mode: filemode.Regular, Hash: id(n)}
	}
	dir := func(name string, n byte) object.TreeEntry {
		return object.TreeEntry{Name: name, Mode: filemode.Dir, Hash: id(n)}
	}
	trees := map[string][]object.TreeEntry{
		"empty":             nil,
		"sorted":            {file("HEAD", 1), dir("a", 2), file("a.b", 3), file("a0", 4), dir("tx", 5)},
		"dir sorts by a/":   {file("a-b", 1), dir("a", 2), file("a0", 3)},
		"file before dir":   {file("a", 1), file("a-b", 2), dir("a", 3)},
		"prefixes":          {file("DOC_1", 1), dir("DOC_10", 2), dir("DOC_1x", 3), file("DOC_2", 4)},
		"out of order":      {file("z", 1), file("a", 2), dir("m", 3)},
		"out of order late": {file("a", 1), file("c", 2), file("b", 3), file("d", 4)},
		"executable":        {{Name: "run", Mode: filemode.Executable, Hash: id(1)}, {Name: "sub", Mode: filemode.Submodule, Hash: id(2)}},
	}
	names := []string{"HEAD", "a", "a.b", "a-b", "a0", "tx", "b", "c", "d", "m", "z", "DOC_1", "DOC_10", "DOC_1x", "DOC_2", "DOC_", "DOC_3", "run", "sub", "zz", "A"}
	for label, entries := range trees {
		data := rawTree(entries...)
		for _, name := range names {
			wantID, wantFound, decoded := goGitEntry(t, data, name)
			if !decoded {
				t.Fatalf("%s: go-git refuses the tree of the test", label)
			}
			gotID, found, sound := treeEntryAt(data, name)
			if !sound || found != wantFound || gotID != wantID {
				t.Errorf("%s: treeEntryAt(%q) = %s, found %v, sound %v; go-git finds %s, %v", label, name, gotID, found, sound, wantID, wantFound)
			}
		}
	}
}

// TestTreeEntryAtRefusesWhatIsNoTree checks that bytes go-git does not
// decode are reported as unsound when the scan passes them, so that the
// caller asks go-git, and that an entry before the damage is still found.
func TestTreeEntryAtRefusesWhatIsNoTree(t *testing.T) {
	t.Parallel()
	good := rawTree(object.TreeEntry{Name: "a", Mode: filemode.Regular, Hash: plumbing.Hash{1}})
	for label, damage := range map[string][]byte{
		"no mode terminator": []byte("100644"),
		"mode not octal":     []byte("10x644 b\x00" + strings.Repeat("h", 20)),
		"mode too long":      []byte("100644100644 b\x00" + strings.Repeat("h", 20)),
		"empty mode":         []byte(" b\x00" + strings.Repeat("h", 20)),
		"no name terminator": []byte("100644 b"),
		"empty name":         []byte("100644 \x00" + strings.Repeat("h", 20)),
		"id cut short":       []byte("100644 b\x00" + strings.Repeat("h", 19)),
	} {
		data := append(bytes.Clone(good), damage...)
		if _, _, decoded := goGitEntry(t, data, "b"); decoded {
			t.Errorf("%s: go-git decodes the tree, so the case tests nothing", label)
		}
		if _, found, sound := treeEntryAt(data, "b"); found || sound {
			t.Errorf("%s: treeEntryAt past the damage = found %v, sound %v; want neither", label, found, sound)
		}
		if got, found, sound := treeEntryAt(data, "a"); !found || !sound || got != (plumbing.Hash{1}) {
			t.Errorf("%s: the entry before the damage = %s, found %v, sound %v", label, got, found, sound)
		}
	}
}

// FuzzTreeEntryAt checks, on any bytes, that the scan never panics and
// that, whenever go-git decodes the bytes as a tree, the scan gives
// go-git's answer for the name.
func FuzzTreeEntryAt(f *testing.F) {
	f.Add(rawTree(object.TreeEntry{Name: "HEAD", Mode: filemode.Regular, Hash: plumbing.Hash{1}}, object.TreeEntry{Name: "tx", Mode: filemode.Dir, Hash: plumbing.Hash{2}}), "tx")
	f.Add([]byte("40000 a\x00"), "a")
	// A mode of more digits than 32 bits need, all of them zeros before:
	// go-git decodes it, and the scan refused it as no tree.
	f.Add([]byte("00000000000 0\x00"+strings.Repeat("0", 20)), "0")
	f.Add([]byte("37777777777 0\x00"+strings.Repeat("0", 20)), "0")
	f.Add([]byte("40000000000 0\x00"+strings.Repeat("0", 20)), "0")
	f.Add([]byte{}, "")
	f.Fuzz(func(t *testing.T, data []byte, name string) {
		gotID, found, sound := treeEntryAt(data, name)
		if strings.ContainsAny(name, "/\\") || name == "" {
			return // the lookups differ on paths: the scan takes one name
		}
		wantID, wantFound, decoded := goGitEntry(t, data, name)
		if !decoded {
			return
		}
		if _, err := (&object.Tree{}).FindEntry(name); err != nil && !errors.Is(err, object.ErrEntryNotFound) {
			return // a name go-git refuses to look up (plainTreePath keeps those from the scan)
		}
		if !sound || found != wantFound || gotID != wantID {
			t.Fatalf("treeEntryAt(%q, %q) = %s, found %v, sound %v; go-git finds %s, %v", data, name, gotID, found, sound, wantID, wantFound)
		}
	})
}

// TestPlainTreePathNeverPassesWhatGoGitRefuses checks the guard of the
// direct lookup against go-git's own check of a path: every path the guard
// passes go-git looks up (it answers "not found" in an empty tree, not
// "invalid path"), and the paths LedgerDB writes pass.
func TestPlainTreePathNeverPassesWhatGoGitRefuses(t *testing.T) {
	t.Parallel()
	refused := func(p string) bool {
		_, err := (&object.Tree{}).FindEntry(p)
		return err != nil && strings.Contains(err.Error(), "invalid path")
	}
	plain := []string{
		"state/users/bf/fe/DOC_ab12", "documents/a b/DOC_x/tx/1700000000000000000_put.txpb", "tx/current.txpb",
		"documents/éa/DOC_x", "documents/a:b/DOC_x", "a", "git~2", "gitx1",
	}
	for _, p := range plain {
		if !plainTreePath(p) || refused(p) {
			t.Errorf("%q: plain %v, refused by go-git %v; want a plain path go-git takes", p, plainTreePath(p), refused(p))
		}
	}
	parts := []string{"a", "", ".", "..", ".git", ".GIT", "git~1", "GIT~1", "git~1.x", ".git. ", ".gitmodules", ".x", "x.y", "é", "é.git", "\u200c.git", ".g\u200cit", "a\x00", "a\x1f", "a\x7f", "a\\b", "c:", "C:x", "tx"}
	for _, first := range parts {
		for _, second := range parts {
			for _, p := range []string{first, first + "/" + second, "documents/" + first + "/" + second} {
				if plainTreePath(p) && refused(p) {
					t.Errorf("plainTreePath passes %q, which go-git refuses", p)
				}
			}
		}
	}
}

// headTxFixture is a repository whose main holds, beside two documents the
// store wrote (packed objects), streams committed as files (loose objects)
// with every shape of HEAD a read must tell apart; with gitNames, also a
// collection go-git refuses to look up (.git), which ends a scan of the
// streams.
func headTxFixture(t *testing.T, rt *Runtime, gitNames bool) (*Store, string, []string) {
	t.Helper()
	store, repo := charRepoWithDocs(t, rt, "a", "b")
	const users = "documents/users/"
	files := map[string][]byte{
		users + "DOC_ok/HEAD":                  []byte("tx/2_put.txpb\n"),
		users + "DOC_ok/tx/1_put.txpb":         []byte("first"),
		users + "DOC_ok/tx/2_put.txpb":         []byte("second"),
		users + "DOC_dangling/HEAD":            []byte("tx/9_put.txpb\n"),
		users + "DOC_dangling/tx/1_put.txpb":   []byte("older"),
		users + "DOC_blank/HEAD":               []byte(" \n"),
		users + "DOC_blank/tx/1_put.txpb":      []byte("unnamed"),
		users + "DOC_nohead/tx/1_put.txpb":     []byte("no head"),
		users + "DOC_notx/HEAD":                []byte("tx/1_put.txpb\n"),
		users + "DOC_escapes/HEAD":             []byte("../DOC_ok/tx/2_put.txpb\n"),
		users + "DOC_escapes/tx/1_put.txpb":    []byte("its own"),
		users + "DOC_beside/HEAD":              []byte("loose.txpb\n"),
		users + "DOC_beside/loose.txpb":        []byte("beside tx"),
		users + "DOC_deep/HEAD":                []byte("tx/sub/1_put.txpb\n"),
		users + "DOC_deep/tx/sub/1_put.txpb":   []byte("too deep"),
		users + "DOC_dotdot/HEAD":              []byte("tx/..\n"),
		users + "DOC_dotdot/tx/1_put.txpb":     []byte("x"),
		users + "DOC_txfile/HEAD":              []byte("tx/1_put.txpb\n"),
		users + "DOC_txfile/tx":                []byte("tx is a file here"),
		users + "DOC_empty/HEAD":               []byte("tx/empty.txpb\n"),
		users + "DOC_empty/tx/empty.txpb":      {},
		users + "DOC_file":                     []byte("a file where a stream would be"),
		"documents/é.x/DOC_x/HEAD":             []byte("tx/1_put.txpb\n"),
		"documents/é.x/DOC_x/tx/1_put.txpb":    []byte("wide and dotted"),
		"state/users/DOC_ok/HEAD":              []byte("tx/current.txpb"),
		"state/users/DOC_ok/tx/current.txpb":   []byte("state"),
		"state/users/DOC_escapes/HEAD":         []byte("../DOC_ok/tx/current.txpb\n"),
		"state/users/DOC_dangling/HEAD":        []byte("tx/current.txpb\n"),
		"state/users/DOC_dangling/tx/old.txpb": []byte("not current"),
	}
	if gitNames {
		files["documents/.git/DOC_x/HEAD"] = []byte("tx/1_put.txpb\n")
		files["documents/.git/DOC_x/tx/1_put.txpb"] = []byte("below a name git owns")
	}
	commitFiles(t, repo, files)
	paths := []string{"documents/users", "documents/users/DOC_missing", "documents/none/DOC_x", "state/users/DOC_missing", "", ".", "documents/users/DOC_ok/", "documents//users/DOC_ok", "documents/users/../users/DOC_ok", "./documents/users/DOC_ok", `documents\users\DOC_ok`}
	for name := range files {
		if dir, _, ok := strings.Cut(name, "/HEAD"); ok {
			paths = append(paths, dir)
		}
	}
	return store, repo, append(paths, users+"DOC_nohead", users+"DOC_file")
}

// TestLoadHeadTxReadsAsGoGitDid checks the direct read of a head
// transaction against the read through go-git, which was the only one: for
// every shape of stream and of path, a store whose runtime reads everything
// through go-git and one that looks the trees up directly return the same
// blob and the same error, by text and by class. The packed half of the
// fixture is read from the packs, the committed half from loose objects.
func TestLoadHeadTxReadsAsGoGitDid(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	direct := newTestRuntime(t)
	store, repo, paths := headTxFixture(t, direct, true)
	reference := newTestRuntime(t)
	reference.hooks.goGitOnly = true
	viaGoGit := reference.NewStore(repo, StoreOptions{})

	fallbacks := 0
	direct.hooks.fallback = func(plumbing.Hash, error) { fallbacks++ }
	for _, doc := range []string{"a", "b"} {
		paths = append(paths, domain.StreamPath(domain.StreamLayoutSharded, "users", doc), domain.StatePath(domain.StreamLayoutSharded, "users", doc))
	}
	for _, p := range paths {
		want, wantErr := viaGoGit.LoadHeadTx(ctx, p)
		got, err := store.LoadHeadTx(ctx, p)
		if got.Path != want.Path || !bytes.Equal(got.Bytes, want.Bytes) || (got.Bytes == nil) != (want.Bytes == nil) {
			t.Errorf("LoadHeadTx(%q) = %q, %q; through go-git %q, %q", p, got.Path, got.Bytes, want.Path, want.Bytes)
		}
		if (err == nil) != (wantErr == nil) || (err != nil && (err.Error() != wantErr.Error() ||
			errors.Is(err, domain.ErrDocNotFound) != errors.Is(wantErr, domain.ErrDocNotFound) ||
			errors.Is(err, errHeadTxMissing) != errors.Is(wantErr, errHeadTxMissing))) {
			t.Errorf("LoadHeadTx(%q): %v; through go-git: %v", p, err, wantErr)
		}
	}
	if fallbacks != 0 {
		t.Errorf("%d lookups of the direct reader went to go-git", fallbacks)
	}

	// The stream of the fallback read and of doc log: the same subtree.
	for _, p := range paths {
		want, wantErr := viaGoGit.LoadStreamTxs(ctx, p)
		got, err := store.LoadStreamTxs(ctx, p)
		if fmt.Sprint(got, err) != fmt.Sprint(want, wantErr) || errors.Is(err, domain.ErrDocNotFound) != errors.Is(wantErr, domain.ErrDocNotFound) {
			t.Errorf("LoadStreamTxs(%q) = %v, %v; through go-git %v, %v", p, got, err, want, wantErr)
		}
	}
}

// TestLoadHeadTxDecodesOneEntryOfEachTree is the bound on what the read of
// a document allocates: in a flat collection of 300 documents, whose tree
// go-git decoded whole for each read (some 1,300 allocations), a read
// allocates about a hundred times, whatever the number of documents: what
// go-git's read of the ref and the check of the pack directory cost.
func TestLoadHeadTxDecodesOneEntryOfEachTree(t *testing.T) {
	rt := requireGit(t)
	// The cost of a read, not of opening the pack files again, which the
	// tests of Windows close at every release; they are closed when the
	// test ends, before its directory is removed.
	rt.SetClosePackFilesWhenIdle(false)
	defer rt.Close()
	store, repo := charRepoWithDocs(t, rt)
	files := map[string][]byte{}
	for i := range 300 {
		dir := fmt.Sprintf("state/users/DOC_%064d", i)
		files[dir+"/HEAD"] = []byte("tx/current.txpb\n")
		files[dir+"/tx/current.txpb"] = []byte("state of a document")
	}
	commitFiles(t, repo, files)
	// The trees of a repository LedgerDB wrote are packed: make them so.
	for _, args := range [][]string{{"repack", "-a", "-d", "-q"}, {"prune-packed"}} {
		if out, err := gitCommand(rt, append([]string{"-C", repo}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	rt.invalidateRepo(repo)

	ctx := context.Background()
	stream := fmt.Sprintf("state/users/DOC_%064d", 150)
	read := func() {
		if blob, err := store.LoadHeadTx(ctx, stream); err != nil || string(blob.Bytes) != "state of a document" {
			t.Fatalf("LoadHeadTx = %q, %v", blob.Bytes, err)
		}
	}
	read() // warm the handle
	if allocs := testing.AllocsPerRun(20, read); allocs > 150 {
		t.Fatalf("a read of one document of 300 allocates %.0f times: it decodes the trees on its path", allocs)
	}
}

// TestHeadNamesOnlyAFileOfItsOwnTx checks the rule that keeps a read inside
// its stream: a HEAD whose content is not "tx/<file name>" is refused by
// every reader, in the class of a HEAD that names a missing file
// (errHeadTxMissing), where it used to be followed wherever it led: to the
// transaction of another document, or to a file beside tx/.
func TestHeadNamesOnlyAFileOfItsOwnTx(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _, _ := headTxFixture(t, newTestRuntime(t), false)
	const users = "documents/users/"
	walk := func(stream string) (visited []string, err error) {
		err = store.WalkStreamTxs(ctx, stream, chain.WalkOptions{}, func(blob chain.TxBlob) (bool, error) {
			visited = append(visited, blob.Path)
			return false, nil
		})
		return visited, err
	}

	for _, stream := range []string{"DOC_escapes", "DOC_beside", "DOC_deep", "DOC_dotdot"} {
		blob, err := store.LoadHeadTx(ctx, users+stream)
		if !errors.Is(err, errHeadTxMissing) || !errors.Is(err, domain.ErrDocNotFound) || err.Error() != "document not found" || blob.Bytes != nil {
			t.Errorf("LoadHeadTx(%s) = %q, %v; want no blob and document not found, in the class of a missing head tx", stream, blob.Bytes, err)
		}
		visited, err := walk(users + stream)
		if !errors.Is(err, errHeadTxMissing) || errors.Is(err, domain.ErrDocNotFound) || len(visited) != 0 || !strings.Contains(err.Error(), "HEAD of "+users+stream+" names ") {
			t.Errorf("WalkStreamTxs(%s) visited %v: %v; want nothing and an error of the class that quotes HEAD", stream, visited, err)
		}
	}
	const invalid = `stream tx missing: HEAD of documents/users/DOC_escapes names "../DOC_ok/tx/2_put.txpb", which is no file of its tx directory`
	if _, err := walk(users + "DOC_escapes"); err == nil || err.Error() != invalid {
		t.Errorf("WalkStreamTxs of a HEAD that leaves the stream: %v; want %q", err, invalid)
	}
	if blob, err := store.LoadHeadTx(ctx, "state/users/DOC_escapes"); !errors.Is(err, errHeadTxMissing) || blob.Bytes != nil {
		t.Errorf("LoadHeadTx of a state entry whose HEAD leaves it = %q, %v", blob.Bytes, err)
	}

	// A HEAD that names a file that is not there is of the same class,
	// wherever it is read, with the text each reader always had.
	if _, err := store.LoadHeadTx(ctx, users+"DOC_dangling"); !errors.Is(err, errHeadTxMissing) || !errors.Is(err, domain.ErrDocNotFound) || err.Error() != "document not found" {
		t.Errorf("LoadHeadTx of a dangling HEAD: %v", err)
	}
	if _, err := walk(users + "DOC_dangling"); !errors.Is(err, errHeadTxMissing) || err.Error() != "stream tx missing at "+users+"DOC_dangling/tx/9_put.txpb" {
		t.Errorf("WalkStreamTxs of a dangling HEAD: %v", err)
	}
	scanned := map[string]struct{ head, state error }{}
	if _, err := store.ScanStreams(ctx, integrityapp.ScanOptions{IncludeState: true}, func(data integrityapp.StreamData) error {
		scanned[data.Path] = struct{ head, state error }{data.HeadErr, data.StateErr}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for stream, want := range map[string]struct{ head, state string }{
		"DOC_dangling": {"stream tx missing at " + users + "DOC_dangling/tx/9_put.txpb", "tx missing at state/users/DOC_dangling/tx/current.txpb"},
		"DOC_escapes":  {invalid, `stream tx missing: HEAD of state/users/DOC_escapes names "../DOC_ok/tx/current.txpb", which is no file of its tx directory`},
	} {
		got := scanned[users+stream]
		for side, err := range map[string]error{want.head: got.head, want.state: got.state} {
			if err == nil || err.Error() != side || !errors.Is(err, errHeadTxMissing) {
				t.Errorf("scan of %s: %v; want %q, of the class of a missing head tx", stream, err, side)
			}
		}
	}
	if got := scanned[users+"DOC_ok"]; got.head != nil || got.state != nil {
		t.Errorf("scan of a sound stream reports %v and %v", got.head, got.state)
	}
}
