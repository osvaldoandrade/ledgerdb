package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// withMainTree is the prologue of every read of main of the repository of
// s: it checks ctx, takes the handle of the repository and loads the tree of
// main through it.
//
// Guarantees: on success the caller holds the handle, reads through tree
// and calls release exactly once when it is done; on error nothing is held.
// Errors: ctx.Err() before anything is read; the errors of acquireRepo;
// those of loadMain, domain.ErrDocNotFound, bare, among them when main does
// not exist.
// Concurrency: takes the handle of the repository; main is resolved once,
// so what the caller reads is one commit's view.
//
// Time: O(p + r + t) | Space: O(t), where p is the cost of taking the
// handle (see acquireRepo), r the size of packed-refs, read only when the
// loose ref is missing, and t the size of the root tree.
func (s *Store) withMainTree(ctx context.Context) (*object.Tree, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return nil, nil, err
	}
	_, tree, err := loadMain(repo)
	if err != nil {
		release()
		return nil, nil, err
	}
	return tree, release, nil
}

// LoadHeadTx returns the transaction the HEAD file of streamPath names on
// main of the repository of s, a stream or a state entry alike, with its
// path in the tree.
//
// Errors: those of withMainTree; domain.ErrDocNotFound, bare, when main, the
// HEAD file or the transaction it names does not exist, or HEAD is blank;
// the errors of resolveHead and readTreeFile.
// Concurrency: holds the handle of the repository for the read; main is
// resolved once, so the result is one commit's view.
//
// Time: O(p + T + x) | Space: O(T + x), where p is the cost of taking the
// handle (see acquireRepo), T the size of the trees on the path to the
// stream and x the size of the transaction.
func (s *Store) LoadHeadTx(ctx context.Context, streamPath string) (chain.TxBlob, error) {
	tree, release, err := s.withMainTree(ctx)
	if err != nil {
		return chain.TxBlob{}, err
	}
	defer release()

	streamPath = normalizeTreePath(streamPath)
	rel, err := resolveHead(tree, path.Join(streamPath, domain.StreamHeadFile))
	if err != nil {
		return chain.TxBlob{}, err
	}
	if len(rel) == 0 {
		return chain.TxBlob{}, domain.ErrDocNotFound
	}
	txPath := path.Join(streamPath, string(rel))
	txBytes, err := readTreeFile(tree, txPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return chain.TxBlob{}, domain.ErrDocNotFound
		}
		return chain.TxBlob{}, err
	}
	return chain.TxBlob{Path: txPath, Bytes: txBytes}, nil
}

// LoadStreamTxs returns every transaction file of the stream's tx/
// directory on main of the repository of s, in the tree's order (by name, as git sorts entries),
// each with its path in the tree. Subdirectories and files without the .txpb
// extension are skipped.
//
// Errors: those of withMainTree (domain.ErrDocNotFound without main);
// ctx.Err(), checked between files; domain.ErrDocNotFound, bare, when the
// stream or its tx/ directory does not exist; "read stream tree: ..." or
// "read tx tree: ..." wrapping go-git's error; the errors of readBlob.
// Concurrency: holds the handle of the repository for the whole read.
//
// Time: O(p + T + X) | Space: O(T + X), where p is the cost of taking the
// handle (see acquireRepo), T the size of the trees on the path to tx/ and
// X the total size of the transactions.
func (s *Store) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	tree, release, err := s.withMainTree(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	streamPath = normalizeTreePath(streamPath)
	streamTree, err := tree.Tree(streamPath)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return nil, domain.ErrDocNotFound
		}
		return nil, fmt.Errorf("read stream tree: %w", err)
	}

	txTree, err := streamTree.Tree(domain.TxDirName)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return nil, domain.ErrDocNotFound
		}
		return nil, fmt.Errorf("read tx tree: %w", err)
	}

	var blobs []chain.TxBlob
	for _, entry := range txTree.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.Mode == filemode.Dir {
			continue
		}
		if !strings.HasSuffix(entry.Name, domain.TxFileExt) {
			continue
		}
		blobBytes, err := readBlob(txTree, entry)
		if err != nil {
			return nil, err
		}
		blobs = append(blobs, chain.TxBlob{
			Path:  path.Join(streamPath, domain.TxDirName, entry.Name),
			Bytes: blobBytes,
		})
	}

	return blobs, nil
}

// WalkStreamTxs implements chain.StreamWalker on the repository of s. It
// resolves main once, then reads the stream's tx blobs newest first inside a
// single repository acquisition and stops as soon as fn asks to, so a reader
// that only needs the txs after the newest snapshot never touches older
// blobs. The visiting order is documented on chain.StreamWalker; fn must not
// call back into the store.
//
// Errors: ctx.Err(), checked before the read and before each blob; "invalid
// walk start ..." for an opts.From that could leave tx/; the errors of
// withMainTree (domain.ErrDocNotFound without main);
// domain.ErrDocNotFound, bare, when the stream does not exist or, without
// opts.From, its HEAD file is missing or blank; "read stream tree: ..." or
// "read tx tree: ..." wrapping go-git's error; "stream tx missing at
// <path>" when HEAD names a file that does not exist; the errors of readBlob;
// fn's errors, as they are. A From that names no file visits nothing and
// returns nil.
// Concurrency: holds the handle of the repository for the whole walk, fn's
// calls included.
//
// Time: O(p + T + n·log n + X) | Space: O(T + n + x), where p is the cost
// of taking the handle (see acquireRepo), T the size of the trees on the
// path to tx/, n the number of transaction files, X the total size of the
// ones visited and x the largest of them.
func (s *Store) WalkStreamTxs(ctx context.Context, streamPath string, opts chain.WalkOptions, fn func(chain.TxBlob) (bool, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	from := strings.TrimSpace(opts.From)
	if from != "" && !isPlainTxName(from) {
		return fmt.Errorf("invalid walk start %q", opts.From)
	}
	tree, release, err := s.withMainTree(ctx)
	if err != nil {
		return err
	}
	defer release()

	streamPath = normalizeTreePath(streamPath)
	streamTree, err := tree.Tree(streamPath)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return domain.ErrDocNotFound
		}
		return fmt.Errorf("read stream tree: %w", err)
	}
	txTree, files, err := listTxFiles(streamTree)
	if err != nil {
		return err
	}

	visit := func(entry object.TreeEntry) (bool, error) {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		data, err := readBlob(txTree, entry)
		if err != nil {
			return true, err
		}
		return fn(chain.TxBlob{Path: path.Join(streamPath, domain.TxDirName, entry.Name), Bytes: data})
	}

	if from != "" {
		start := sort.Search(len(files), func(i int) bool { return !newerTxFile(files[i], txFileOf(from)) })
		if start == len(files) || files[start].entry.Name != from {
			return nil
		}
		for _, file := range files[start:] {
			if stop, err := visit(file.entry); err != nil || stop {
				return err
			}
		}
		return nil
	}

	headName, stop, err := visitHead(streamTree, txTree, streamPath, files, fn)
	if err != nil || stop {
		return err
	}
	for _, file := range files {
		if file.entry.Name == headName {
			continue
		}
		if stop, err := visit(file.entry); err != nil || stop {
			return err
		}
	}
	return nil
}

// visitHead delivers the tx HEAD points to and returns its name when it lives
// in tx/ (so the walk does not deliver it twice).
//
// Guarantees: stop is true when visitHead itself fails, and fn's results
// come back as they are; a HEAD naming a file outside tx/ is read from the
// stream's tree, and its name comes back empty.
// Errors: domain.ErrDocNotFound, bare, when the HEAD file is missing or blank;
// "stream tx missing at <path>" when the file it names does not exist; the
// errors of resolveHead, readTreeFile and readBlob; fn's error, as it is.
// Requires: files is listTxFiles(streamTree); the caller holds the handle.
//
// Time: O(n + T + x) | Space: O(T + x), where n is len(files), T the size of
// the trees under the stream on the way to the file and x its size.
func visitHead(streamTree, txTree *object.Tree, streamPath string, files []txFile, fn func(chain.TxBlob) (bool, error)) (string, bool, error) {
	rel, err := resolveHead(streamTree, domain.StreamHeadFile)
	if err != nil {
		return "", true, err
	}
	if len(rel) == 0 {
		return "", true, domain.ErrDocNotFound
	}
	relPath := string(rel)
	headPath := path.Join(streamPath, relPath)

	headName := ""
	if dir, name := path.Split(relPath); path.Clean(dir) == domain.TxDirName && txTree != nil {
		headName = name
	}
	var data []byte
	if i := findTxFile(files, headName); i >= 0 {
		data, err = readBlob(txTree, files[i].entry)
	} else {
		headName = ""
		data, err = readTreeFile(streamTree, relPath)
	}
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", true, fmt.Errorf("stream tx missing at %s", headPath)
		}
		return "", true, err
	}
	stop, err := fn(chain.TxBlob{Path: headPath, Bytes: data})
	return headName, stop, err
}

// txFile is a tx/ entry with its parsed sort key.
//
// Invariants: numeric reports whether the name begins with a decimal int64
// followed by "_", and nanos is that number (0 otherwise).
type txFile struct {
	entry   object.TreeEntry
	nanos   int64
	numeric bool
}

// txFileOf parses the sort key of the tx file called name; the entry holds
// only the name.
//
// Time: O(l) | Space: O(1), where l is len(name).
func txFileOf(name string) txFile {
	file := txFile{entry: object.TreeEntry{Name: name}}
	if prefix, _, ok := strings.Cut(name, "_"); ok {
		if n, err := strconv.ParseInt(prefix, 10, 64); err == nil {
			file.nanos, file.numeric = n, true
		}
	}
	return file
}

// newerTxFile orders tx files newest first: by the unix-nanos prefix of
// "<nanos>_<op>.txpb", then by name. Names without a numeric prefix (the
// amend-mode current.txpb) sort as oldest. Comparing the parsed number, not
// the string, keeps timestamps with different digit counts in order.
//
// Guarantees: a strict weak order, so sort.Slice and sort.Search agree on
// it.
//
// Time: O(l) | Space: O(1), where l is the length of the shorter name.
func newerTxFile(a, b txFile) bool {
	if a.numeric != b.numeric {
		return a.numeric
	}
	if a.nanos != b.nanos {
		return a.nanos > b.nanos
	}
	return a.entry.Name > b.entry.Name
}

// listTxFiles returns the stream's tx/ tree and its tx files, newest first.
// A stream without tx/ yields a nil tree and no files.
//
// Errors: "read tx tree: ..." wrapping go-git's error.
// Requires: the caller holds the handle the tree was read through.
//
// Time: O(t + n·log n) | Space: O(n), where t is the size of the tx/ tree and
// n the number of its tx files.
func listTxFiles(streamTree *object.Tree) (*object.Tree, []txFile, error) {
	txTree, err := streamTree.Tree(domain.TxDirName)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("read tx tree: %w", err)
	}
	files := make([]txFile, 0, len(txTree.Entries))
	for _, entry := range txTree.Entries {
		if entry.Mode == filemode.Dir || !strings.HasSuffix(entry.Name, domain.TxFileExt) {
			continue
		}
		file := txFileOf(entry.Name)
		file.entry = entry
		files = append(files, file)
	}
	sort.Slice(files, func(i, j int) bool { return newerTxFile(files[i], files[j]) })
	return txTree, files, nil
}

// findTxFile returns the index of the file called name in files, or -1 when
// name is empty or absent.
//
// Why a linear search: it runs once per walk, and files is sorted by time,
// not by name.
//
// Time: O(n) | Space: O(1), where n is len(files).
func findTxFile(files []txFile, name string) int {
	if name == "" {
		return -1
	}
	for i := range files {
		if files[i].entry.Name == name {
			return i
		}
	}
	return -1
}

// isPlainTxName rejects names that could leave the stream's tx/ directory.
//
// Time: O(l) | Space: O(1), where l is len(name).
func isPlainTxName(name string) bool {
	return name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}

// loadMain returns the commit refs/heads/main points to and its tree. The
// caller must hold the repository handle (acquireRepo) while it reads
// through them.
//
// Errors: domain.ErrDocNotFound, bare, when main does not exist; "read main
// ref: ...", "read main commit: ..." or "read main tree: ..." wrapping
// go-git's error.
//
// Time: O(r + t) | Space: O(t), where r is the size of packed-refs, which
// go-git reads when the loose ref is missing, and t the size of the root
// tree.
func loadMain(repo *git.Repository) (*object.Commit, *object.Tree, error) {
	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return nil, nil, domain.ErrDocNotFound
		}
		return nil, nil, fmt.Errorf("read main ref: %w", err)
	}
	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		return nil, nil, fmt.Errorf("read main commit: %w", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, nil, fmt.Errorf("read main tree: %w", err)
	}
	return commit, tree, nil
}

// readBlob returns the content of the blob entry names in tree.
//
// Errors: "read blob: ..." wrapping go-git's error.
// Requires: the caller holds the handle the tree was read through.
//
// Time: O(x) | Space: O(x), where x is the size of the blob.
func readBlob(tree *object.Tree, entry object.TreeEntry) ([]byte, error) {
	file, err := tree.TreeEntryFile(&entry)
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}
	data, err := blobBytes(&file.Blob)
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}
	return data, nil
}
