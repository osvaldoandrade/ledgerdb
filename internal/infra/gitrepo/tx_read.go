package gitrepo

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// headTxDir is what the content of a HEAD file starts with: the directory
// that holds the transaction files of a stream or a state entry, and the
// slash before the name of one.
const headTxDir = domain.TxDirName + "/"

// errHeadTxMissing is the class of a HEAD file, of a stream or of a state
// entry, that names no transaction file of its own directory: the file is
// not there, or what HEAD holds is not "tx/<file name>" and could name a
// file of another stream. It is the domain's sentinel
// (domain.ErrHeadTxMissing), so that a use case and a driver can match it;
// every reader wraps it (errors.Is), each with the text it always gave the
// failure.
var errHeadTxMissing = domain.ErrHeadTxMissing

// headTxError is an error of the class errHeadTxMissing whose text is not
// that of the class: the reader's own.
type headTxError struct {
	text string
	// also is the sentinel the reader's callers matched before the failure
	// had a class, and still match; nil when there was none.
	also error
}

// Error returns the text the reader gives the failure.
func (e *headTxError) Error() string { return e.text }

// Is matches the class, and the sentinel the reader always answered with.
func (e *headTxError) Is(target error) bool {
	return target == errHeadTxMissing || (e.also != nil && target == e.also)
}

// errHeadTxNotFound is what LoadHeadTx answers a HEAD of the class
// errHeadTxMissing with: to its callers the document is not found, as it
// always was (the text and the match of domain.ErrDocNotFound), so that a
// read whose state entry is damaged goes on to the stream. Never modified.
var errHeadTxNotFound error = &headTxError{text: domain.ErrDocNotFound.Error(), also: domain.ErrDocNotFound}

// invalidHead is the error of a HEAD file of the directory dir whose
// content rel is not "tx/<file name>": it wraps errHeadTxMissing.
func invalidHead(dir string, rel []byte) error {
	return fmt.Errorf("%w: HEAD of %s names %q, which is no file of its %s directory", errHeadTxMissing, dir, rel, domain.TxDirName)
}

// isHeadTxName reports whether rel, the content of a HEAD file without the
// white space around it, names a file of the tx/ directory beside it:
// "tx/" and one plain file name (isPlainTxName). Anything else is refused,
// so that what a HEAD holds can never lead a read out of its stream.
//
// Time: O(l) | Space: O(1), where l is len(rel).
func isHeadTxName(rel []byte) bool {
	return len(rel) > len(headTxDir) && string(rel[:len(headTxDir)]) == headTxDir && isPlainTxName(rel[len(headTxDir):])
}

// mainTree is the prologue of the reads of main of the repository of s: it
// checks ctx, takes the handle of the repository and loads the tree of main
// through it.
//
// Guarantees: on success the caller holds the handle, reads through tree
// and calls h.release exactly once when it is done; on error nothing is
// held.
// Errors: ctx.Err(), before anything is read and while it waits for the
// handle; the errors of take; those of loadMain, domain.ErrDocNotFound,
// bare, among them when main does not exist.
// Concurrency: takes the handle of the repository; main is resolved once,
// so what the caller reads is one commit's view.
//
// Time: O(p + r + t) | Space: O(t), where p is the cost of taking the
// handle (see take), r the size of packed-refs, read only when the loose
// ref is missing, and t the size of the root tree.
func (s *Store) mainTree(ctx context.Context) (*repoHandle, *object.Tree, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return nil, nil, err
	}
	_, tree, err := loadMain(h.repo)
	if err != nil {
		h.release()
		return nil, nil, err
	}
	return h, tree, nil
}

// withMainTree is mainTree for the caller that needs the tree and no more
// of the handle than its release (LoadStreamHead).
//
// Guarantees and errors: those of mainTree; release is called exactly once.
//
// Time: see mainTree | Space: O(t), and one closure.
func (s *Store) withMainTree(ctx context.Context) (*object.Tree, func(), error) {
	h, tree, err := s.mainTree(ctx)
	if err != nil {
		return nil, nil, err
	}
	return tree, h.release, nil
}

// LoadHeadTx returns the transaction the HEAD file of streamPath names on
// main of the repository of s, a stream or a state entry alike, with its
// path in the tree.
//
// It reads the one entry it needs of each tree on the way (headTx); what
// that lookup cannot answer is read through go-git, as every read was, with
// the same result.
//
// Errors: ctx.Err(), before anything is read and while it waits for the
// handle; those of take and of mainHash; domain.ErrDocNotFound, bare, when
// main, the stream or its HEAD file does not exist, or HEAD is blank;
// errHeadTxNotFound, which reads and matches as domain.ErrDocNotFound and
// is of the class errHeadTxMissing, when HEAD names no transaction file of
// the stream (isHeadTxName, or a file that is not there); the errors of
// commitTree, resolveHead and readTreeFile.
// Concurrency: holds the handle of the repository for the read; main is
// resolved once, so the result is one commit's view.
//
// Time: O(p + E + x) | Space: O(x), where p is the cost of taking the
// handle (see take), E the bytes of the trees on the path to the stream up
// to the entries followed (half of each on average) and x the size of the
// transaction; through go-git, O(T + x) for both, where T is the size of
// those trees, every entry of which is decoded.
func (s *Store) LoadHeadTx(ctx context.Context, streamPath string) (chain.TxBlob, error) {
	if err := ctx.Err(); err != nil {
		return chain.TxBlob{}, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return chain.TxBlob{}, err
	}
	defer h.release()

	main, err := mainHash(h.repo)
	if err != nil {
		return chain.TxBlob{}, err
	}
	streamPath = normalizeTreePath(streamPath)
	if plainTreePath(streamPath) {
		if blob, ok, err := h.storage.headTx(main, streamPath); ok {
			return blob, err
		}
	}

	_, tree, err := commitTree(h.repo, main)
	if err != nil {
		return chain.TxBlob{}, err
	}
	rel, err := resolveHead(tree, path.Join(streamPath, domain.StreamHeadFile))
	if err != nil {
		return chain.TxBlob{}, err
	}
	if len(rel) == 0 {
		return chain.TxBlob{}, domain.ErrDocNotFound
	}
	if !isHeadTxName(rel) {
		return chain.TxBlob{}, errHeadTxNotFound
	}
	txPath := path.Join(streamPath, string(rel))
	txBytes, err := readTreeFile(tree, txPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return chain.TxBlob{}, errHeadTxNotFound
		}
		return chain.TxBlob{}, err
	}
	return chain.TxBlob{Path: txPath, Bytes: txBytes}, nil
}

// LoadStreamTxs returns every transaction file of the stream's tx/
// directory on main of the repository of s, in the tree's order (by name,
// as git sorts entries), each with its path in the tree. Subdirectories and
// files without the .txpb extension are skipped.
//
// Errors: those of mainTree (domain.ErrDocNotFound without main);
// ctx.Err(), checked between files; domain.ErrDocNotFound, bare, when the
// stream or its tx/ directory does not exist. Other errors name the failed
// step and wrap go-git's error.
// Concurrency: holds the handle of the repository for the whole read.
//
// Time: O(p + E + X) | Space: O(t + X), where p is the cost of taking the
// handle (see take), E the bytes of the trees on the path to the stream
// (subtree), t the size of its tx/ tree and X the total size of the
// transactions.
func (s *Store) LoadStreamTxs(ctx context.Context, streamPath string) ([]chain.TxBlob, error) {
	h, tree, err := s.mainTree(ctx)
	if err != nil {
		return nil, err
	}
	defer h.release()

	streamPath = normalizeTreePath(streamPath)
	streamTree, err := h.subtree(tree, streamPath)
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
// Errors: ctx.Err(), checked before the read and before each blob; one
// without a sentinel for an opts.From that could leave tx/; the errors of
// mainTree (domain.ErrDocNotFound without main);
// domain.ErrDocNotFound, bare, when the stream does not exist or, without
// opts.From, its HEAD file is missing or blank; one of the class
// errHeadTxMissing when HEAD names no transaction file of the stream
// (visitHead); fn's errors, as they are. Other errors name the failed step
// and wrap go-git's error. A From that names no file visits nothing and
// returns nil.
// Concurrency: holds the handle of the repository for the whole walk, fn's
// calls included.
//
// Time: O(p + E + n·log n + X) | Space: O(n + x), where p is the cost of
// taking the handle (see take), E the bytes of the trees on the path to the
// stream (subtree), n the number of transaction files, X the total size of
// the ones visited and x the largest of them.
func (s *Store) WalkStreamTxs(ctx context.Context, streamPath string, opts chain.WalkOptions, fn func(chain.TxBlob) (bool, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	from := strings.TrimSpace(opts.From)
	if from != "" && !isPlainTxName(from) {
		return fmt.Errorf("invalid walk start %q", opts.From)
	}
	h, tree, err := s.mainTree(ctx)
	if err != nil {
		return err
	}
	defer h.release()

	streamPath = normalizeTreePath(streamPath)
	streamTree, err := h.subtree(tree, streamPath)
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

// visitHead delivers the tx HEAD points to and returns its name when it is
// one of files (so the walk does not deliver it twice).
//
// Guarantees: stop is true when visitHead itself fails, and fn's results
// come back as they are; a HEAD naming a file of tx/ that is not one of
// files (no .txpb extension) is read all the same, and its name comes back
// empty.
// Errors: domain.ErrDocNotFound, bare, when the HEAD file is missing or
// blank; one of the class errHeadTxMissing when what it holds is not
// "tx/<file name>" (invalidHead) or, with the text "stream tx missing at
// <path>", when the file it names does not exist; the errors of
// resolveHead, readTreeFile and readBlob; fn's error, as it is.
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
	if !isHeadTxName(rel) {
		return "", true, invalidHead(streamPath, rel)
	}
	relPath := string(rel)
	headPath := path.Join(streamPath, relPath)

	headName := relPath[len(headTxDir):]
	var data []byte
	if i := findTxFile(files, headName); i >= 0 {
		data, err = readBlob(txTree, files[i].entry)
	} else {
		headName = ""
		data, err = readTreeFile(streamTree, relPath)
	}
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", true, fmt.Errorf("%w at %s", errHeadTxMissing, headPath)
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
// Errors: go-git's error reading the tx/ tree, wrapped.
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

// isPlainTxName reports whether name is the name of one file of a tx/
// directory: not empty, not "." nor "..", and without a separator or a
// zero byte, so that it cannot name anything outside that directory.
//
// Why generic: the start of a walk is a string, and what a HEAD file holds
// is bytes that are not worth a copy to be checked.
//
// Time: O(l) | Space: O(1), where l is len(name).
func isPlainTxName[S ~string | ~[]byte](name S) bool {
	if len(name) == 0 || (name[0] == '.' && (len(name) == 1 || (len(name) == 2 && name[1] == '.'))) {
		return false
	}
	for i := 0; i < len(name); i++ {
		if c := name[i]; c == '/' || c == '\\' || c == 0 {
			return false
		}
	}
	return true
}

// mainHash returns the commit refs/heads/main of repo points to.
//
// A loose ref that holds a commit id and nothing else, which is how every
// LedgerDB write leaves main, is read from its file. Any other state of the
// ref (packed, symbolic, empty, damaged, not readable) is go-git's to read
// and to word, as every state was.
//
// Errors: domain.ErrDocNotFound, bare, when main does not exist; go-git's
// error, wrapped, for a ref that does not read.
// Requires: the caller holds the handle of repo.
// Why not through go-git always: its read of a ref resolves the path
// against the links of the git directory and builds a reference of the
// text, some sixty allocations where the file is forty bytes, on every
// read of a document.
//
// Time: O(1) | Space: O(1) for a loose ref; O(r) for one that is not, where
// r is the size of packed-refs, which go-git then reads.
func mainHash(repo *git.Repository) (plumbing.Hash, error) {
	var hash plumbing.Hash
	if storage, ok := fsStorageOf(repo); ok {
		data, err := platform.ReadFileShared(filepath.Join(storage.Filesystem().Root(), filepath.FromSlash(mainRefName)))
		if id := bytes.TrimSpace(data); err == nil && len(id) == 2*len(hash) {
			if _, err := hex.Decode(hash[:], id); err == nil {
				return hash, nil
			}
		}
	}
	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return hash, domain.ErrDocNotFound
		}
		return hash, fmt.Errorf("read main ref: %w", err)
	}
	return ref.Hash(), nil
}

// commitTree returns the commit hash, which main points to, and its tree,
// both decoded by go-git.
//
// Errors: each names the failed step and wraps go-git's error.
// Requires: the caller holds the handle of repo.
//
// Time: O(t) | Space: O(t), where t is the size of the root tree.
func commitTree(repo *git.Repository, hash plumbing.Hash) (*object.Commit, *object.Tree, error) {
	commit, err := repo.CommitObject(hash)
	if err != nil {
		return nil, nil, fmt.Errorf("read main commit: %w", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, nil, fmt.Errorf("read main tree: %w", err)
	}
	return commit, tree, nil
}

// loadMain returns the commit refs/heads/main points to and its tree. The
// caller must hold the repository handle (take) while it reads through
// them.
//
// Errors: those of mainHash (domain.ErrDocNotFound, bare, when main does
// not exist) and of commitTree.
//
// Time: O(r + t) | Space: O(t), where r is the size of packed-refs, which
// go-git reads when the loose ref is missing, and t the size of the root
// tree.
func loadMain(repo *git.Repository) (*object.Commit, *object.Tree, error) {
	hash, err := mainHash(repo)
	if err != nil {
		return nil, nil, err
	}
	return commitTree(repo, hash)
}

// readBlob returns the content of the blob entry names in tree.
//
// Errors: go-git's error opening or reading the blob, wrapped.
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
