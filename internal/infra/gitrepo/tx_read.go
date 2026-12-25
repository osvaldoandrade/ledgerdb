package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func (s *Store) LoadHeadTx(ctx context.Context, repoPath, streamPath string) (doc.TxBlob, error) {
	if err := ctx.Err(); err != nil {
		return doc.TxBlob{}, err
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
	if err != nil {
		return doc.TxBlob{}, err
	}
	defer release()

	tree, err := loadMainTree(repo)
	if err != nil {
		if errors.Is(err, doc.ErrDocNotFound) {
			return doc.TxBlob{}, doc.ErrDocNotFound
		}
		return doc.TxBlob{}, err
	}

	streamPath = normalizeTreePath(streamPath)
	headPath := path.Join(streamPath, domain.StreamHeadFile)
	headContent, err := readTreeFile(tree, headPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return doc.TxBlob{}, doc.ErrDocNotFound
		}
		return doc.TxBlob{}, err
	}

	relPath := strings.TrimSpace(string(headContent))
	if relPath == "" {
		return doc.TxBlob{}, doc.ErrDocNotFound
	}

	txPath := path.Join(streamPath, relPath)
	txBytes, err := readTreeFile(tree, txPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return doc.TxBlob{}, doc.ErrDocNotFound
		}
		return doc.TxBlob{}, err
	}

	return doc.TxBlob{Path: txPath, Bytes: txBytes}, nil
}

func (s *Store) LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]doc.TxBlob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

	tree, err := loadMainTree(repo)
	if err != nil {
		if errors.Is(err, doc.ErrDocNotFound) {
			return nil, doc.ErrDocNotFound
		}
		return nil, err
	}

	streamPath = normalizeTreePath(streamPath)
	streamTree, err := tree.Tree(streamPath)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return nil, doc.ErrDocNotFound
		}
		return nil, fmt.Errorf("read stream tree: %w", err)
	}

	txTree, err := streamTree.Tree(domain.TxDirName)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return nil, doc.ErrDocNotFound
		}
		return nil, fmt.Errorf("read tx tree: %w", err)
	}

	var blobs []doc.TxBlob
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
		blobs = append(blobs, doc.TxBlob{
			Path:  path.Join(streamPath, domain.TxDirName, entry.Name),
			Bytes: blobBytes,
		})
	}

	return blobs, nil
}

// WalkStreamTxs implements doc.StreamWalker. It resolves main once, then
// reads the stream's tx blobs newest first inside a single repository
// acquisition and stops as soon as fn asks to, so a reader that only needs the
// txs after the newest snapshot never touches older blobs. The visiting order
// is documented on doc.StreamWalker; fn must not call back into the store.
func (s *Store) WalkStreamTxs(ctx context.Context, repoPath, streamPath string, opts doc.WalkOptions, fn func(doc.TxBlob) (bool, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	from := strings.TrimSpace(opts.From)
	if from != "" && !isPlainTxName(from) {
		return fmt.Errorf("invalid walk start %q", opts.From)
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
	if err != nil {
		return err
	}
	defer release()

	tree, err := loadMainTree(repo)
	if err != nil {
		return err
	}

	streamPath = normalizeTreePath(streamPath)
	streamTree, err := tree.Tree(streamPath)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return doc.ErrDocNotFound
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
		return fn(doc.TxBlob{Path: path.Join(streamPath, domain.TxDirName, entry.Name), Bytes: data})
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
func visitHead(streamTree, txTree *object.Tree, streamPath string, files []txFile, fn func(doc.TxBlob) (bool, error)) (string, bool, error) {
	headContent, err := readTreeFile(streamTree, domain.StreamHeadFile)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return "", true, doc.ErrDocNotFound
		}
		return "", true, err
	}
	relPath := strings.TrimSpace(string(headContent))
	if relPath == "" {
		return "", true, doc.ErrDocNotFound
	}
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
	stop, err := fn(doc.TxBlob{Path: headPath, Bytes: data})
	return headName, stop, err
}

// txFile is a tx/ entry with its parsed sort key.
type txFile struct {
	entry   object.TreeEntry
	nanos   int64
	numeric bool
}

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
func isPlainTxName(name string) bool {
	return name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}

// loadMainTree returns the tree of refs/heads/main. The caller must hold the
// repository handle (acquireRepo) while it reads through the returned tree.
func loadMainTree(repo *git.Repository) (*object.Tree, error) {
	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return nil, doc.ErrDocNotFound
		}
		return nil, fmt.Errorf("read main ref: %w", err)
	}

	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		return nil, fmt.Errorf("read main commit: %w", err)
	}

	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("read main tree: %w", err)
	}

	return tree, nil
}

func readBlob(tree *object.Tree, entry object.TreeEntry) ([]byte, error) {
	file, err := tree.TreeEntryFile(&entry)
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}

	reader, err := file.Reader()
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}
	defer func() {
		_ = reader.Close()
	}()

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read blob: %w", err)
	}

	return data, nil
}
