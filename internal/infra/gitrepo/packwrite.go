package gitrepo

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1" //nolint:gosec // git pack and index trailers are SHA-1 checksums
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/go-git/go-git/v5/plumbing"
)

// Write packs.
//
// A write used to store every new object (commit, trees, blobs: about 17 per
// document write in the sharded layout) as a loose file, each created, written,
// flushed, renamed and its directory flushed. On APFS those file operations
// cost about half a millisecond each and dominated the latency of a write;
// they also left tens of thousands of small files behind between maintenance
// runs. Like JGit's PackInserter, a write now stores its objects in one pack
// (a .pack and its .idx): two files whatever the number of objects. Small
// packs are merged by compactPacksIfDue and delta compressed by maintenance
// (git repack), so the number of packs stays bounded.

// packObject is an object staged in memory for a write pack.
//
// Invariants: hash is the git id of typ and data (objectBatch checks it);
// data is never modified once staged.
type packObject struct {
	hash plumbing.Hash
	typ  plumbing.ObjectType
	data []byte
}

// packFiles is an encoded pack and its version 2 index.
//
// Invariants: checksum is the SHA-1 trailer of pack, which idx records too;
// pack-<checksum> names the files on disk.
type packFiles struct {
	pack     []byte
	idx      []byte
	checksum plumbing.Hash // pack trailer; names the files
}

// packHeader returns the header of a version 2 pack of n objects: "PACK",
// the version and n, each number on four bytes, big endian.
//
// Time: O(1) | Space: O(1).
func packHeader(n uint32) [12]byte {
	var header [12]byte
	copy(header[:], "PACK")
	binary.BigEndian.PutUint32(header[4:], 2)
	binary.BigEndian.PutUint32(header[8:], n)
	return header
}

// encodePack builds a version 2 pack holding objects (whole objects, no
// deltas) and its version 2 index. Objects must have distinct hashes.
//
// Guarantees: the entries follow the order of objects, each compressed at
// zlib's best speed; the same objects in the same order give the same
// bytes, and so the same file names.
// Errors: "pack object <hash> appears twice"; "pack object <hash>: ..."
// wrapping plumbing.ErrInvalidType for a type that has no pack code, or a
// compression error.
//
// Time: O(S + n·log n) | Space: O(S + n), where S is the total size of the
// objects and n their number.
func encodePack(objects []packObject) (packFiles, error) {
	var pack bytes.Buffer
	header := packHeader(uint32(len(objects)))
	pack.Write(header[:])

	entries := make([]mergeEntry, 0, len(objects))
	seen := make(map[plumbing.Hash]struct{}, len(objects))
	for _, obj := range objects {
		if _, dup := seen[obj.hash]; dup {
			return packFiles{}, fmt.Errorf("pack object %s appears twice", obj.hash)
		}
		seen[obj.hash] = struct{}{}
		offset := int64(pack.Len())
		crc, err := appendPackEntry(&pack, obj)
		if err != nil {
			return packFiles{}, fmt.Errorf("pack object %s: %w", obj.hash, err)
		}
		entries = append(entries, mergeEntry{hash: obj.hash, offset: offset, crc: crc})
	}
	sum := sha1.Sum(pack.Bytes()) //nolint:gosec // pack trailer
	pack.Write(sum[:])
	checksum := plumbing.Hash(sum)
	return packFiles{pack: pack.Bytes(), idx: encodePackIndex(entries, checksum), checksum: checksum}, nil
}

// packZlib pools deflate states: allocating one per object would dominate
// the allocations of a write. Level 1 (best speed) is git's default for
// loose objects (core.looseCompression); maintenance recompresses.
//
// Concurrency: a sync.Pool, safe for concurrent use; a writer taken from it
// belongs to one goroutine until it is put back.
var packZlib = sync.Pool{New: func() any {
	zw, _ := zlib.NewWriterLevel(nil, zlib.BestSpeed)
	return zw
}}

// appendPackEntry appends the header and compressed content of one whole
// object entry to buf and returns the CRC32 of what it appended.
//
// Errors: plumbing.ErrInvalidType for a type that has no pack code; a
// compression error, as it is. buf may then hold part of the entry.
//
// Time: O(s) | Space: O(s), where s is the size of obj's content.
func appendPackEntry(buf *bytes.Buffer, obj packObject) (uint32, error) {
	code, err := packTypeCode(obj.typ)
	if err != nil {
		return 0, err
	}
	start := buf.Len()
	var header [16]byte
	buf.Write(header[:encodeEntryHeader(header[:], code, uint64(len(obj.data)))])
	zw := packZlib.Get().(*zlib.Writer)
	defer packZlib.Put(zw)
	zw.Reset(buf)
	if _, err := zw.Write(obj.data); err != nil {
		return 0, err
	}
	if err := zw.Close(); err != nil {
		return 0, err
	}
	return crc32.ChecksumIEEE(buf.Bytes()[start:]), nil
}

// packTypeCode returns the type code of a whole object in a pack entry: 1
// for a commit, 2 a tree, 3 a blob, 4 a tag.
//
// Errors: plumbing.ErrInvalidType for any other type, deltas included.
// Why a conversion: go-git numbers its object types with git's pack codes,
// so the code of a whole object is its type.
//
// Time: O(1) | Space: O(1).
func packTypeCode(t plumbing.ObjectType) (byte, error) {
	if t < plumbing.CommitObject || t > plumbing.TagObject {
		return 0, plumbing.ErrInvalidType
	}
	return byte(t), nil
}

// encodeEntryHeader writes the type and size varint of a pack entry.
//
// Requires: len(buf) >= 10, the longest header of a 64-bit size.
// Guarantees: the first byte holds the type code and the low four bits of
// the size, every following byte seven more bits, with the top bit set on
// every byte but the last; it returns the number of bytes written.
//
// Time: O(log size) | Space: O(1).
func encodeEntryHeader(buf []byte, code byte, size uint64) int {
	c := code<<4 | byte(size&0x0f)
	size >>= 4
	n := 0
	for size != 0 {
		buf[n] = c | 0x80
		n++
		c = byte(size & 0x7f)
		size >>= 7
	}
	buf[n] = c
	return n + 1
}

// writePackFiles stores an encoded pack under objects/pack. In synced
// durability both files are written out and ordered by one barrier before they
// become visible; the barrier also orders everything written out before it
// (the ref lock of the write).
//
// Guarantees: it returns the base path objects/pack/pack-<checksum>, whose
// files are read only, as git makes them. A failure leaves no temporary
// file behind (see publishPack).
// Errors: "create pack directory: ..." and the errors of writeTempPackFile
// and publishPack, each wrapping the cause.
// Concurrency: two writers of one repository write distinct temporary files;
// two packs with the same checksum hold the same bytes, so either rename
// wins (see renameIntoPlace).
//
// Time: O(P) | Space: O(1), where P is the size of the pack and the index:
// two files written, a fixed number of system calls.
func writePackFiles(gitDir string, files packFiles, sync bool, ops durabilityOps) (string, error) {
	packDir := filepath.Join(gitDir, "objects", "pack")
	if err := os.MkdirAll(packDir, 0o755); err != nil {
		return "", fmt.Errorf("create pack directory: %w", err)
	}
	tmpPack, err := writeTempPackFile(packDir, "tmp_pack_", files.pack, sync, ops)
	if err != nil {
		return "", err
	}
	tmpIdx, err := writeTempPackFile(packDir, "tmp_idx_", files.idx, sync, ops)
	if err != nil {
		removeReadOnly(tmpPack)
		return "", err
	}
	return publishPack(packDir, tmpPack, tmpIdx, files.checksum, sync, ops)
}

// publishPack makes a finished pack visible: tmpPack and tmpIdx, temporary
// files of packDir that hold the pack whose trailer is checksum and its
// index, become pack-<checksum>.pack and pack-<checksum>.idx. It is the one
// publication of a pack, for the pack of a write (writePackFiles) and for
// the pack of a merge (mergePacks).
//
// The index is renamed into place before the pack: go-git lists packs by
// their .pack file and needs the index to exist, git and packread list
// indexes and skip one whose pack is missing. With sync, one barrier orders
// both files, and everything written out before it, ahead of the renames,
// and the directory is written out after them.
//
// Requires: both files are complete, closed and, with sync, written out.
// Guarantees: it returns the base path packDir/pack-<checksum>. The one
// cleanup rule: when it fails before both files are in place, it removes
// every temporary file that is still there (best effort), and an index
// already in place stays, which readers skip without its pack and
// maintenance removes (removeOrphanPacks). A failed flush of the directory
// comes after both renames and removes nothing.
// Errors: "flush pack: ..." and "sync pack directory: ..." wrapping the
// error of a flush primitive; the errors of renameIntoPlace.
// Concurrency: see writePackFiles.
//
// Time: O(1) | Space: O(1): two renames and, with sync, two flushes.
func publishPack(packDir, tmpPack, tmpIdx string, checksum plumbing.Hash, sync bool, ops durabilityOps) (base string, err error) {
	inPlace := false
	defer func() {
		if !inPlace {
			removeReadOnly(tmpPack)
			removeReadOnly(tmpIdx)
		}
	}()
	if sync {
		if err := ops.barrier(tmpIdx); err != nil {
			return "", fmt.Errorf("flush pack: %w", err)
		}
	}
	base = filepath.Join(packDir, "pack-"+checksum.String())
	if err := renameIntoPlace(tmpIdx, base+".idx"); err != nil {
		return "", err
	}
	if err := renameIntoPlace(tmpPack, base+".pack"); err != nil {
		return "", err
	}
	inPlace = true
	if sync {
		if err := ops.dir(packDir); err != nil {
			return "", fmt.Errorf("sync pack directory: %w", err)
		}
	}
	return base, nil
}

// writeTempPackFile writes data to a new temporary file of dir, named prefix
// and a random suffix, writes it out when sync is set, and makes it read
// only.
//
// Guarantees: on error the file is closed and removed.
// Errors: "create pack file: ...", "write pack file: ...", "sync pack file:
// ...", "close pack file: ..." or "protect pack file: ...", each wrapping
// the cause.
//
// Time: O(d) | Space: O(1), where d is len(data).
func writeTempPackFile(dir, prefix string, data []byte, sync bool, ops durabilityOps) (path string, err error) {
	f, err := os.CreateTemp(dir, prefix)
	if err != nil {
		return "", fmt.Errorf("create pack file: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if _, err := f.Write(data); err != nil {
		return "", fmt.Errorf("write pack file: %w", err)
	}
	if sync {
		if err := ops.writeout(f); err != nil {
			return "", fmt.Errorf("sync pack file: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close pack file: %w", err)
	}
	// Packs are immutable: read only, like git creates them.
	if err := os.Chmod(f.Name(), 0o444); err != nil {
		return "", fmt.Errorf("protect pack file: %w", err)
	}
	return f.Name(), nil
}

// renameIntoPlace moves a finished pack file to its final name. The name is
// the checksum of the content, so an existing file with that name (the same
// pack written by an earlier attempt, possibly open and therefore not
// replaceable on Windows) is as good as the new one.
//
// Guarantees: on success final holds the content and tmp is gone (removed
// when the rename failed and final already existed).
// Errors: "publish pack: ..." wrapping the rename's error, when final does
// not exist after it.
//
// Time: O(1) | Space: O(1): a rename, retried on Windows, and at most a stat
// and an unlink.
func renameIntoPlace(tmp, final string) error {
	err := renameShared(tmp, final)
	if err == nil {
		return nil
	}
	if _, statErr := os.Stat(final); statErr == nil {
		removeReadOnly(tmp)
		return nil
	}
	return fmt.Errorf("publish pack: %w", err)
}

// removeReadOnly deletes a file created read only (Windows refuses to delete
// read-only files). Errors are dropped: callers remove leftovers that
// maintenance would remove later anyway.
//
// Time: O(1) | Space: O(1).
func removeReadOnly(path string) {
	if runtime.GOOS == "windows" {
		_ = os.Chmod(path, 0o644)
	}
	_ = removeShared(path)
}

// removePack deletes a pack and its companion files: the .pack first, so
// go-git (which lists packs by .pack) stops seeing it before its index goes,
// while git and packread skip an index whose pack is missing.
//
// When the .pack cannot be deleted (Windows refuses to delete a file that
// another process has open), removePack returns that error and deletes
// nothing else: the pack stays complete, so compaction keeps listing it and
// a later one merges it again and deletes it then. Deleting its index anyway
// left a pack file that no reader opens and no compaction lists, on disk for
// good. Once the .pack is gone the pack counts as removed: an index another
// process keeps open stays behind, unused by any reader, until maintenance
// deletes it (see removeOrphanPacks).
//
// Errors: the error deleting the .pack, as it is; a .pack already gone is
// not one, and errors on the companions are dropped.
// Concurrency: the caller makes sure no reader of this process holds the
// files open on Windows (compaction closes them under the handle).
//
// Time: O(1) | Space: O(1): six unlinks at most.
func (rt *Runtime) removePack(base string) error {
	for _, ext := range []string{".pack", ".idx", ".rev", ".bitmap", ".mtimes", ".promisor"} {
		path := base + ext
		if runtime.GOOS == "windows" {
			_ = os.Chmod(path, 0o644)
		}
		if err := rt.removePackFile(path); err != nil && ext == ".pack" && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// removePackFile deletes one file of a pack, after the removePackFile hook of
// rt, which tests set to make the deletion fail.
//
// Errors: the hook's error, or the error of os.Remove, as it is
// (os.ErrNotExist for a file already gone).
//
// Time: O(1) | Space: O(1): one unlink.
func (rt *Runtime) removePackFile(path string) error {
	if hook := rt.hooks.removePackFile; hook != nil {
		if err := hook(path); err != nil {
			return err
		}
	}
	return os.Remove(path)
}

// isPackBaseName reports whether name is pack-<40 hex>.
//
// Why lower case only: git names packs after their checksum in lower-case
// hex, and a name any other way was not written by git or by LedgerDB.
//
// Time: O(1) | Space: O(1).
func isPackBaseName(name string) bool {
	hex, ok := strings.CutPrefix(name, "pack-")
	if !ok || len(hex) != 40 {
		return false
	}
	for _, c := range hex {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
