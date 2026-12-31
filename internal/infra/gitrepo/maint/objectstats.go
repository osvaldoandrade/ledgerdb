package maint

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// ObjectStats walks objects/ of the git directory gitDir like `git
// count-objects`, and also counts the bytes of the pack indexes and the
// objects maintenance would consolidate (domain.ObjectStats).
//
// Guarantees: a file removed while it is listed is passed over, so a write
// or a repack running meanwhile makes the counts approximate, not an error.
// Errors: countLooseObjects' and countPacks'. The counts gathered so far come
// with the error, and callers discard them.
// Concurrency: reads only; safe beside any other operation.
//
// Time: O(n·log d) | Space: O(d), where n is the number of entries below
// objects/ and d the number of entries of its largest directory, each
// listing being sorted.
func ObjectStats(ctx context.Context, gitDir string) (domain.ObjectStats, error) {
	var stats domain.ObjectStats
	objectsDir := filepath.Join(gitDir, "objects")
	if err := countLooseObjects(ctx, objectsDir, &stats); err != nil {
		return stats, err
	}
	largest, err := countPacks(filepath.Join(objectsDir, "pack"), &stats)
	if err != nil {
		return stats, err
	}
	// Every loose object needs packing; the largest pack is the one the
	// others get merged into.
	stats.PendingObjects += stats.LooseObjects - largest
	return stats, nil
}

// countLooseObjects adds to stats the number and the bytes of the loose
// objects below objectsDir: the files of its two-hex-digit fan-out
// directories named by the rest of an object id, 38 hex digits for SHA-1 or
// 62 for SHA-256, which leaves out git's tmp_obj_* files.
//
// Errors: ctx.Err() itself, checked before each fan-out directory. Other
// errors name the failed step.
//
// Time: O(n·log d) | Space: O(d), where n is the number of entries below
// objectsDir and d the number of entries of its largest directory, each
// listing being sorted.
func countLooseObjects(ctx context.Context, objectsDir string, stats *domain.ObjectStats) error {
	fanout, err := os.ReadDir(objectsDir)
	if err != nil {
		return fmt.Errorf("read objects directory: %w", err)
	}
	for _, dir := range fanout {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !dir.IsDir() || len(dir.Name()) != 2 || !objstore.IsHexString(dir.Name()) {
			continue
		}
		files, err := os.ReadDir(filepath.Join(objectsDir, dir.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read objects directory: %w", err)
		}
		for _, file := range files {
			name := file.Name()
			if file.IsDir() || (len(name) != 38 && len(name) != 62) || !objstore.IsHexString(name) {
				continue
			}
			info, err := file.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return fmt.Errorf("stat loose object: %w", err)
			}
			stats.LooseObjects++
			stats.LooseBytes += info.Size()
		}
	}
	return nil
}

// countPacks adds to stats the pack files of packDir and their bytes, the
// bytes of their indexes and the objects of every pack, which its index
// counts, and returns the object count of the largest pack. A missing
// directory holds no pack.
//
// Errors: each names the failed step and wraps its cause. An index that
// cannot be read (removed or replaced while listing, or not of version 2)
// adds its bytes but no objects.
//
// Time: O(p·log p) | Space: O(p), where p is the number of entries in
// packDir, listed sorted; each index costs an open and two reads, of 8 and
// of 4 bytes.
func countPacks(packDir string, stats *domain.ObjectStats) (int64, error) {
	entries, err := os.ReadDir(packDir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, fmt.Errorf("read pack directory: %w", err)
	}
	var largest int64
	for _, file := range entries {
		name, ext := file.Name(), filepath.Ext(file.Name())
		if file.IsDir() || !strings.HasPrefix(name, "pack-") || (ext != ".pack" && ext != ".idx") {
			continue
		}
		info, err := file.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("stat pack file: %w", err)
		}
		if ext == ".pack" {
			stats.Packs++
			stats.PackBytes += info.Size()
			continue
		}
		stats.IdxBytes += info.Size()
		if count, err := packIndexObjectCount(filepath.Join(packDir, name)); err == nil {
			stats.PendingObjects += count
			largest = max(largest, count)
		}
	}
	return largest, nil
}

// packIndexObjectCount reads the object count of a version 2 pack index
// without loading it: the last entry of its fan-out table, which counts the
// objects whose id starts with a byte up to 0xff, that is all of them.
//
// Errors: the operating system's, unwrapped (io.EOF for a short file); one
// that names the file when it does not start with the version 2 magic
// "\377tOc".
//
// Time: O(1) | Space: O(1): an open, a read of 8 bytes and one of 4.
func packIndexObjectCount(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	var head [8]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		return 0, err
	}
	if string(head[:4]) != "\xfftOc" {
		return 0, fmt.Errorf("%s: unsupported pack index version", filepath.Base(path))
	}
	var count [4]byte
	if _, err := f.ReadAt(count[:], 8+255*4); err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint32(count[:])), nil
}
