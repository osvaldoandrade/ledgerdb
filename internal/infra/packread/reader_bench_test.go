package packread

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// benchRepos caches the repositories of BenchmarkReaderObject for the whole
// process: Go calls a benchmark function several times, and importing the
// history again on each call would dominate the run. Sharing is the point,
// as for the one cache per process it stands for: dir holds one repository
// per number of packs, and repos and hashes map that number to the
// repository and to the ids of its objects.
//
// Concurrency: the embedded mutex guards every field; benchRepo holds it
// for the whole build, so a repository is built once even if benchmarks run
// at once, and a hash slice is never written after it is stored, so callers
// read it without the lock. TestMain removes dir once every test and
// benchmark has run.
var benchRepos struct {
	sync.Mutex
	dir    string
	repos  map[int]string
	hashes map[int][]plumbing.Hash
}

// TestMain runs the tests and benchmarks of the package, then removes the
// repositories benchRepo built, which outlive any one benchmark, and exits
// with the code of the run.
func TestMain(m *testing.M) {
	code := m.Run()
	benchRepos.Lock()
	if benchRepos.dir != "" {
		_ = os.RemoveAll(benchRepos.dir)
	}
	benchRepos.Unlock()
	os.Exit(code)
}

// benchRepo returns a bare repository holding 320 commits of 24 rewritten
// JSON documents, stored in the given number of packs, and the ids of every
// object it holds. It builds each repository once per process (see
// benchRepos), skips the benchmark when git is not installed, and fails it
// when git does not write the expected number of packs.
//
// Time: O(c·d + n) | Space: O(n), plus git's work, on the first call for a
// number of packs, O(1) on the next ones, where c is the 320 commits, d the
// 24 documents and n the number of objects.
func benchRepo(b *testing.B, packs int) (string, []plumbing.Hash) {
	b.Helper()
	testutil.RequireGitOnPath(b)
	benchRepos.Lock()
	defer benchRepos.Unlock()
	if dir, ok := benchRepos.repos[packs]; ok {
		return dir, benchRepos.hashes[packs]
	}
	if benchRepos.dir == "" {
		dir, err := os.MkdirTemp("", "packread-bench-")
		if err != nil {
			b.Fatal(err)
		}
		benchRepos.dir = dir
		benchRepos.repos = map[int]string{}
		benchRepos.hashes = map[int][]plumbing.Hash{}
	}
	dir := filepath.Join(benchRepos.dir, fmt.Sprintf("packs-%d", packs))
	if err := os.Mkdir(dir, 0o755); err != nil {
		b.Fatal(err)
	}
	runGit(b, dir, nil, "init", "--quiet", "--bare", "-b", "main", ".")
	// Keep every import as a pack: below 100 objects git fast-import would
	// unpack them into loose objects.
	runGit(b, dir, nil, "config", "fastimport.unpackLimit", "0")
	const commits, docs = 320, 24
	head := ""
	for i := 0; i < packs; i++ {
		fastImportHistory(b, dir, commits/packs, docs, head)
		head = strings.TrimSpace(string(runGit(b, dir, nil, "rev-parse", "refs/heads/main")))
	}
	if packs == 1 {
		runGit(b, dir, nil, "repack", "-adf", "--quiet")
	}
	indexes, err := filepath.Glob(filepath.Join(dir, "objects", "pack", "*.idx"))
	if err != nil || len(indexes) != packs {
		b.Fatalf("have %d pack indexes (%v), want %d", len(indexes), err, packs)
	}
	var hashes []plumbing.Hash
	for _, idx := range indexes {
		entries, _, err := ReadIndexEntries(idx)
		if err != nil {
			b.Fatal(err)
		}
		for _, e := range entries {
			hashes = append(hashes, e.Hash)
		}
	}
	benchRepos.repos[packs] = dir
	benchRepos.hashes[packs] = hashes
	return dir, hashes
}

// BenchmarkReaderObject reads random objects through the reader, as every
// document read does. It covers two shapes: one pack after a full repack, and
// 32 packs, the shape a repository has between two maintenance runs. Most
// objects are deltas, so delta resolution and the base cache are timed too.
// bench/gate.conf lists it: the performance gate compares its sub-benchmarks
// with main's by name, so the names, the shapes and the seed of the random
// order stay as they are. The first read, which lists the packs, is not
// timed.
func BenchmarkReaderObject(b *testing.B) {
	for _, packs := range []int{1, 32} {
		b.Run(fmt.Sprintf("packs=%d", packs), func(b *testing.B) {
			dir, hashes := benchRepo(b, packs)
			rng := rand.New(rand.NewSource(1))
			order := make([]plumbing.Hash, b.N)
			for i := range order {
				order[i] = hashes[rng.Intn(len(hashes))]
			}

			r := NewReader(filepath.Join(dir, "objects"))
			defer func() { _ = r.Close() }()
			if _, err := r.Object(order[0]); err != nil { // scans the packs
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := r.Object(order[i]); err != nil {
					b.Fatalf("Object(%s): %v", order[i], err)
				}
			}
		})
	}
}
