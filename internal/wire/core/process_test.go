package core

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// newTestRepo creates a repository in a new temporary directory of the test,
// through a store of p with relaxed durability (so that no write waits for a
// device flush), writes its db.yaml (domain.NewManifest: the default layout
// and history mode), and returns the Repo and the manifest. It fails the
// test with t.Fatalf when a step fails.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func newTestRepo(t *testing.T, p *Process) (Repo, domain.Manifest) {
	t.Helper()
	ctx := context.Background()
	r := p.Repo(filepath.Join(t.TempDir(), "repo"), gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := r.Store.Init(ctx); err != nil {
		t.Fatalf("init repository: %v", err)
	}
	manifest := domain.NewManifest("core", time.Now())
	if err := r.Store.WriteManifest(ctx, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return r, manifest
}

// TestConcurrentPutsOfOneProcessGetDistinctTxIDs pins what the one id
// generator of a process must allow: goroutines that write at once through
// the puts of one Repo, as the concurrent calls of an SDK client do, all
// succeed, and no two writes get the same transaction id. Half of the
// goroutines build a put service each (the SDK builds one per call), the
// other half share one (a service is safe for concurrent use), and all of
// them run at the same time. Each goroutine
// writes documents of its own, so that no write loses the race for a stream
// head (domain.ErrHeadChanged) and every write must succeed. Under -race, a
// generator, a codec or a service that is not safe for concurrent use is
// reported here.
//
// Time: O(w·n) | Space: O(w·n), plus the writes, where w is the number of
// goroutines and n the number of writes of each.
func TestConcurrentPutsOfOneProcessGetDistinctTxIDs(t *testing.T) {
	t.Parallel()
	const (
		workers = 6 // the first half build a service each, the others share one
		perWork = 5
	)
	ctx := context.Background()
	p := NewProcess()
	defer p.Close()
	r, manifest := newTestRepo(t, p)
	shared := r.PutService(manifest.StreamLayout, manifest.HistoryMode)
	mode := func(w int) string {
		if w < workers/2 {
			return "its own service"
		}
		return "the shared service"
	}

	txIDs := make([][]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			svc := shared
			if w < workers/2 {
				svc = r.PutService(manifest.StreamLayout, manifest.HistoryMode)
			}
			for i := range perWork {
				docID := fmt.Sprintf("w%d-%d", w, i)
				result, err := svc.Put(ctx, "users", docID, fmt.Appendf(nil, `{"worker":%d,"i":%d}`, w, i))
				if err != nil {
					errs[w] = fmt.Errorf("put users/%s: %w", docID, err)
					return
				}
				txIDs[w] = append(txIDs[w], result.TxID)
			}
		}()
	}
	wg.Wait()

	seen := make(map[string]int, workers*perWork)
	for w, ids := range txIDs {
		if errs[w] != nil {
			t.Fatalf("worker %d, through %s: %v", w, mode(w), errs[w])
		}
		if len(ids) != perWork {
			t.Fatalf("worker %d, through %s, wrote %d documents, want %d", w, mode(w), len(ids), perWork)
		}
		for i, id := range ids {
			if id == "" {
				t.Fatalf("worker %d, through %s: write %d returned no TxID", w, mode(w), i)
			}
			if other, dup := seen[id]; dup {
				t.Fatalf("workers %d and %d both got the TxID %q", other, w, id)
			}
			seen[id] = w
		}
	}
}

// idGenerators returns the address of every id generator that svc, a
// pointer to a use case, holds: the value of each field of type
// chain.IDGenerator of the struct svc points to, or of a struct that one
// holds by value (an embedded one included), walked through reflect, which
// reads unexported fields but cannot set them. A generator that is not a
// pointer is reported as address 0, which no generator of a process has.
//
// Time: O(f) | Space: O(f + g), where f is the number of fields walked and
// g the number of generators found.
func idGenerators(svc any) []uintptr {
	idType := reflect.TypeFor[chain.IDGenerator]()
	var found []uintptr
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch {
		case v.Type() == idType:
			if v.IsNil() {
				return
			}
			if gen := v.Elem(); gen.Kind() == reflect.Pointer {
				found = append(found, gen.Pointer())
			} else {
				found = append(found, 0)
			}
		case v.Kind() == reflect.Struct:
			for i := range v.NumField() {
				walk(v.Field(i))
			}
		}
	}
	walk(reflect.ValueOf(svc).Elem())
	return found
}

// TestReposOfAProcessShareItsCodecs pins that every Repo of a process is
// built with the codecs of the process, so that the writes of every client
// or invocation of the process take their ids from one generator: the
// Codecs of the process name the generator it owns (Codecs.IDs is &p.ids);
// two Repos of the process, bound to two repositories with other options,
// are built on the process itself, so on the same Codecs and the same
// generator; and the four write services that each of them builds (put,
// patch, delete, revert) hold that generator, none a generator of its own.
// Building them does no I/O, so the repositories need not exist.
//
// Why it matters: one generator per process is what makes the ids of a
// process sort in the order they were made, and what spares a write the
// 4 KiB buffer and the read of crypto/rand that a new generator costs (see
// ident.ULIDGenerator).
//
// Time: O(r·s·f) | Space: O(f), where r is the number of Repos, s the number
// of services of each and f the number of fields of a service.
func TestReposOfAProcessShareItsCodecs(t *testing.T) {
	t.Parallel()
	p := NewProcess()
	defer p.Close()
	processIDs := reflect.ValueOf(&p.ids).Pointer()
	if p.Codecs.IDs != chain.IDGenerator(&p.ids) {
		t.Fatalf("Codecs.IDs of the process = %p, want the generator the process owns (%p)", p.Codecs.IDs, &p.ids)
	}

	dir := t.TempDir()
	repos := []Repo{
		p.Repo(filepath.Join(dir, "a"), gitrepo.StoreOptions{}),
		p.Repo(filepath.Join(dir, "b"), gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed, SignKey: "KEY"}),
	}
	for i, r := range repos {
		if r.p != p {
			t.Fatalf("repo %d is built on another process", i)
		}
		if r.p.Codecs.IDs != repos[0].p.Codecs.IDs || r.p.Codecs.IDs != chain.IDGenerator(&p.ids) {
			t.Fatalf("repo %d: Codecs.IDs = %p, want the generator of the process (%p), as for repo 0", i, r.p.Codecs.IDs, &p.ids)
		}
		layout, mode := domain.StreamLayoutSharded, domain.HistoryModeAppend
		services := []struct {
			name string
			svc  any
		}{
			{"put", r.PutService(layout, mode)},
			{"patch", r.PatchService(layout, mode)},
			{"delete", r.DeleteService(layout, mode)},
			{"revert", r.RevertService(layout, mode)},
		}
		for _, s := range services {
			generators := idGenerators(s.svc)
			if len(generators) == 0 {
				t.Fatalf("repo %d: the %s service holds no chain.IDGenerator where idGenerators looks", i, s.name)
			}
			for _, gen := range generators {
				if gen != processIDs {
					t.Errorf("repo %d: the %s service holds the generator at %#x, want the one of the process at %#x", i, s.name, gen, processIDs)
				}
			}
		}
	}
}

// TestAFailedCompactionIsLoggedThroughTheLoggerOfTheProcess checks where a
// process says that a merge of its packs failed, which no write reports: as
// a warning of the logger its owner handed it (SetLogger), with nothing on
// the default logger of log/slog, and, while it was handed none, as a
// warning of that default logger, which is all a program that embeds the
// SDK can configure. Before, the hook always logged through the default
// logger, and the CLI reached it only because it had installed its own
// there.
//
// The failure is a real one: the pack of the first write is damaged, and
// the write that makes a compaction due (the 24th pack) cannot merge it.
// The test replaces the default logger while it runs, so it is not
// parallel.
//
// Time: O(w) | Space: O(w), where w is the number of writes: at most 40 per
// process, two processes.
func TestAFailedCompactionIsLoggedThroughTheLoggerOfTheProcess(t *testing.T) {
	var byDefault bytes.Buffer
	saved := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&byDefault, nil)))
	t.Cleanup(func() { slog.SetDefault(saved) })
	ctx := context.Background()

	for _, handedOver := range []bool{true, false} {
		byDefault.Reset()
		var handed bytes.Buffer
		p := NewProcess()
		// No pack file stays open between two writes: Windows does not let
		// the test rewrite one that the process holds.
		p.Git.SetClosePackFilesWhenIdle(true)
		if handedOver {
			p.SetLogger(slog.New(slog.NewTextHandler(&handed, nil)))
		}
		r, manifest := newTestRepo(t, p)
		put := r.PutService(manifest.StreamLayout, manifest.HistoryMode)
		write := func(i int) {
			t.Helper()
			if _, err := put.Put(ctx, "users", fmt.Sprintf("u%d", i), []byte(`{"n":1}`)); err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
		}
		write(0)
		packs, err := filepath.Glob(filepath.Join(r.repoPath, "objects", "pack", "pack-*.pack"))
		if err != nil || len(packs) == 0 {
			t.Fatalf("the packs of the first write: %v, %v", packs, err)
		}
		// One byte flipped inside the first entry of the pack (not its
		// trailer): no later write reads the objects of the first one.
		content, err := os.ReadFile(packs[0])
		if err != nil {
			t.Fatal(err)
		}
		content[16] ^= 0xff
		_ = os.Chmod(packs[0], 0o644)
		if err := os.WriteFile(packs[0], content, 0o644); err != nil {
			t.Fatal(err)
		}
		for i := 1; i < 40 && handed.Len() == 0 && byDefault.Len() == 0; i++ {
			write(i)
		}
		p.Close()

		logged, silent, name := &handed, &byDefault, "the logger the process was handed"
		if !handedOver {
			logged, silent, name = &byDefault, &handed, "the default logger"
		}
		if got := logged.String(); !strings.Contains(got, `level=WARN msg="pack compaction failed" repo=`) || !strings.Contains(got, r.repoPath) {
			t.Errorf("handed over = %v: %s got %q; want the warning of the failed compaction, with the repository", handedOver, name, got)
		}
		if silent.Len() != 0 {
			t.Errorf("handed over = %v: the other logger got %q; want nothing", handedOver, silent.String())
		}
	}
}
