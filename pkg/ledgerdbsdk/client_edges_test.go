package ledgerdbsdk

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// edgeTestFormat fails the test unless the documents of the repository at
// repoPath are all in layout and mode, as the sampler of the git adapter
// reads them from the trees of main, whatever db.yaml says: a client that
// wrote in another format than the documents before it leaves the two side
// by side, which the sampler reports as ambiguous.
func edgeTestFormat(t *testing.T, repoPath string, layout domain.StreamLayout, mode domain.HistoryMode) {
	t.Helper()
	found, err := process().Git.DetectStreamFormat(context.Background(), repoPath)
	if err != nil || !found.Found || found.Layout != layout || found.HistoryMode != mode {
		t.Fatalf("the documents of %s are %s/%s (found %v, error %v), want %s/%s", repoPath, found.Layout, found.HistoryMode, found.Found, err, layout, mode)
	}
}

// TestAPaddedRepoPathOpensTheRepositoryInItsFormat opens a flat, amend-mode
// repository that has no document yet through its path with a blank before
// and a tab after it, and writes to it. New trims the path it works on, and
// must read db.yaml through the same path: it read it through the path as
// configured, found no file there, found no document to tell the format
// either, and opened the repository as sharded and append, so the write
// landed where no reader of the repository looks.
func TestAPaddedRepoPathOpensTheRepositoryInItsFormat(t *testing.T) {
	ctx := context.Background()
	repo := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	cfg := offlineTestConfig(repo)
	cfg.RepoPath = " " + repo + "\t"
	padded := newFormatTestClient(t, cfg)
	if padded.layout != domain.StreamLayoutFlat || padded.historyMode != domain.HistoryModeAmend {
		t.Fatalf("a padded path opened the repository as %s/%s, want flat/amend, as its db.yaml says", padded.layout, padded.historyMode)
	}
	if padded.RepoPath() != cfg.RepoPath || padded.repoPath != repo {
		t.Fatalf("RepoPath() = %q and the client works on %q; want the path as configured and %q", padded.RepoPath(), padded.repoPath, repo)
	}

	put, err := padded.Put(ctx, "users", "u1", []byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("Put through the padded path: %v", err)
	}
	edgeTestFormat(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	if doc, err := newFormatTestClient(t, offlineTestConfig(repo)).Get(ctx, "users", "u1"); err != nil || doc.TxHash != put.TxHash {
		t.Fatalf("Get through the path as it is = %+v, %v; want the document written through the padded path, tx %s", doc, err, put.TxHash)
	}
}

// edgeTestInit makes a repository at repoPath, which holds none, with
// db.yaml when layout is not empty, as newFormatTestRepo makes one in a
// directory of its own.
func edgeTestInit(t *testing.T, repoPath string, layout domain.StreamLayout, mode domain.HistoryMode) {
	t.Helper()
	if err := process().Git.NewStore(repoPath, gitrepo.StoreOptions{}).Init(context.Background()); err != nil {
		t.Fatalf("init repo: %v", err)
	}
	if layout != "" {
		writeFormatTestManifest(t, repoPath, layout, mode)
	}
}

// TestAClientMadeBeforeItsRepositoryReadsItsFormatOnce makes a client on a
// path that holds no repository, then the repository, flat and amend, and
// writes through the client. New could only assume the defaults, and the
// client kept them for life: it wrote sharded, append-mode streams into the
// flat, amend-mode repository. It must read the format of the repository at
// the first operation that finds it, and only then: once read, the format
// stays, whatever db.yaml says later, as it does for every other client.
func TestAClientMadeBeforeItsRepositoryReadsItsFormatOnce(t *testing.T) {
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "repo")
	cfg := offlineTestConfig(repo)
	cfg.Index.DBPath = filepath.Join(t.TempDir(), "index.db")
	client := newFormatTestClient(t, cfg)
	if client.layout != domain.StreamLayoutSharded || client.historyMode != domain.HistoryModeAppend {
		t.Fatalf("without a repository New assumed %s/%s, want the defaults", client.layout, client.historyMode)
	}
	if _, err := client.Get(ctx, "users", "u1"); err == nil || err.Error() != "open git repo: repository does not exist" {
		t.Fatalf("Get before the repository exists: %v", err)
	}

	edgeTestInit(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	first, err := client.Put(ctx, "users", "u1", []byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("Put once the repository exists: %v", err)
	}
	edgeTestFormat(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	other := newFormatTestClient(t, offlineTestConfig(repo))
	if doc, err := other.Get(ctx, "users", "u1"); err != nil || doc.TxHash != first.TxHash {
		t.Fatalf("Get through a client made on the repository = %+v, %v; want the document, tx %s", doc, err, first.TxHash)
	}

	// The format is read once: a db.yaml that says something else later
	// changes nothing for this client, nor for the one made before it did.
	writeFormatTestManifest(t, repo, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	for _, c := range []*Client{client, other} {
		if _, err := c.Put(ctx, "users", "u2", []byte(`{"a":2}`)); err != nil {
			t.Fatalf("Put after db.yaml changed: %v", err)
		}
		if doc, err := c.Get(ctx, "users", "u1"); err != nil || doc.TxHash != first.TxHash {
			t.Fatalf("Get after db.yaml changed = %+v, %v; want the document, tx %s", doc, err, first.TxHash)
		}
	}
	edgeTestFormat(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)
}

// TestAClientMadeBeforeItsRepositoryIsHeldToItsConfig makes clients that
// name a format on a path that holds no repository, then a repository of
// another format. Their first operation must fail as New fails on that
// repository, with the error that wraps ErrManifestMismatch, and write
// nothing; so must every one after it. A client that names the format the
// repository has, and one that names none, work.
//
// The second half is the repository that says nothing yet: neither db.yaml
// nor a document. The configured format chooses, as it does for New, until
// the first document tells the format; a client made before the repository
// then reads it there.
func TestAClientMadeBeforeItsRepositoryIsHeldToItsConfig(t *testing.T) {
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "repo")
	early := func(layout StreamLayout, mode HistoryMode) *Client {
		cfg := offlineTestConfig(repo)
		cfg.Index.DBPath = filepath.Join(t.TempDir(), "index.db")
		cfg.StreamLayout, cfg.HistoryMode = layout, mode
		return newFormatTestClient(t, cfg)
	}
	wrongLayout, wrongMode := early(StreamLayoutSharded, ""), early("", HistoryModeAppend)
	right, silent := early(StreamLayoutFlat, HistoryModeAmend), early("", "")
	edgeTestInit(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)

	const prefix = "ledgerdb-sdk: config does not match repository manifest: "
	for want, c := range map[string]*Client{
		prefix + "stream layout sharded, but the repository uses flat (per db.yaml)": wrongLayout,
		prefix + "history mode append, but the repository uses amend (per db.yaml)":  wrongMode,
	} {
		for range 2 {
			put, err := c.Put(ctx, "users", "u1", []byte(`{"a":1}`))
			if !errors.Is(err, ErrManifestMismatch) || err.Error() != want || put != (PutResult{}) {
				t.Fatalf("Put = %+v, %v; want no write and %q", put, err, want)
			}
		}
		if _, err := c.Get(ctx, "users", "u1"); !errors.Is(err, ErrManifestMismatch) {
			t.Fatalf("Get = %v; want the mismatch", err)
		}
		if _, err := c.Sync(ctx, SyncOptions{}); !errors.Is(err, ErrManifestMismatch) {
			t.Fatalf("Sync = %v; want the mismatch", err)
		}
	}
	if head, err := gitrepo.ReadMainHead(repo); err != nil || head != "" {
		t.Fatalf("main = %q, %v after the refused writes; want no commit", head, err)
	}
	for _, c := range []*Client{right, silent} {
		if _, err := c.Put(ctx, "users", "u1", []byte(`{"a":1}`)); err != nil {
			t.Fatalf("Put of a client that agrees with the repository: %v", err)
		}
	}
	edgeTestFormat(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)

	// A repository without db.yaml and without documents.
	repo = filepath.Join(t.TempDir(), "bare")
	flat, late := early(StreamLayoutFlat, HistoryModeAppend), early("", "")
	edgeTestInit(t, repo, "", "")
	if _, err := flat.Put(ctx, "users", "u1", []byte(`{"a":1}`)); err != nil {
		t.Fatalf("Put into a repository that says nothing yet: %v", err)
	}
	edgeTestFormat(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	if doc, err := late.Get(ctx, "users", "u1"); err != nil || string(doc.Payload) != `{"a":1}` {
		t.Fatalf("Get of a client that names no format = %s, %v; want the document, read in the format of the documents", doc.Payload, err)
	}
}

// TestFirstOperationsAtOnceBindOneFormat runs the first operations of a
// client made before its repository from eight goroutines at once, each a
// write of its own document and a read of it. The client reads the format
// of the repository without a lock, so several of them may read it; all
// must end with the one format, flat and amend, every document must be
// where a client made on the repository finds it, and under -race no two
// of them may meet on the format they bind.
func TestFirstOperationsAtOnceBindOneFormat(t *testing.T) {
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "repo")
	cfg := offlineTestConfig(repo)
	cfg.Durability = DurabilityRelaxed
	client := newFormatTestClient(t, cfg)
	edgeTestInit(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)

	const callers = 8
	begin, errs := make(chan struct{}), make(chan error, callers)
	for i := range callers {
		go func() {
			<-begin
			id := "u" + string(rune('0'+i))
			if _, err := client.Put(ctx, "users", id, []byte(`{"a":1}`)); err != nil {
				errs <- err
				return
			}
			_, err := client.Get(ctx, "users", id)
			errs <- err
		}()
	}
	close(begin)
	for range callers {
		if err := testutil.Receive(t, "the first operations of the client", errs); err != nil {
			t.Fatalf("a first operation: %v", err)
		}
	}
	if f, err := client.format(ctx); err != nil || f != (repoFormat{domain.StreamLayoutFlat, domain.HistoryModeAmend}) {
		t.Fatalf("the client ends with the format %+v, %v; want flat/amend", f, err)
	}
	edgeTestFormat(t, repo, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	other := newFormatTestClient(t, offlineTestConfig(repo))
	for i := range callers {
		if _, err := other.Get(ctx, "users", "u"+string(rune('0'+i))); err != nil {
			t.Fatalf("Get of document %d through a client made on the repository: %v", i, err)
		}
	}
}

// TestACloseThatRacesAReadAnswersIndexNotOpen closes a client while a call
// waits for its sidecar, for each call that reads it. The sidecar has one
// connection, which the test holds with open rows, so the call under test
// queues behind it, and the test knows that it does (the pool counts who
// waits); Close then closes the database under it. The call must answer
// ErrIndexNotOpen itself, the error of a client that is closed: it answered
// the driver's "sql: database is closed", which no caller can match.
func TestACloseThatRacesAReadAnswersIndexNotOpen(t *testing.T) {
	ctx := context.Background()
	client := newFormatTestClient(t, offlineTestConfig(newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)))
	putFormatTestDocs(t, client, "users", "u1")
	calls := map[string]func() error{
		"GetIndexed": func() error { _, err := client.GetIndexed(ctx, "users", "u1"); return err },
		"GetIndexedInto": func() error {
			var doc map[string]any
			_, err := client.GetIndexedInto(ctx, "users", "u1", &doc)
			return err
		},
		"Query": func() error {
			rows, err := client.Query(ctx, "SELECT 1")
			if err == nil {
				_ = rows.Close()
			}
			return err
		},
		"QueryPaginated": func() error {
			_, _, err := client.QueryPaginated(ctx, "SELECT doc_id FROM collection_users ORDER BY doc_id", nil, "", 10)
			return err
		},
		"SyncIndex": func() error { _, err := client.SyncIndex(ctx); return err },
	}
	for name, call := range calls {
		// A sidecar opened for this call alone: it has prepared nothing
		// yet, so the call waits for the connection, not inside a statement
		// that Close would have to wait for in its turn.
		if err := client.OpenIndex(ctx); err != nil {
			t.Fatalf("%s: OpenIndex: %v", name, err)
		}
		db, err := client.DB()
		if err != nil {
			t.Fatalf("%s: DB: %v", name, err)
		}
		held, err := client.Query(ctx, "SELECT 1")
		if err != nil {
			t.Fatalf("%s: hold the connection: %v", name, err)
		}
		waiting := db.Stats().WaitCount
		returned := make(chan error, 1)
		go func() { returned <- call() }()
		testutil.WaitFor(t, name+" to wait for the connection of the sidecar", func() bool { return db.Stats().WaitCount > waiting })

		if err := client.Close(); err != nil {
			t.Fatalf("%s: Close: %v", name, err)
		}
		if err := testutil.Receive(t, "the return of "+name, returned); err != ErrIndexNotOpen {
			t.Errorf("%s while Close closed the sidecar: %v; want ErrIndexNotOpen itself", name, err)
		}
		_ = held.Close()
	}
}
