package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of the sync around a write, on a fake remote: the use case of the
// writes that publish themselves (remoteapp.Service) is the real one, and
// the repository it talks to is scripted, so no git runs.

// syncFakeRemote is a Remote whose use case is remoteapp.Service over
// itself, a remoteapp.Repository that fails where a test says and logs its
// calls.
//
// Invariants: the integration it runs is never reached: Integrate fails
// with integrateErr, or the push that comes first ends the sync.
// Concurrency: one command at a time.
type syncFakeRemote struct {
	fetchErr     error // Fetch, before the write
	pushErr      error // PushMain
	integrateErr error // Integrate, when the first push was refused
	log          []string
}

// RemoteService returns the use case over the fake repository, in the
// history mode of cfg.
func (r *syncFakeRemote) RemoteService(cfg Config) RemoteService {
	return remoteapp.NewService(remoteapp.Ports{Repo: r, Sleeper: chain.Timer{}}, cfg.HistoryMode)
}

// MainHead returns the commit the fake write made.
func (r *syncFakeRemote) MainHead(context.Context) (string, error) { return "commit-1", nil }

// TrackedMain returns where the fake origin was last seen.
func (r *syncFakeRemote) TrackedMain(context.Context) (string, error) { return "seen", nil }

// Fetch logs the fetch and fails with fetchErr.
func (r *syncFakeRemote) Fetch(context.Context) error {
	r.log = append(r.log, "fetch")
	return r.fetchErr
}

// FetchMain reports an origin at "remote".
func (r *syncFakeRemote) FetchMain(context.Context) (remoteapp.Fetched, error) {
	r.log = append(r.log, "fetch-main")
	return remoteapp.Fetched{Origin: true, Tip: "remote"}, nil
}

// Integrate fails with integrateErr before it holds anything.
func (r *syncFakeRemote) Integrate(context.Context, remoteapp.Fetched, func(remoteapp.Integration) error) error {
	r.log = append(r.log, "integrate")
	return r.integrateErr
}

// PushMain logs the push and fails with pushErr.
func (r *syncFakeRemote) PushMain(_ context.Context, commit, _ string) (remoteapp.Pushed, error) {
	r.log = append(r.log, "push "+commit)
	return remoteapp.Pushed{Origin: true}, r.pushErr
}

// syncFakeDocs is a Documents whose `doc put` is itself: it counts the
// writes and answers with result and err.
//
// Invariants: the embedded Documents is nil, so any other doc command
// panics.
type syncFakeDocs struct {
	Documents // nil: only PutService is called

	result chain.PutResult
	err    error
	puts   int
}

// PutService returns d as the use case of `doc put`.
func (d *syncFakeDocs) PutService(Config) DocPutter { return d }

// Put counts the write and returns the result and the error held.
func (d *syncFakeDocs) Put(context.Context, string, string, []byte) (chain.PutResult, error) {
	d.puts++
	return d.result, d.err
}

// syncErrorJSON is the error JSON of the CLI, as a client reads it.
type syncErrorJSON struct {
	Code      int            `json:"code"`
	Kind      string         `json:"kind"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	Details   map[string]any `json:"details"`
}

// TestAWriteWhoseSyncFailsIsReportedAsCommittedAndNotRetryable is the
// contract of `doc put` with a client that reads the error JSON: a failure
// before the write is committed keeps the class it had (a busy repository,
// a main that moved: exit 4, retryable), and the write can be run again;
// once the write is committed, a failure of the sync after it has the same
// exit code, kind and message, is not retryable whatever the sync's error
// was, and says in its details that the write is committed, with its commit
// and its transaction id, next to the result the command already printed.
//
// The same sync failure used to be reported as retryable, so a client that
// followed the contract ran `doc patch` again and applied a patch twice.
func TestAWriteWhoseSyncFailsIsReportedAsCommittedAndNotRetryable(t *testing.T) {
	isolateCLIEnv(t)
	repo := filepath.Join(t.TempDir(), "repo")
	written := chain.PutResult{CommitHash: "commit-1", TxHash: "hash-1", TxID: "tx-1"}
	committed := map[string]any{"committed": true, "commit": "commit-1", "tx_id": "tx-1"}
	rejected := errors.Join(remoteapp.ErrPushRejected)
	cases := []struct {
		name        string
		remote      syncFakeRemote
		writeErr    error
		wantCode    int
		wantRetry   bool
		wantMessage string
		wantDetails map[string]any // nil: the error JSON has no details
		wantPuts    int
		wantStdout  bool // the result of the write was printed
		wantLog     []string
	}{
		{
			name:       "published",
			wantPuts:   1,
			wantStdout: true,
			wantLog:    []string{"fetch", "push commit-1"},
		},
		{
			name:        "the fetch finds the repository busy: nothing ran, run it again",
			remote:      syncFakeRemote{fetchErr: domain.ErrRepoBusy},
			wantCode:    ExitConflict,
			wantRetry:   true,
			wantMessage: domain.ErrRepoBusy.Error(),
			wantLog:     []string{"fetch"},
		},
		{
			name:        "the write loses main: nothing is committed, run it again",
			writeErr:    domain.ErrHeadChanged,
			wantCode:    ExitConflict,
			wantRetry:   true,
			wantMessage: domain.ErrHeadChanged.Error(),
			wantPuts:    1,
			wantLog:     []string{"fetch"},
		},
		{
			name:        "the sync finds the repository busy: committed, not to be run again",
			remote:      syncFakeRemote{pushErr: rejected, integrateErr: domain.ErrRepoBusy},
			wantCode:    ExitConflict,
			wantMessage: domain.ErrRepoBusy.Error(),
			wantDetails: committed,
			wantPuts:    1,
			wantStdout:  true,
			wantLog:     []string{"fetch", "push commit-1", "fetch-main", "integrate"},
		},
		{
			name:        "the sync loses a ref: committed, not to be run again",
			remote:      syncFakeRemote{pushErr: rejected, integrateErr: domain.ErrRefChanged},
			wantCode:    ExitConflict,
			wantMessage: domain.ErrRefChanged.Error(),
			wantDetails: committed,
			wantPuts:    1,
			wantStdout:  true,
		},
		{
			name:        "the sync cannot reach origin: an internal error, committed all the same",
			remote:      syncFakeRemote{pushErr: errors.New("connection reset")},
			wantCode:    ExitInternal,
			wantMessage: "connection reset",
			wantDetails: committed,
			wantPuts:    1,
			wantStdout:  true,
			wantLog:     []string{"fetch", "push commit-1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			remote := tc.remote
			docs := &syncFakeDocs{result: written, err: tc.writeErr}
			var stdout, stderr bytes.Buffer
			code := runInvocation(context.Background(), invocation{
				Args:   []string{"--repo", repo, "--json", "doc", "put", "users", "u1", "--payload", `{"a":1}`},
				Stdout: &stdout, Stderr: &stderr, Deps: Deps{Repo: portsRepo{}, Docs: docs, Remote: &remote, Logging: plainLogging{}},
			}).Code
			if code != tc.wantCode || docs.puts != tc.wantPuts {
				t.Fatalf("exit %d after %d write(s), want %d after %d; stderr %s", code, docs.puts, tc.wantCode, tc.wantPuts, stderr.String())
			}
			if printed := strings.Contains(stdout.String(), `"tx_id": "tx-1"`); printed != tc.wantStdout {
				t.Errorf("stdout %q; the result of the write is printed exactly when it was committed", stdout.String())
			}
			if tc.wantLog != nil && !slices.Equal(remote.log, tc.wantLog) {
				t.Errorf("calls = %q, want %q", remote.log, tc.wantLog)
			}
			if tc.wantCode == 0 {
				if stderr.Len() != 0 {
					t.Errorf("stderr of a write that was published: %s", stderr.String())
				}
				return
			}
			var got syncErrorJSON
			if err := json.Unmarshal(stderr.Bytes(), &got); err != nil {
				t.Fatalf("error JSON %q: %v", stderr.String(), err)
			}
			want := syncErrorJSON{Code: tc.wantCode, Kind: string(KindConflict), Message: tc.wantMessage, Retryable: tc.wantRetry, Details: tc.wantDetails}
			if tc.wantCode == ExitInternal {
				want.Kind = string(KindInternal)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("error JSON = %+v\n      want %+v", got, want)
			}
		})
	}
}

// TestAWriteCommittedWithUnknownDurabilityIsReportedAsCommitted is the
// contract of a document write with a client that reads the error JSON,
// for the write that is committed while its last flush to the device
// failed: the use case answers with the result of the write beside an
// error that matches domain.ErrDurabilityUnknown. The command must print
// the result, as for any committed write, and report the error as a fault
// (exit 1, kind internal, the text it always had) that is not retryable
// and says in its details that the write is committed, with its commit and
// its transaction id; and no sync follows a write that returned an error.
// It used to print nothing and report a plain internal error, which a
// client had no way to tell from a write that never happened: run again, a
// patch applied twice.
func TestAWriteCommittedWithUnknownDurabilityIsReportedAsCommitted(t *testing.T) {
	isolateCLIEnv(t)
	repo := filepath.Join(t.TempDir(), "repo")
	written := chain.PutResult{CommitHash: "commit-1", TxHash: "hash-1", TxID: "tx-1"}
	unknown := fmt.Errorf("update main ref: %w: flush refs/heads: %w", domain.ErrDurabilityUnknown, errors.New("input/output error"))
	const message = "update main ref: write committed, durability unknown: the ref moved but its flush to disk failed: flush refs/heads: input/output error"
	for _, tc := range []struct {
		name    string
		args    []string
		wantLog []string // the calls of the sync around the write
	}{
		{name: "with the sync around the write", wantLog: []string{"fetch"}},
		{name: "without it", args: []string{"--sync=false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var remote syncFakeRemote
			docs := &syncFakeDocs{result: written, err: unknown}
			deps := Deps{Repo: portsRepo{}, Docs: docs, Remote: &remote, Logging: plainLogging{}}
			args := append([]string{"--repo", repo}, tc.args...)
			args = append(args, "doc", "put", "users", "u1", "--payload", `{"a":1}`)

			var stdout, stderr bytes.Buffer
			code := runInvocation(context.Background(), invocation{Args: append([]string{"--json"}, args...), Stdout: &stdout, Stderr: &stderr, Deps: deps}).Code
			if code != ExitInternal || docs.puts != 1 || !slices.Equal(remote.log, tc.wantLog) {
				t.Fatalf("exit %d after %d write(s) and the calls %q; want %d after 1 and %q; stderr %s", code, docs.puts, remote.log, ExitInternal, tc.wantLog, stderr.String())
			}
			if !strings.Contains(stdout.String(), `"commit": "commit-1"`) || !strings.Contains(stdout.String(), `"tx_id": "tx-1"`) {
				t.Errorf("stdout %q; want the result of the write, which is committed", stdout.String())
			}
			var got syncErrorJSON
			if err := json.Unmarshal(stderr.Bytes(), &got); err != nil {
				t.Fatalf("error JSON %q: %v", stderr.String(), err)
			}
			want := syncErrorJSON{Code: ExitInternal, Kind: string(KindInternal), Message: message,
				Details: map[string]any{"committed": true, "commit": "commit-1", "tx_id": "tx-1"}}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("error JSON = %+v\n      want %+v", got, want)
			}

			// In text: the same class, the same message.
			stdout.Reset()
			stderr.Reset()
			code = runInvocation(context.Background(), invocation{Args: args, Stdout: &stdout, Stderr: &stderr, Deps: deps}).Code
			if code != ExitInternal || stderr.String() != "Error (internal): "+message+"\n" || !strings.Contains(stdout.String(), "tx-1") {
				t.Errorf("text: exit %d, stdout %q, stderr %q; want exit %d, the result printed and the error as an internal one", code, stdout.String(), stderr.String(), ExitInternal)
			}
		})
	}

	// The class does not depend on what carries the error: a ref that moved
	// outside a document write is committed too, and names no transaction.
	bare := NormalizeError(unknown)
	if bare.Code != ExitInternal || bare.Kind != KindInternal || bare.Retryable || !reflect.DeepEqual(bare.Details, unpublishedDetailsOutput{Committed: true}) {
		t.Errorf("NormalizeError of the bare error = %+v; want an internal error that is committed and not retryable", bare)
	}
	// And it wins over a class the cause of the failed flush would have: the
	// write is committed whatever the flush failed with.
	busy := NormalizeError(fmt.Errorf("update main ref: %w: flush refs/heads: %w", domain.ErrDurabilityUnknown, domain.ErrRepoBusy))
	if busy.Code != ExitInternal || busy.Retryable {
		t.Errorf("NormalizeError of a committed write whose flush failed with a retryable cause = %+v; want it not retryable", busy)
	}
}

// TestAnUnpublishedWriteKeepsTheDetailsOfItsConflict checks the details of
// the error of a write that is committed while the sync after it stopped on
// a conflict: the documents, the ref and the heads of the conflict, as the
// error of `sync` reports them, with what was committed next to them; and
// that the class is the conflict's (exit 4), in text as in JSON.
func TestAnUnpublishedWriteKeepsTheDetailsOfItsConflict(t *testing.T) {
	t.Parallel()
	conflict := &domain.SyncConflictError{
		Conflicts:  []domain.SyncConflict{{Collection: "users", DocID: "seed", Stream: "users/be/55/DOC_x"}},
		Ref:        "refs/ledgerdb/conflicts/20260101T000000.000000000Z",
		LocalHead:  "commit-1",
		RemoteHead: "remote-1",
	}
	err := error(&remoteapp.UnpublishedError{Commit: "commit-1", TxID: "tx-1", Err: conflict})
	exitErr := NormalizeError(err)
	if exitErr.Code != ExitConflict || exitErr.Kind != KindConflict || exitErr.Retryable || exitErr.Error() != conflict.Error() {
		t.Fatalf("class of an unpublished write whose sync conflicted = %+v; want the conflict's, with its text", exitErr)
	}
	var out bytes.Buffer
	if err := writeCLIError(&out, exitErr, true); err != nil {
		t.Fatal(err)
	}
	var got syncErrorJSON
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("error JSON %q: %v", out.String(), err)
	}
	want := map[string]any{
		"committed":     true,
		"commit":        "commit-1",
		"tx_id":         "tx-1",
		"docs":          []any{map[string]any{"collection": "users", "doc_id": "seed", "stream": "users/be/55/DOC_x"}},
		"conflicts_ref": conflict.Ref,
		"local_head":    "commit-1",
		"remote_head":   "remote-1",
	}
	if !reflect.DeepEqual(got.Details, want) {
		t.Errorf("details = %v\n   want %v", got.Details, want)
	}

	// The same conflict from `sync` itself, which wrote nothing: its details
	// say nothing of a commit.
	plain := NormalizeError(conflict)
	out.Reset()
	if err := writeCLIError(&out, plain, true); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "committed") || plain.Retryable || plain.Code != ExitConflict {
		t.Errorf("error of a sync conflict = %s", out.String())
	}

	// A sync that gave up because origin kept moving is retryable on its own,
	// and not once it follows a committed write.
	out.Reset()
	if !NormalizeError(domain.ErrRemoteChanged).Retryable {
		t.Fatal("a sync that gave up is retryable")
	}
	after := NormalizeError(&remoteapp.UnpublishedError{Commit: "commit-2", TxID: "tx-2", Err: domain.ErrRemoteChanged})
	if err := writeCLIError(&out, after, true); err != nil {
		t.Fatal(err)
	}
	got = syncErrorJSON{}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if after.Retryable || after.Code != ExitConflict || !reflect.DeepEqual(got.Details, map[string]any{"committed": true, "commit": "commit-2", "tx_id": "tx-2"}) {
		t.Errorf("error of an unpublished write whose sync gave up = %s", out.String())
	}
}

// TestRunWithAutoSyncWrapsAWriteThatIsNotOneTransaction checks the sync
// around the writes that hand over no result (a collection applied,
// migrations, snapshots): with --sync=false only the write runs, and with
// it the write runs between the fetch and the sync, whose error comes back
// as it is, with the class it always had: such a command may be run again.
func TestRunWithAutoSyncWrapsAWriteThatIsNotOneTransaction(t *testing.T) {
	t.Parallel()
	for _, autoSync := range []bool{false, true} {
		remote := &syncFakeRemote{pushErr: domain.ErrRepoBusy}
		root := newRootCmd(Deps{})
		root.SetContext(context.Background())
		opts := &RootOptions{AutoSync: autoSync, deps: Deps{Remote: remote}}
		ran := 0
		err := runWithAutoSync(root, opts, func() error {
			ran++
			return nil
		})
		switch {
		case ran != 1:
			t.Fatalf("auto sync %v: the write ran %d times", autoSync, ran)
		case !autoSync && (err != nil || len(remote.log) != 0):
			t.Errorf("--sync=false: %v after %q; want the write alone", err, remote.log)
		case autoSync && (err != domain.ErrRepoBusy || !NormalizeError(err).Retryable || NormalizeError(err).Details != nil):
			t.Errorf("a write whose sync failed: %v; want the error of the sync itself, retryable as before", err)
		case autoSync && !slices.Equal(remote.log, []string{"fetch", "push commit-1"}):
			t.Errorf("calls = %q", remote.log)
		}
	}
}

// syncFakeUseCases is the Maintenance and the Collections of the commands
// that write something other than one transaction, each on its real use
// case over a port that records what reached it: `maintenance snapshot` on
// a repository without streams, `collection apply` on a store that keeps
// what it is given.
//
// Invariants: the embedded families are nil, so any other command panics.
// Concurrency: one command at a time.
type syncFakeUseCases struct {
	Maintenance // nil: only SnapshotService is called
	Collections // nil: only CollectionService is called

	listed int        // the times the snapshot use case listed the streams
	store  applyStore // what the collection use case wrote
}

// ListDocStreams counts the call and lists no stream.
func (u *syncFakeUseCases) ListDocStreams(context.Context) ([]string, error) {
	u.listed++
	return nil, nil
}

// SnapshotService returns the snapshot use case over u, which lists no
// stream.
func (u *syncFakeUseCases) SnapshotService(cfg Config) Snapshotter {
	return maintenanceapp.NewSnapshotService(cfg.RepoPath, maintenanceapp.SnapshotPorts{Streams: u}, cfg.HistoryMode)
}

// CollectionService returns the collection use case over the store of u.
func (u *syncFakeUseCases) CollectionService(cfg Config) CollectionApplier {
	return collectionapp.NewService(cfg.RepoPath, &u.store, collectionapp.Options{})
}

// TestAMistakeInTheArgumentsIsReportedBeforeAnythingIsFetched checks the
// commands that write under auto-sync and can tell from their arguments
// alone that they will not run: `maintenance snapshot` with a --threshold
// or a --max out of range, `collection apply` with a collection or a schema
// path that is not one, or a schema file that does not read. Each fails as
// it always did, with the same text and exit code, and now before anything
// is exchanged with origin: the remote sees no call, and the use case
// writes nothing. Before, each of them fetched origin first, and reported
// the mistake after it.
//
// The same commands without a mistake still run between the fetch and the
// sync.
func TestAMistakeInTheArgumentsIsReportedBeforeAnythingIsFetched(t *testing.T) {
	isolateCLIEnv(t)
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	schema := filepath.Join(dir, "users.json")
	charWriteFile(t, schema, `{"type": "object"}`)
	missing := filepath.Join(dir, "missing.json")
	cases := []struct {
		name        string
		args        []string
		wantCode    int
		wantMessage string // of the error JSON; how it starts when this ends in "..."
		wantLog     []string
		wantListed  int
		wantWrites  int
	}{
		{name: "snapshot --threshold 0", args: []string{"maintenance", "snapshot", "--threshold", "0"},
			wantCode: ExitInvalid, wantMessage: "threshold must be greater than zero"},
		{name: "snapshot --max -1", args: []string{"maintenance", "snapshot", "--max=-1"},
			wantCode: ExitInvalid, wantMessage: "max must be zero or greater"},
		{name: "snapshot, both out of range: the threshold first", args: []string{"maintenance", "snapshot", "--threshold", "-3", "--max=-1"},
			wantCode: ExitInvalid, wantMessage: "threshold must be greater than zero"},
		{name: "snapshot without a mistake", args: []string{"maintenance", "snapshot"},
			wantLog: []string{"fetch", "push commit-1"}, wantListed: 1},
		{name: "collection apply of a blank name", args: []string{"collection", "apply", " ", "--schema", schema},
			wantCode: ExitInvalid, wantMessage: "collection name is required"},
		{name: "collection apply of a name that is not one", args: []string{"collection", "apply", "a/b", "--schema", schema},
			wantCode: ExitInvalid, wantMessage: "invalid collection name"},
		{name: "collection apply with a blank --schema", args: []string{"collection", "apply", "users", "--schema", " "},
			wantCode: ExitInvalid, wantMessage: "schema path is required"},
		{name: "collection apply with a schema file that is not there", args: []string{"collection", "apply", "users", "--schema", missing},
			wantCode: ExitInternal, wantMessage: "read schema: open " + missing + ": ..."},
		{name: "collection apply without a mistake", args: []string{"collection", "apply", "users", "--schema", schema},
			wantLog: []string{"fetch", "push commit-1"}, wantWrites: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			remote, useCases := &syncFakeRemote{}, &syncFakeUseCases{}
			var stdout, stderr bytes.Buffer
			code := runInvocation(context.Background(), invocation{
				Args:   append([]string{"--repo", repo, "--json"}, tc.args...),
				Stdout: &stdout, Stderr: &stderr,
				Deps: Deps{Repo: portsRepo{}, Maintenance: useCases, Collections: useCases, Remote: remote, Logging: plainLogging{}},
			}).Code
			if code != tc.wantCode {
				t.Fatalf("exit %d, want %d; stderr %s", code, tc.wantCode, stderr.String())
			}
			if !slices.Equal(remote.log, tc.wantLog) {
				t.Errorf("calls to the remote = %q, want %q: a mistake in the arguments is found before origin is asked anything", remote.log, tc.wantLog)
			}
			if useCases.listed != tc.wantListed || len(useCases.store.writes) != tc.wantWrites {
				t.Errorf("the use cases listed the streams %d time(s) and wrote %d schema(s); want %d and %d", useCases.listed, len(useCases.store.writes), tc.wantListed, tc.wantWrites)
			}
			if tc.wantCode == 0 {
				if stderr.Len() != 0 {
					t.Errorf("stderr of a command without a mistake: %s", stderr.String())
				}
				return
			}
			var got syncErrorJSON
			if err := json.Unmarshal(stderr.Bytes(), &got); err != nil {
				t.Fatalf("error JSON %q: %v", stderr.String(), err)
			}
			wantKind := KindValidation
			if tc.wantCode == ExitInternal {
				wantKind = KindInternal
			}
			start, isStart := strings.CutSuffix(tc.wantMessage, "...")
			if got.Code != tc.wantCode || got.Kind != string(wantKind) || got.Retryable || (isStart && !strings.HasPrefix(got.Message, start)) || (!isStart && got.Message != start) {
				t.Errorf("error JSON = %+v; want code %d, kind %s and the message %q", got, tc.wantCode, wantKind, tc.wantMessage)
			}
		})
	}
}
