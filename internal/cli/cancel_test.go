package cli

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// Tests of a document write whose context ends while it runs, as it does
// when the process that runs it is told to stop: on the real adapters, the
// repository must be left as if the write never happened, or with the write
// complete.

// cancellingDocs is the Documents of a process whose `doc put` ends the
// context of its command at a chosen point: before the use case runs, or
// once it has committed.
type cancellingDocs struct {
	Documents // the documents of the process

	cancel context.CancelFunc
	before bool // cancel before the write instead of after it
}

// PutService returns the real use case behind the cancellation.
func (d cancellingDocs) PutService(cfg Config) DocPutter {
	return cancellingPut{DocPutter: d.Documents.PutService(cfg), docs: d}
}

// cancellingPut is the `doc put` of cancellingDocs.
type cancellingPut struct {
	DocPutter
	docs cancellingDocs
}

// Put cancels the context before the real write, or after it returned.
func (p cancellingPut) Put(ctx context.Context, collection, docID string, payload []byte) (chain.PutResult, error) {
	if p.docs.before {
		p.docs.cancel()
	}
	result, err := p.DocPutter.Put(ctx, collection, docID, payload)
	p.docs.cancel()
	return result, err
}

// TestADocPutWhoseContextEndsLeavesTheRepositoryWhole checks the two points
// of a write a test can reach: a context that ends before the write moves
// main leaves main where it was, with nothing to see of the write; one that
// ends after main moved leaves the write complete and reported. In both
// cases the repository verifies, and the next write works.
func TestADocPutWhoseContextEndsLeavesTheRepositoryWhole(t *testing.T) {
	isolateCLIEnv(t)
	repo := cliInitRepoForTest(t)
	seed := cliPutDocForTest(t, repo, "users", "seed", `{"v":0}`)
	put := func(before bool, id string) (int, string, string) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		deps := ownTestDeps()
		deps.Docs = cancellingDocs{Documents: deps.Docs, cancel: cancel, before: before}
		var stdout, stderr bytes.Buffer
		code := runInvocation(ctx, invocation{
			Args:   []string{"--repo", repo, "--json", "--sync=false", "--durability", "relaxed", "doc", "put", "users", id, "--payload", `{"v":1}`},
			Stdout: &stdout, Stderr: &stderr, Deps: deps,
		}).Code
		return code, stdout.String(), stderr.String()
	}
	whole := func(when string) {
		t.Helper()
		code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "integrity", "verify", "--deep")
		if code != 0 || strings.Contains(stdout, `"issues"`) {
			t.Fatalf("integrity verify after a write cancelled %s: exit %d, %s %s", when, code, stdout, stderr)
		}
	}

	code, stdout, stderr := put(true, "early")
	if code != ExitInternal || stdout != "" || !strings.Contains(stderr, context.Canceled.Error()) {
		t.Fatalf("a write whose context ended before it: exit %d, stdout %q, stderr %q; want the error of the context and no result", code, stdout, stderr)
	}
	if main := mainRefForTest(t, repo); main != seed {
		t.Fatalf("main is %s after a write that was cancelled before it, want it left at %s", main, seed)
	}
	if code, _, _ := cliInvokeForTest(t, "--repo", repo, "doc", "get", "users", "early"); code != ExitNotFound {
		t.Errorf("the document of the cancelled write: exit %d, want not found", code)
	}
	whole("before it moved main")

	code, stdout, stderr = put(false, "late")
	if code != 0 || stderr != "" {
		t.Fatalf("a write whose context ended once it was committed: exit %d, stderr %q; want its result", code, stderr)
	}
	commit := decodeJSON[putOutput](t, stdout).Commit
	if main := mainRefForTest(t, repo); main != commit || commit == seed {
		t.Fatalf("main is %s after a write that reported %s", main, commit)
	}
	if code, got, _ := cliInvokeForTest(t, "--repo", repo, "doc", "get", "users", "late"); code != 0 || strings.TrimSpace(got) != `{"v":1}` {
		t.Errorf("the document of the write that completed: exit %d, %q", code, got)
	}
	whole("after it moved main")

	cliPutDocForTest(t, repo, "users", "next", `{"v":2}`)
	whole("and followed by another write")
}
