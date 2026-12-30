package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Tests of the invocations a command runs inside its process: the requests
// of serve and the lines of the REPL. Each one is an invocation of its own,
// which must start from the global flags the process was started with and
// end as the same command does outside it.

// passedDocs is a Documents that records the Config of every write and read
// it is asked for, and answers them itself: a put succeeds with a fixed
// result, a get fails with getErr or returns an empty document.
//
// Invariants: the embedded Documents is nil, so any other doc command
// panics. Concurrency: one command at a time.
type passedDocs struct {
	Documents // nil: only PutService and GetService are called

	cfgs     []Config // the Config of every use case asked for, in order
	payloads []string // the payload of every put, in order
	getErr   error
}

// PutService records cfg and returns d as the use case of `doc put`.
func (d *passedDocs) PutService(cfg Config) DocPutter {
	d.cfgs = append(d.cfgs, cfg)
	return d
}

// GetService records cfg and returns d as the use case of `doc get`.
func (d *passedDocs) GetService(cfg Config) DocGetter {
	d.cfgs = append(d.cfgs, cfg)
	return d
}

// Put records the payload and reports a fixed commit.
func (d *passedDocs) Put(_ context.Context, _, _ string, payload []byte) (chain.PutResult, error) {
	d.payloads = append(d.payloads, string(payload))
	return chain.PutResult{CommitHash: "commit-1", TxHash: "hash-1", TxID: "tx-1"}, nil
}

// Get fails with getErr, or returns an empty document.
func (d *passedDocs) Get(context.Context, string, string) (docapp.GetResult, error) {
	return docapp.GetResult{Payload: []byte(`{}`), Op: domain.TxOpPut}, d.getErr
}

// passedRun runs one invocation on deps with stdin as its standard input,
// through the executor, and returns its exit code and its two streams.
func passedRun(deps Deps, stdin string, args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := runInvocation(context.Background(), invocation{
		Args: args, Stdin: strings.NewReader(stdin), Stdout: &stdout, Stderr: &stderr, Deps: deps,
	}).Code
	return code, stdout.String(), stderr.String()
}

// passedResponses decodes the response lines serve wrote, and fails the test
// when a line is not one.
func passedResponses(t *testing.T, stdout string) []serveResponse {
	t.Helper()
	var out []serveResponse
	for _, line := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		var response serveResponse
		if err := json.Unmarshal([]byte(line), &response); err != nil {
			t.Fatalf("serve wrote a line that is not a response: %q: %v", line, err)
		}
		out = append(out, response)
	}
	return out
}

// TestServeHandsItsGlobalFlagsToEveryRequest checks that the global flags
// `ledgerdb serve` itself is given hold for every request that does not set
// its own: a sign key signs the commits of the requests, --sync=false keeps
// their writes off origin, --durability and --json apply; and a request
// that sets a flag wins. Before, only --repo was passed on:
// `ledgerdb --sign-key K serve` wrote unsigned commits and
// `ledgerdb --sync=false serve` published every write.
func TestServeHandsItsGlobalFlagsToEveryRequest(t *testing.T) {
	isolateCLIEnv(t)
	repo := filepath.Join(t.TempDir(), "repo")
	docs, remote := &passedDocs{}, &syncFakeRemote{}
	deps := Deps{Repo: portsRepo{}, Docs: docs, Remote: remote, Resident: &probeDeps{}, Logging: plainLogging{}}
	requests := `{"id":1,"args":["doc","put","users","u1","--payload","{}"]}` + "\n" +
		`{"id":2,"args":["--sync","--durability","full","--json=false","doc","put","users","u2","--payload","{}"]}` + "\n"

	code, stdout, stderr := passedRun(deps, requests,
		"--repo", repo, "--sync=false", "--sign-key", "KEY", "--durability", "relaxed", "--json",
		"serve", "--stdio", "--auto-maintenance=false")
	if code != 0 || stderr != "" {
		t.Fatalf("serve: exit %d, stderr %q", code, stderr)
	}
	responses := passedResponses(t, stdout)
	if len(responses) != 2 || len(docs.cfgs) != 2 {
		t.Fatalf("serve answered %d request(s) with %d write(s), want 2 and 2: %s", len(responses), len(docs.cfgs), stdout)
	}

	first := docs.cfgs[0]
	if first.SignKey != "KEY" || !first.SignCommits || first.Durability != domain.DurabilityRelaxed || first.RepoPath != repo {
		t.Errorf("a request without flags of its own wrote with %+v; want the sign key, the durability and the repository of serve", first)
	}
	if !strings.Contains(responses[0].Stdout, `"commit": "commit-1"`) {
		t.Errorf("a request without --json under `--json serve` printed %q, want JSON", responses[0].Stdout)
	}
	second := docs.cfgs[1]
	if second.Durability != domain.DurabilityFull || second.SignKey != "KEY" {
		t.Errorf("a request with --durability full wrote with %+v; want its own durability and the sign key of serve", second)
	}
	if responses[1].Stdout != "Commit: commit-1\nTx Hash: hash-1\nTx ID: tx-1\n" {
		t.Errorf("a request with --json=false printed %q, want text", responses[1].Stdout)
	}
	// Only the second request asked for the sync: one fetch, one push.
	if want := []string{"fetch", "push commit-1"}; !slices.Equal(remote.log, want) {
		t.Errorf("exchanges with origin = %q, want %q: --sync=false of serve holds for the first request, --sync of the second wins", remote.log, want)
	}
}

// TestReplHandsItsGlobalFlagsToEveryLine is
// TestServeHandsItsGlobalFlagsToEveryRequest for the REPL: before, a line
// got --repo and --json alone, so `ledgerdb --sync=false repl` published
// the writes of its lines to origin.
func TestReplHandsItsGlobalFlagsToEveryLine(t *testing.T) {
	isolateCLIEnv(t)
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	docs, remote := &passedDocs{}, &syncFakeRemote{}
	deps := Deps{Repo: portsRepo{}, Docs: docs, Remote: remote, Logging: plainLogging{}}
	script := charWriteFile(t, filepath.Join(dir, "script"),
		"doc put users u1 --payload {}\n"+
			"--sync --durability=full doc put users u2 --payload {}\n")

	code, _, stderr := passedRun(deps, "",
		"--repo", repo, "--sync=false", "--sign-key", "KEY", "--durability", "relaxed", "repl", "--script", script)
	if code != 0 || stderr != "" || len(docs.cfgs) != 2 {
		t.Fatalf("repl: exit %d, stderr %q, %d write(s); want 2 writes", code, stderr, len(docs.cfgs))
	}
	first, second := docs.cfgs[0], docs.cfgs[1]
	if first.SignKey != "KEY" || !first.SignCommits || first.Durability != domain.DurabilityRelaxed || first.RepoPath != repo {
		t.Errorf("a line without flags of its own wrote with %+v; want the sign key, the durability and the repository of the REPL", first)
	}
	if second.Durability != domain.DurabilityFull || second.SignKey != "KEY" {
		t.Errorf("a line with --durability=full wrote with %+v; want its own durability and the sign key of the REPL", second)
	}
	if want := []string{"fetch", "push commit-1"}; !slices.Equal(remote.log, want) {
		t.Errorf("exchanges with origin = %q, want %q: --sync=false of the REPL holds for the first line, --sync of the second wins", remote.log, want)
	}
}

// TestPassedOnListsOnlyTheFlagsThatWereSet checks what a command hands to
// the invocations it runs: the global flags its own invocation set, each as
// "--name=value" in the order of their names, and none that was left at its
// default, wherever on the command line it was given.
func TestPassedOnListsOnlyTheFlagsThatWereSet(t *testing.T) {
	isolateCLIEnv(t)
	cases := []struct {
		args []string
		want []string
	}{
		{[]string{"version"}, nil},
		{[]string{"--json", "version"}, []string{"--json=true"}},
		{[]string{"version", "--sync=false", "--repo", "/r", "--sign-key", "a b"}, []string{"--repo=/r", "--sign-key=a b", "--sync=false"}},
		{[]string{"--durability", "relaxed", "--log-level", "debug", "--log-format", "json", "--sign", "version"},
			[]string{"--durability=relaxed", "--log-format=json", "--log-level=debug", "--sign=true"}},
	}
	for _, tc := range cases {
		root := newRootCmd(Deps{})
		root.SetArgs(tc.args)
		root.SetOut(&bytes.Buffer{})
		cmd, err := root.ExecuteContextC(context.Background())
		if err != nil {
			t.Fatalf("%q: %v", tc.args, err)
		}
		if got := passedOn(cmd); !slices.Equal(got, tc.want) {
			t.Errorf("passedOn after %q = %q, want %q", tc.args, got, tc.want)
		}
	}
}

// passedDoctor is a Maintenance whose doctor reports status with one check.
//
// Invariants: the embedded Maintenance is nil, so any other command panics.
type passedDoctor struct {
	Maintenance // nil: only DoctorService is called

	status doctorapp.Status
}

// DoctorService returns d as the use case of `doctor`.
func (d passedDoctor) DoctorService(Config) Diagnoser { return d }

// Diagnose returns a report of the status of d.
func (d passedDoctor) Diagnose(context.Context, doctorapp.Options) (doctorapp.Report, error) {
	return doctorapp.Report{
		Status:   d.status,
		RepoPath: "/repo",
		Checks:   []doctorapp.Check{{Name: doctorapp.CheckMainRef, Status: d.status, Message: "probe"}},
	}, nil
}

// TestReplLinesEndAsTheirCommandsDoOutsideTheREPL checks that a line of the
// REPL runs through the executor of the CLI: its error is rendered as JSON
// when the line itself asks for it, and as text when the line turns the
// --json of the REPL off; a doctor that ends with its warn status prints
// its report and nothing else. Before, the REPL rendered every error with
// its own --json and printed the exit status of doctor as
// "Error (internal): doctor: warn".
func TestReplLinesEndAsTheirCommandsDoOutsideTheREPL(t *testing.T) {
	isolateCLIEnv(t)
	dir := t.TempDir()
	repo := filepath.Join(dir, "repo")
	docs := &passedDocs{getErr: domain.ErrDocNotFound}
	deps := Deps{Repo: portsRepo{}, Docs: docs, Maintenance: passedDoctor{status: doctorapp.StatusWarn}, Logging: plainLogging{}}
	jsonError := "{\n  \"code\": 3,\n  \"kind\": \"not_found\",\n  \"message\": \"document not found\",\n  \"retryable\": false\n}\n"
	textError := "Error (not_found): document not found\n"

	script := charWriteFile(t, filepath.Join(dir, "script"), "--json doc get users missing\ndoc get users missing\n")
	if code, stdout, stderr := passedRun(deps, "", "--repo", repo, "repl", "--script", script); code != 0 || stdout != "" || stderr != jsonError+textError {
		t.Errorf("a line with --json of its own: exit %d, stdout %q, stderr %q; want its error as JSON, then the next line's as text", code, stdout, stderr)
	}

	charWriteFile(t, script, "--json=false doc get users missing\ndoc get users missing\n")
	if code, stdout, stderr := passedRun(deps, "", "--repo", repo, "--json", "repl", "--script", script); code != 0 || stdout != "" || stderr != textError+jsonError {
		t.Errorf("a line with --json=false under `--json repl`: exit %d, stdout %q, stderr %q; want its error as text, then the next line's as JSON", code, stdout, stderr)
	}

	charWriteFile(t, script, "doctor\n")
	code, stdout, stderr := passedRun(deps, "", "--repo", repo, "repl", "--script", script)
	if want := "Status: warn     (/repo)\n  warn     main_ref           probe\n"; code != 0 || stdout != want || stderr != "" {
		t.Errorf("doctor with a warning inside the REPL: exit %d, stdout %q, stderr %q; want the report %q and nothing on stderr", code, stdout, stderr, want)
	}
}
