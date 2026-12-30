package repo

// Characterization tests: they pin what the repository lifecycle services do
// today (init, clone, status, repair manifest): the manifest init writes, the
// directory clone derives from a URL, and for every repair scenario the
// complete result, the manifest written and the exact error. The CLI prints
// these results and maps the errors to exit codes, and the SDK builds the
// same services, so a refactor of the package or of its wiring must keep
// them. New helpers carry the prefix "char"; the fakes of the ports come
// from the tests of each service.

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// charAbs is the absolute form a driver makes of a path before it binds the
// services to it (the services check the path, they do not resolve it). It
// fails the test when path has none.
//
// Time: O(p) | Space: O(p), where p is the length of the absolute path; a
// relative path costs one os.Getwd as well.
func charAbs(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("Abs(%q): %v", path, err)
	}
	return abs
}

// TestCharErrorTextsAndActions pins the words of the package's errors and
// the values of the repair actions. The errors reach the user through the
// CLI (which appends its own remedy to the two repair refusals) and the
// actions are printed as they are in the JSON output of `repair manifest`.
func TestCharErrorTextsAndActions(t *testing.T) {
	cases := []struct{ got, want string }{
		{ErrRepoURLRequired.Error(), "repo url is required"},
		{ErrClonePathRequired.Error(), "clone path is required"},
		{ErrRepairNeedsForce.Error(), "manifest repair contradicts the repository"},
		{ErrRepairNeedsFormat.Error(), "stream format cannot be inferred"},
		{string(RepairCreated), "created"},
		{string(RepairUpdated), "updated"},
		{string(RepairUnchanged), "unchanged"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}

// TestCharInitWritesTheDefaultManifest pins the manifest a plain init writes,
// field by field: version 2, the name of the directory the service is bound
// to, the creation time of the injected clock converted to UTC, sharded
// layout, append history, no migrations. It also pins the calls: the
// repository is created, then the manifest written, both by the store bound
// to that directory, and no remote is set.
func TestCharInitWritesTheDefaultManifest(t *testing.T) {
	// 09:00 at -03:00 is 12:00 UTC.
	local := time.Date(2026, 1, 11, 9, 0, 0, 123, time.FixedZone("BRT", -3*3600))
	store := &fakeRepoStore{}
	target := filepath.Join(t.TempDir(), "ledger-repo")

	if err := NewInitService(charAbs(t, target), InitPorts{Store: store, Clock: fakes.Clock{At: local}}).Init(context.Background(), InitOptions{}); err != nil {
		t.Fatalf("Init: %v", err)
	}
	want := domain.Manifest{
		Version:      2,
		Name:         "ledger-repo",
		CreatedAt:    time.Date(2026, 1, 11, 12, 0, 0, 123, time.UTC),
		StreamLayout: domain.StreamLayoutSharded,
		HistoryMode:  domain.HistoryModeAppend,
	}
	if !reflect.DeepEqual(store.manifest, want) {
		t.Fatalf("manifest\n got %+v\nwant %+v", store.manifest, want)
	}
	if store.manifest.CreatedAt.Location() != time.UTC {
		t.Fatalf("CreatedAt must be in UTC, got %v", store.manifest.CreatedAt.Location())
	}
	if !reflect.DeepEqual(store.calls, []string{"init", "manifest"}) {
		t.Fatalf("calls %v; want init and manifest", store.calls)
	}
}

// TestCharInitOptions pins how each option reaches the store: the name is
// trimmed and a blank one falls back to the directory name; layout and
// history mode replace the defaults when set; the remote is added as
// "origin" after the manifest when its URL is not blank.
//
// Two behaviours here look like oversights and are pinned as they are: the
// layout and the history mode are written without validation (the CLI parses
// its flags first, the service trusts its caller), and the remote URL is
// handed over with its surrounding white space.
func TestCharInitOptions(t *testing.T) {
	now := time.Date(2026, 1, 11, 9, 0, 0, 0, time.UTC)
	base := domain.Manifest{Version: 2, CreatedAt: now, StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}
	with := func(edit func(*domain.Manifest)) domain.Manifest {
		m := base
		edit(&m)
		return m
	}
	cases := []struct {
		name      string
		opts      InitOptions
		want      domain.Manifest
		wantCalls []string
		remoteURL string
	}{
		{"name is trimmed", InitOptions{Name: "  shop \t"},
			with(func(m *domain.Manifest) { m.Name = "shop" }), []string{"init", "manifest"}, ""},
		{"blank name falls back to the directory", InitOptions{Name: " \t"},
			with(func(m *domain.Manifest) { m.Name = "ledger-repo" }), []string{"init", "manifest"}, ""},
		{"flat layout, amend history", InitOptions{Name: "shop", StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend},
			with(func(m *domain.Manifest) {
				m.Name, m.StreamLayout, m.HistoryMode = "shop", domain.StreamLayoutFlat, domain.HistoryModeAmend
			}), []string{"init", "manifest"}, ""},
		{"unknown layout and history mode are written as given", InitOptions{Name: "shop", StreamLayout: "diagonal", HistoryMode: "rewrite"},
			with(func(m *domain.Manifest) { m.Name, m.StreamLayout, m.HistoryMode = "shop", "diagonal", "rewrite" }), []string{"init", "manifest"}, ""},
		{"remote", InitOptions{Name: "shop", RemoteURL: "https://example.com/org/shop.git"},
			with(func(m *domain.Manifest) { m.Name = "shop" }), []string{"init", "manifest", "remote"}, "https://example.com/org/shop.git"},
		{"remote URL keeps its white space", InitOptions{Name: "shop", RemoteURL: "  https://example.com/org/shop.git\n"},
			with(func(m *domain.Manifest) { m.Name = "shop" }), []string{"init", "manifest", "remote"}, "  https://example.com/org/shop.git\n"},
		{"blank remote URL sets no remote", InitOptions{Name: "shop", RemoteURL: " \t"},
			with(func(m *domain.Manifest) { m.Name = "shop" }), []string{"init", "manifest"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeRepoStore{}
			target := filepath.Join(t.TempDir(), "ledger-repo")
			if err := NewInitService(target, InitPorts{Store: store, Clock: fakes.Clock{At: now}}).Init(context.Background(), tc.opts); err != nil {
				t.Fatalf("Init: %v", err)
			}
			if !reflect.DeepEqual(store.manifest, tc.want) {
				t.Fatalf("manifest\n got %+v\nwant %+v", store.manifest, tc.want)
			}
			if !reflect.DeepEqual(store.calls, tc.wantCalls) {
				t.Fatalf("calls %v, want %v", store.calls, tc.wantCalls)
			}
			if tc.remoteURL == "" {
				return
			}
			if store.remoteName != "origin" || store.remoteURL != tc.remoteURL {
				t.Fatalf("remote: name %q url %q", store.remoteName, store.remoteURL)
			}
		})
	}
}

// TestCharInitStopsAtTheFirstStoreError pins that Init returns the store's
// error itself (so the git adapter's "already exists" keeps its identity for
// the CLI) and does nothing after it: no manifest in a repository that could
// not be created, no remote when the manifest could not be written.
func TestCharInitStopsAtTheFirstStoreError(t *testing.T) {
	boom := errors.New("target already holds a repository")
	opts := InitOptions{Name: "shop", RemoteURL: "https://example.com/org/shop.git"}
	cases := []struct {
		name      string
		store     *fakeRepoStore
		wantCalls []string
	}{
		{"init", &fakeRepoStore{initErr: boom}, []string{"init"}},
		{"manifest", &fakeRepoStore{manifestErr: boom}, []string{"init", "manifest"}},
		{"remote", &fakeRepoStore{remoteErr: boom}, []string{"init", "manifest", "remote"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := NewInitService(t.TempDir(), InitPorts{Store: tc.store, Clock: fakes.Clock{At: time.Unix(0, 0)}}).Init(context.Background(), opts)
			if err != boom {
				t.Fatalf("error %v, want the store's error", err)
			}
			if !reflect.DeepEqual(tc.store.calls, tc.wantCalls) {
				t.Fatalf("calls %v, want %v", tc.store.calls, tc.wantCalls)
			}
		})
	}

	store := &fakeRepoStore{}
	if err := NewInitService(" \t", InitPorts{Store: store, Clock: fakes.Clock{}}).Init(context.Background(), opts); err != domain.ErrRepoPathRequired || len(store.calls) != 0 {
		t.Fatalf("blank path: error %v, calls %v", err, store.calls)
	}
}

// TestCharCloneDefaultDirectory pins the directory `ledgerdb clone <url>`
// creates when no path is given: the last component of the URL, after "/" or
// ":", without one trailing slash and without one ".git" suffix, handed to
// the cloner as it is (the git adapter's cloner resolves it against the
// working directory); and which URLs have no usable last component.
//
// Two results look like bugs and are pinned as they are: a URL ending in
// "/.." (or "/.") names the parent (or current) directory, which the git
// adapter's cloner then refuses because it exists, and a URL with two
// trailing slashes is rejected with the whole URL quoted as an "invalid
// clone dir".
func TestCharCloneDefaultDirectory(t *testing.T) {
	cases := []struct {
		url     string
		dir     string // "" when the URL is rejected
		errText string
	}{
		{"https://example.com/ledgerdb.git", "ledgerdb", ""},
		{"https://example.com/org/repo", "repo", ""},
		{"https://example.com/org/repo/", "repo", ""},
		{"https://example.com/org/repo.git/", "repo", ""},
		{"  https://example.com/org/repo.git \n", "repo", ""},
		{"git@github.com:org/repo.git", "repo", ""},
		{"git@github.com:repo.git", "repo", ""},
		{"ssh://git@example.com:2222/org/repo.git", "repo", ""},
		{"repo.git", "repo", ""},
		{"repo", "repo", ""},
		{"repo.git.git", "repo.git", ""},
		{"https://example.com/org/my repo.git", "my repo", ""},
		{"https://example.com/org/repo .git", "repo", ""},
		{"https://example.com/org/..", "..", ""},
		{"https://example.com/org/.", ".", ""},

		{".git", "", "clone path is required"},
		{"https://example.com/.git", "", "clone path is required"},
		{"https://example.com/org/ .git", "", "clone path is required"},
		{"/", "", "clone path is required"},
		{"https://example.com/org/repo//", "", `invalid clone dir "https://example.com/org/repo/": clone path is required`},
	}
	for _, tc := range cases {
		t.Run(tc.url, func(t *testing.T) {
			cloner := &fakeCloner{}
			err := NewCloneService(cloner).Clone(context.Background(), tc.url, "")
			if tc.dir == "" {
				if err == nil || err.Error() != tc.errText || !errors.Is(err, ErrClonePathRequired) {
					t.Fatalf("error %q, want %q", err, tc.errText)
				}
				if cloner.calledURL != "" || cloner.calledPath != "" {
					t.Fatalf("a rejected URL reached the cloner: %q %q", cloner.calledURL, cloner.calledPath)
				}
				return
			}
			if err != nil {
				t.Fatalf("Clone: %v", err)
			}
			if want := tc.dir; cloner.calledPath != want {
				t.Fatalf("clone directory %q, want %q", cloner.calledPath, want)
			}
		})
	}
}

// TestCharCloneArguments pins what reaches the cloner and what stops before
// it: the URL and the explicit path are trimmed, and the path is otherwise
// handed over as it is (the git adapter's cloner makes a relative one
// absolute); a blank URL is ErrRepoURLRequired whatever the path; the
// cloner's error is returned as it is. The composition root (internal/wire)
// hands this service the git adapter's cloner; a cloner that got the raw
// arguments would create a directory named with spaces.
func TestCharCloneArguments(t *testing.T) {
	ctx := context.Background()
	target := filepath.Join(t.TempDir(), "copy")

	cloner := &fakeCloner{}
	if err := NewCloneService(cloner).Clone(ctx, "\thttps://example.com/org/repo.git ", "  "+target+"\n"); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	if cloner.calledURL != "https://example.com/org/repo.git" || cloner.calledPath != target {
		t.Fatalf("cloner got url %q path %q", cloner.calledURL, cloner.calledPath)
	}

	for _, url := range []string{"", " \t\n"} {
		cloner = &fakeCloner{}
		if err := NewCloneService(cloner).Clone(ctx, url, target); err != ErrRepoURLRequired || cloner.calledPath != "" {
			t.Fatalf("url %q: error %v, cloner path %q", url, err, cloner.calledPath)
		}
	}

	boom := errors.New("authentication required")
	if err := NewCloneService(&fakeCloner{err: boom}).Clone(ctx, "https://example.com/org/repo.git", target); err != boom {
		t.Fatalf("error %v, want the cloner's error", err)
	}
}

// TestCharStatusResult pins that Status returns the store's status unchanged
// except for Path, which is always the path the service is bound to (the
// absolute path a driver makes of the one asked about), and that a store
// error comes back as it is with a zero status.
func TestCharStatusResult(t *testing.T) {
	created := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	stored := domain.RepoStatus{
		Path:        "/somewhere/else",
		IsBare:      true,
		HasHead:     true,
		HeadHash:    "0123456789abcdef0123456789abcdef01234567",
		HasManifest: true,
		Manifest:    domain.Manifest{Version: 2, Name: "shop", CreatedAt: created, StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend, AppliedMigrations: []string{"0001_init"}},
	}
	target := charAbs(t, t.TempDir())
	store := &fakeStatusStore{status: stored}

	got, err := NewStatusService(target, store).Status(context.Background())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	want := stored
	want.Path = target
	if !reflect.DeepEqual(got, want) || store.calls != 1 {
		t.Fatalf("status\n got %+v\nwant %+v\n(store asked %d times)", got, want, store.calls)
	}

	boom := errors.New("not a git repository")
	got, err = NewStatusService(target, &fakeStatusStore{status: stored, err: boom}).Status(context.Background())
	if err != boom || !reflect.DeepEqual(got, domain.RepoStatus{}) {
		t.Fatalf("store error: status %+v, err %v", got, err)
	}

	got, err = NewStatusService("", store).Status(context.Background())
	if err != domain.ErrRepoPathRequired || !reflect.DeepEqual(got, domain.RepoStatus{}) {
		t.Fatalf("blank path: status %+v, err %v", got, err)
	}
}

// The texts of the repair scenarios: the reference charDetected samples,
// the detail the adapter gives for documents that mix formats, and the
// contradiction a repair reports for them.
const (
	charRef       = "refs/heads/main"
	charMixDetail = "collections disagree: flat/append (a); sharded/append (b)"
	charMixed     = "the documents mix stream formats (" + charMixDetail + ")"
)

// charDetected is a detection that found documents in layout and mode on
// charRef, in three collections. Three, not one as in detectedAs: the
// scenarios compare the detection in the result with this input, and a
// count that no default gives shows a detection the service rebuilt.
func charDetected(layout domain.StreamLayout, mode domain.HistoryMode) DetectedFormat {
	return DetectedFormat{Found: true, Layout: layout, HistoryMode: mode, Ref: charRef, Collections: 3}
}

// charDeclared is a complete db.yaml: identity and migration bookkeeping that
// every rewrite must keep, with the version and format given.
func charDeclared(version int, layout domain.StreamLayout, mode domain.HistoryMode) domain.Manifest {
	return domain.Manifest{
		Version:           version,
		Name:              "shop",
		CreatedAt:         time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC),
		StreamLayout:      layout,
		HistoryMode:       mode,
		AppliedMigrations: []string{"0001_init", "0002_prices"},
	}
}

// TestCharRepairScenarios pins, for each state a repository can be in, what
// `repair manifest` answers: the action, the manifest it reports and writes,
// the previous manifest, the warnings in their order, and the exact text of
// each refusal together with the partial result that comes with it.
//
// The rules they add up to: each of layout and history mode comes from the
// explicit option, else the documents, else db.yaml, else the default;
// mixed documents need both values from somewhere other than the default
// (ErrRepairNeedsFormat, checked first, also when forced); any contradiction
// with the documents or with a readable db.yaml needs Force
// (ErrRepairNeedsForce); a rewrite keeps the name, creation time and applied
// migrations, raises the version to 2 at least, and a db.yaml that already
// says the same is left alone.
func TestCharRepairScenarios(t *testing.T) {
	const flat, sharded = domain.StreamLayoutFlat, domain.StreamLayoutSharded
	const appendMode, amend = domain.HistoryModeAppend, domain.HistoryModeAmend
	mixed := DetectedFormat{Ambiguous: true, Detail: charMixDetail}
	fresh := func(layout domain.StreamLayout, mode domain.HistoryMode) domain.Manifest {
		return domain.Manifest{Version: 2, Name: "ledger-repo", StreamLayout: layout, HistoryMode: mode}
	}
	ptr := func(m domain.Manifest) *domain.Manifest { return &m }

	damagedLayout := ManifestFile{Exists: true, Manifest: charDeclared(2, "", appendMode),
		Problems: []string{"parse manifest stream_layout: invalid stream layout: shardd"}}
	damagedLayoutAmend := ManifestFile{Exists: true, Manifest: charDeclared(2, "", amend),
		Problems: []string{"parse manifest stream_layout: invalid stream layout: shardd"}}
	damagedMode := ManifestFile{Exists: true, Manifest: charDeclared(2, sharded, ""),
		Problems: []string{"parse manifest history_mode: invalid history mode: appnd"}}
	unreadable := ManifestFile{Exists: true, Problems: []string{"parse manifest: yaml: line 1: did not find expected key", "parse manifest created_at: empty"}}

	cases := []struct {
		name     string
		detected DetectedFormat
		file     ManifestFile
		opts     RepairManifestOptions
		// want is the result without Path and Detected, which every case
		// checks against the inputs.
		want    RepairManifestResult
		written *domain.Manifest
		errIs   error
		errText string
	}{
		// No db.yaml (every fresh git clone).
		{name: "created from the documents",
			detected: charDetected(flat, amend),
			want:     RepairManifestResult{Action: RepairCreated, Manifest: fresh(flat, amend)},
			written:  ptr(fresh(flat, amend))},
		{name: "created with the defaults when there are no documents",
			want:    RepairManifestResult{Action: RepairCreated, Manifest: fresh(sharded, appendMode)},
			written: ptr(fresh(sharded, appendMode))},
		{name: "created from the options when there are no documents",
			opts:    RepairManifestOptions{StreamLayout: flat, HistoryMode: amend},
			want:    RepairManifestResult{Action: RepairCreated, Manifest: fresh(flat, amend)},
			written: ptr(fresh(flat, amend))},
		{name: "one option, the other value from the documents",
			detected: charDetected(flat, amend),
			opts:     RepairManifestOptions{HistoryMode: amend},
			want:     RepairManifestResult{Action: RepairCreated, Manifest: fresh(flat, amend)},
			written:  ptr(fresh(flat, amend))},
		{name: "option against the documents is refused",
			detected: charDetected(sharded, appendMode),
			opts:     RepairManifestOptions{StreamLayout: flat},
			want:     RepairManifestResult{Manifest: fresh(flat, appendMode)},
			errIs:    ErrRepairNeedsForce,
			errText:  "manifest repair contradicts the repository: flat/append contradicts the documents on refs/heads/main (sharded/append)"},
		{name: "option against the documents, forced",
			detected: charDetected(sharded, appendMode),
			opts:     RepairManifestOptions{StreamLayout: flat, Force: true},
			want: RepairManifestResult{Action: RepairCreated, Manifest: fresh(flat, appendMode),
				Warnings: []string{"flat/append contradicts the documents on refs/heads/main (sharded/append)"}},
			written: ptr(fresh(flat, appendMode))},

		// Documents that mix formats.
		{name: "mixed documents need both values",
			detected: mixed,
			opts:     RepairManifestOptions{Force: true},
			want:     RepairManifestResult{Manifest: fresh(sharded, appendMode)},
			errIs:    ErrRepairNeedsFormat,
			errText:  "stream format cannot be inferred: " + charMixDetail + "; choose the stream layout and history mode explicitly"},
		{name: "mixed documents with the layout chosen need the history mode",
			detected: mixed,
			opts:     RepairManifestOptions{StreamLayout: flat, Force: true},
			want:     RepairManifestResult{Manifest: fresh(flat, appendMode)},
			errIs:    ErrRepairNeedsFormat,
			errText:  "stream format cannot be inferred: " + charMixDetail + "; choose the history mode explicitly"},
		{name: "mixed documents with the history mode chosen need the layout",
			detected: mixed,
			opts:     RepairManifestOptions{HistoryMode: amend},
			want:     RepairManifestResult{Manifest: fresh(sharded, amend)},
			errIs:    ErrRepairNeedsFormat,
			errText:  "stream format cannot be inferred: " + charMixDetail + "; choose the stream layout explicitly"},
		{name: "mixed documents with both values chosen still need force",
			detected: mixed,
			opts:     RepairManifestOptions{StreamLayout: sharded, HistoryMode: appendMode},
			want:     RepairManifestResult{Manifest: fresh(sharded, appendMode)},
			errIs:    ErrRepairNeedsForce,
			errText:  "manifest repair contradicts the repository: " + charMixed},
		{name: "mixed documents, both values chosen, forced",
			detected: mixed,
			opts:     RepairManifestOptions{StreamLayout: sharded, HistoryMode: appendMode, Force: true},
			want:     RepairManifestResult{Action: RepairCreated, Manifest: fresh(sharded, appendMode), Warnings: []string{charMixed}},
			written:  ptr(fresh(sharded, appendMode))},
		{name: "mixed documents under a complete db.yaml leave it alone, with a warning",
			detected: mixed,
			file:     ManifestFile{Exists: true, Manifest: charDeclared(2, flat, amend)},
			want: RepairManifestResult{Action: RepairUnchanged, Manifest: charDeclared(2, flat, amend),
				Previous: ptr(charDeclared(2, flat, amend)), Warnings: []string{charMixed}}},
		{name: "mixed documents under a db.yaml that lost its history mode",
			detected: mixed,
			file:     damagedMode,
			want:     RepairManifestResult{Manifest: charDeclared(2, sharded, appendMode), Previous: ptr(charDeclared(2, sharded, ""))},
			errIs:    ErrRepairNeedsFormat,
			errText:  "stream format cannot be inferred: " + charMixDetail + "; choose the history mode explicitly"},

		// A db.yaml that is already there.
		{name: "db.yaml that matches the documents is left alone",
			detected: charDetected(flat, amend),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(2, flat, amend)},
			opts:     RepairManifestOptions{Force: true},
			want:     RepairManifestResult{Action: RepairUnchanged, Manifest: charDeclared(2, flat, amend), Previous: ptr(charDeclared(2, flat, amend))}},
		{name: "version 1 db.yaml that matches keeps its version",
			detected: charDetected(flat, appendMode),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(1, flat, appendMode)},
			want:     RepairManifestResult{Action: RepairUnchanged, Manifest: charDeclared(1, flat, appendMode), Previous: ptr(charDeclared(1, flat, appendMode))}},
		{name: "db.yaml without documents is left alone",
			file: ManifestFile{Exists: true, Manifest: charDeclared(2, flat, amend)},
			want: RepairManifestResult{Action: RepairUnchanged, Manifest: charDeclared(2, flat, amend), Previous: ptr(charDeclared(2, flat, amend))}},
		{name: "db.yaml against the documents is refused",
			detected: charDetected(sharded, appendMode),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(2, flat, appendMode)},
			want:     RepairManifestResult{Manifest: charDeclared(2, sharded, appendMode), Previous: ptr(charDeclared(2, flat, appendMode))},
			errIs:    ErrRepairNeedsForce,
			errText:  "manifest repair contradicts the repository: sharded/append contradicts db.yaml (flat/append)"},
		{name: "db.yaml against the documents, forced",
			detected: charDetected(sharded, appendMode),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(2, flat, appendMode)},
			opts:     RepairManifestOptions{Force: true},
			want: RepairManifestResult{Action: RepairUpdated, Manifest: charDeclared(2, sharded, appendMode),
				Previous: ptr(charDeclared(2, flat, appendMode)), Warnings: []string{"sharded/append contradicts db.yaml (flat/append)"}},
			written: ptr(charDeclared(2, sharded, appendMode))},
		{name: "options against the documents and db.yaml name both",
			detected: charDetected(sharded, appendMode),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(2, sharded, appendMode)},
			opts:     RepairManifestOptions{StreamLayout: flat, HistoryMode: amend},
			want:     RepairManifestResult{Manifest: charDeclared(2, flat, amend), Previous: ptr(charDeclared(2, sharded, appendMode))},
			errIs:    ErrRepairNeedsForce,
			errText:  "manifest repair contradicts the repository: flat/amend contradicts the documents on refs/heads/main (sharded/append); flat/amend contradicts db.yaml (sharded/append)"},
		{name: "option against db.yaml without documents is refused",
			file:    ManifestFile{Exists: true, Manifest: charDeclared(2, sharded, appendMode)},
			opts:    RepairManifestOptions{HistoryMode: amend},
			want:    RepairManifestResult{Manifest: charDeclared(2, sharded, amend), Previous: ptr(charDeclared(2, sharded, appendMode))},
			errIs:   ErrRepairNeedsForce,
			errText: "manifest repair contradicts the repository: sharded/amend contradicts db.yaml (sharded/append)"},
		{name: "rewrite raises a version 1 db.yaml to version 2",
			detected: charDetected(sharded, appendMode),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(1, flat, appendMode)},
			opts:     RepairManifestOptions{Force: true},
			want: RepairManifestResult{Action: RepairUpdated, Manifest: charDeclared(2, sharded, appendMode),
				Previous: ptr(charDeclared(1, flat, appendMode)), Warnings: []string{"sharded/append contradicts db.yaml (flat/append)"}},
			written: ptr(charDeclared(2, sharded, appendMode))},
		{name: "rewrite keeps a version newer than this release",
			detected: charDetected(sharded, appendMode),
			file:     ManifestFile{Exists: true, Manifest: charDeclared(3, flat, appendMode)},
			opts:     RepairManifestOptions{Force: true},
			want: RepairManifestResult{Action: RepairUpdated, Manifest: charDeclared(3, sharded, appendMode),
				Previous: ptr(charDeclared(3, flat, appendMode)), Warnings: []string{"sharded/append contradicts db.yaml (flat/append)"}},
			written: ptr(charDeclared(3, sharded, appendMode))},

		// A damaged db.yaml.
		{name: "unreadable layout is rewritten from the documents without force",
			detected: charDetected(sharded, appendMode),
			file:     damagedLayout,
			want: RepairManifestResult{Action: RepairUpdated, Manifest: charDeclared(2, sharded, appendMode), Previous: ptr(charDeclared(2, "", appendMode)),
				Warnings: []string{"rewrote unreadable db.yaml field: parse manifest stream_layout: invalid stream layout: shardd"}},
			written: ptr(charDeclared(2, sharded, appendMode))},
		{name: "unreadable layout and a history mode against the documents is refused",
			detected: charDetected(sharded, appendMode),
			file:     damagedLayoutAmend,
			want:     RepairManifestResult{Manifest: charDeclared(2, sharded, appendMode), Previous: ptr(charDeclared(2, "", amend))},
			errIs:    ErrRepairNeedsForce,
			errText:  "manifest repair contradicts the repository: sharded/append contradicts db.yaml (unreadable/amend)"},
		{name: "unreadable layout and a history mode against the documents, forced",
			detected: charDetected(sharded, appendMode),
			file:     damagedLayoutAmend,
			opts:     RepairManifestOptions{Force: true},
			want: RepairManifestResult{Action: RepairUpdated, Manifest: charDeclared(2, sharded, appendMode), Previous: ptr(charDeclared(2, "", amend)),
				Warnings: []string{
					"sharded/append contradicts db.yaml (unreadable/amend)",
					"rewrote unreadable db.yaml field: parse manifest stream_layout: invalid stream layout: shardd",
				}},
			written: ptr(charDeclared(2, sharded, appendMode))},
		{name: "db.yaml with nothing readable is rewritten with the directory name",
			file: unreadable,
			want: RepairManifestResult{Action: RepairUpdated, Manifest: fresh(sharded, appendMode), Previous: &domain.Manifest{},
				Warnings: []string{
					"rewrote unreadable db.yaml field: parse manifest: yaml: line 1: did not find expected key",
					"rewrote unreadable db.yaml field: parse manifest created_at: empty",
				}},
			written: ptr(fresh(sharded, appendMode))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeManifestRepairStore{detected: tc.detected, file: tc.file}
			target := filepath.Join(t.TempDir(), "ledger-repo")
			abs := charAbs(t, target)

			got, err := NewRepairManifestService(abs, store).Repair(context.Background(), tc.opts)
			if tc.errIs == nil && err != nil {
				t.Fatalf("Repair: %v", err)
			}
			if tc.errIs != nil && (err == nil || err.Error() != tc.errText || !errors.Is(err, tc.errIs)) {
				t.Fatalf("error %q, want %q", err, tc.errText)
			}
			want := tc.want
			want.Path, want.Detected = abs, tc.detected
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result\n got %+v\nwant %+v", got, want)
			}
			if !reflect.DeepEqual(store.written, tc.written) {
				t.Fatalf("written manifest %+v, want %+v", store.written, tc.written)
			}
			wantCalls := []string{"detect", "read"}
			if tc.written != nil {
				wantCalls = append(wantCalls, "replace")
			}
			if !reflect.DeepEqual(store.calls, wantCalls) {
				t.Fatalf("store calls %q, want %q", store.calls, wantCalls)
			}
		})
	}
}

// TestCharRepairCreatedManifestHasNoCreationTime pins a gap: the service has
// no clock, so a db.yaml it creates from nothing carries the zero time as
// its creation time (the file then has no meaningful created_at). It looks
// like an omission; a refactor that injects a clock here changes the file
// `repair manifest` writes.
func TestCharRepairCreatedManifestHasNoCreationTime(t *testing.T) {
	store := &fakeManifestRepairStore{detected: charDetected(domain.StreamLayoutSharded, domain.HistoryModeAppend)}
	result, err := NewRepairManifestService(t.TempDir(), store).Repair(context.Background(), RepairManifestOptions{})
	if err != nil || store.written == nil {
		t.Fatalf("Repair: %v (written %v)", err, store.written)
	}
	if !store.written.CreatedAt.IsZero() || !result.Manifest.CreatedAt.IsZero() || store.written.AppliedMigrations != nil {
		t.Fatalf("created manifest %+v", store.written)
	}
}

// TestCharRepairInputValidation pins the errors for bad input and their
// order: the path the service is bound to first, then the layout, then the
// history mode, each before the repository is looked at. The two option errors are plain texts, not
// sentinels (the CLI validates its flags before calling).
func TestCharRepairInputValidation(t *testing.T) {
	cases := []struct {
		name    string
		path    string
		opts    RepairManifestOptions
		same    error
		errText string
	}{
		{"blank path", " \t", RepairManifestOptions{StreamLayout: "diagonal", HistoryMode: "rewrite"}, domain.ErrRepoPathRequired, "repo path is required"},
		{"unknown layout", "repo", RepairManifestOptions{StreamLayout: "diagonal", HistoryMode: "rewrite"}, nil, "invalid stream layout: diagonal"},
		{"unknown history mode", "repo", RepairManifestOptions{StreamLayout: domain.StreamLayoutFlat, HistoryMode: "rewrite"}, nil, "invalid history mode: rewrite"},
		{"layout in another case", "repo", RepairManifestOptions{StreamLayout: "Flat"}, nil, "invalid stream layout: Flat"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeManifestRepairStore{}
			result, err := NewRepairManifestService(tc.path, store).Repair(context.Background(), tc.opts)
			if err == nil || err.Error() != tc.errText || (tc.same != nil && err != tc.same) {
				t.Fatalf("error %q, want %q", err, tc.errText)
			}
			if errors.Is(err, ErrRepairNeedsForce) || errors.Is(err, ErrRepairNeedsFormat) {
				t.Fatalf("%v must not be a repair refusal", err)
			}
			if !reflect.DeepEqual(result, RepairManifestResult{}) || len(store.calls) != 0 {
				t.Fatalf("result %+v, store calls %q", result, store.calls)
			}
		})
	}
}

// TestCharRepairStoreErrors pins what Repair returns when a port fails: the
// port's error itself, a zero result when the repository could not be read,
// and, when only the write failed, the planned result without an action so
// the caller can still show what would have been written.
func TestCharRepairStoreErrors(t *testing.T) {
	boom := errors.New("boom")
	target := filepath.Join(t.TempDir(), "ledger-repo")
	abs := charAbs(t, target)
	detected := charDetected(domain.StreamLayoutFlat, domain.HistoryModeAppend)

	store := &fakeManifestRepairStore{detected: detected, detectErr: boom}
	result, err := NewRepairManifestService(abs, store).Repair(context.Background(), RepairManifestOptions{})
	if err != boom || !reflect.DeepEqual(result, RepairManifestResult{}) || !reflect.DeepEqual(store.calls, []string{"detect"}) {
		t.Fatalf("detect: result %+v, err %v, calls %q", result, err, store.calls)
	}

	store = &fakeManifestRepairStore{detected: detected, readErr: boom}
	result, err = NewRepairManifestService(abs, store).Repair(context.Background(), RepairManifestOptions{})
	if err != boom || !reflect.DeepEqual(result, RepairManifestResult{}) || !reflect.DeepEqual(store.calls, []string{"detect", "read"}) {
		t.Fatalf("read: result %+v, err %v, calls %q", result, err, store.calls)
	}

	store = &fakeManifestRepairStore{detected: detected, writeErr: boom}
	result, err = NewRepairManifestService(abs, store).Repair(context.Background(), RepairManifestOptions{})
	want := RepairManifestResult{
		Path:     abs,
		Manifest: domain.Manifest{Version: 2, Name: "ledger-repo", StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAppend},
		Detected: detected,
	}
	if err != boom || !reflect.DeepEqual(result, want) {
		t.Fatalf("write: result %+v, err %v; want %+v and the store's error", result, err, want)
	}
}
