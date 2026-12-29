package ledgerdbsdk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// charWriteOptions are the four settings a client writes with, as
// TestNewGivesTheStoreTheseOptions pins them: the signing and the durability
// its git store was built with, and the history mode, which is no option of
// the store any more (every write carries its own): the client keeps it and
// hands it to every write and sync. A type of the test's own, since no type
// of the code holds the four together now.
type charWriteOptions struct {
	SignCommits bool
	SignKey     string
	HistoryMode domain.HistoryMode
	Durability  domain.Durability
}

// charStoreOptions reads the settings the client writes with: the options it
// gave to its git store, and the history mode it hands to every write and
// sync. The store does not expose its options, so this looks at the
// unexported fields by name: when the way the client builds or holds its
// store, or its history mode, changes, pin the same four values through
// whatever replaces these fields. The client holds its store in the
// core.Repo it builds its use cases on, and the history mode in its field
// historyMode.
//
// It fails the test with t.Fatal when the client has no store or a field it
// reads is gone, naming what to read instead.
func charStoreOptions(t *testing.T, client *Client) charWriteOptions {
	t.Helper()
	if client.repo.Store == nil {
		t.Fatal("the client has no git store")
	}
	options := reflect.ValueOf(client.repo.Store).Elem().FieldByName("options")
	if !options.IsValid() {
		t.Fatal("gitrepo.Store no longer has an options field: read the store options of the client another way")
	}
	field := func(name string) reflect.Value {
		value := options.FieldByName(name)
		if !value.IsValid() {
			t.Fatalf("gitrepo.StoreOptions no longer has the field %s", name)
		}
		return value
	}
	return charWriteOptions{
		SignCommits: field("SignCommits").Bool(),
		SignKey:     field("SignKey").String(),
		HistoryMode: client.historyMode,
		Durability:  domain.Durability(field("Durability").String()),
	}
}

// TestDefaultConfigReturnsTheseDefaults pins every field of DefaultConfig:
// auto sync on, no watch, an index next to the repository in state mode that
// polls every second in batches of 200 commits, with fast pragmas, fetch,
// only-changes and emitted results on, and no durability, layout or history
// mode chosen. The path is used as given, not cleaned or made absolute.
//
// Applications start from this value, so a default that changes when the
// configuration code is rewritten changes their behaviour without a compile
// error.
func TestDefaultConfigReturnsTheseDefaults(t *testing.T) {
	repo := filepath.Join("some", "repo")
	want := Config{
		RepoPath:     repo,
		AutoSync:     true,
		AutoWatch:    false,
		SignCommits:  false,
		SignKey:      "",
		StreamLayout: "",
		HistoryMode:  "",
		Durability:   "",
		Index: IndexConfig{
			DBPath:       filepath.Join("some", "repo", "index.db"),
			Mode:         IndexModeState,
			Interval:     time.Second,
			Jitter:       0,
			BatchCommits: 200,
			Fast:         true,
			Fetch:        true,
			OnlyChanges:  true,
			EmitResults:  true,
		},
	}
	if got := DefaultConfig(repo); got != want {
		t.Fatalf("DefaultConfig(%q) =\n %+v\nwant\n %+v", repo, got, want)
	}

	// An empty path is not rejected here (New rejects it): the index path is
	// then relative to the working directory.
	if got := DefaultConfig(""); got.RepoPath != "" || got.Index.DBPath != "index.db" {
		t.Fatalf("DefaultConfig(\"\") = %+v, want an empty repo path and index.db", got)
	}

	if DefaultDurability != DurabilityOrdered || string(DefaultDurability) != "ordered" {
		t.Fatalf("DefaultDurability = %q, want ordered", DefaultDurability)
	}
	if DefaultQueryPageLimit != 100 || QueryCursorVersion != 1 {
		t.Fatalf("DefaultQueryPageLimit = %d, QueryCursorVersion = %d, want 100 and 1", DefaultQueryPageLimit, QueryCursorVersion)
	}
}

// TestNewFillsTheZeroConfig pins the defaults New applies to a Config that
// only names the repository, which differ from DefaultConfig: the index is
// <repo>/index.db in state mode, the watch interval is 5 seconds and a batch
// is 1 commit; every switch stays off; the layout and history mode become
// those of the repository; the durability stays empty in the config (the
// store gets the default, see TestNewGivesTheStoreTheseOptions).
//
// These defaults live in normalizeConfig, unexported, and nothing else
// observes most of them: rewriting it, or moving it into the wiring the SDK
// shares with the CLI (internal/wire/core), could change one without a
// compile error.
func TestNewFillsTheZeroConfig(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	client := newFormatTestClient(t, Config{RepoPath: repoPath})
	want := Config{
		RepoPath:     repoPath,
		StreamLayout: StreamLayoutSharded,
		HistoryMode:  HistoryModeAppend,
		Index: IndexConfig{
			DBPath:       filepath.Join(repoPath, "index.db"),
			Mode:         IndexModeState,
			Interval:     5 * time.Second,
			BatchCommits: 1,
		},
	}
	if client.cfg != want {
		t.Fatalf("normalized config =\n %+v\nwant\n %+v", client.cfg, want)
	}
	if got := client.RepoPath(); got != repoPath {
		t.Fatalf("RepoPath() = %q, want %q", got, repoPath)
	}

	// New opens nothing: no index database, no watch.
	if _, err := os.Stat(want.Index.DBPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("New must not create the index database, stat: %v", err)
	}
	if _, err := client.DB(); err != ErrIndexNotOpen {
		t.Fatalf("DB() after New = %v, want ErrIndexNotOpen", err)
	}
	if client.WatchResults() != nil || client.WatchErrors() != nil {
		t.Fatal("New must not start an index watch")
	}

	// The default index path is where OpenIndex creates the database.
	if err := client.OpenIndex(context.Background()); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	if info, err := os.Stat(want.Index.DBPath); err != nil || info.IsDir() {
		t.Fatalf("OpenIndex must create %s: %v", want.Index.DBPath, err)
	}
}

// TestNewKeepsExplicitSettings pins that New changes nothing a caller set:
// paths are kept verbatim (not trimmed, cleaned or made absolute), a negative
// interval or jitter is kept (StartIndexWatch rejects it later), AutoWatch
// does not start a watch in New, and only a batch size below 1 is replaced
// (by 1).
//
// A rewritten normalisation that cleans paths or clamps values would change
// which files the client uses and when a bad setting is reported.
func TestNewKeepsExplicitSettings(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	dbPath := filepath.Join(t.TempDir(), "custom", "sidecar.db")
	cfg := Config{
		RepoPath:     repoPath,
		AutoSync:     true,
		AutoWatch:    true,
		SignCommits:  true,
		SignKey:      "KEY",
		StreamLayout: StreamLayoutFlat,
		HistoryMode:  HistoryModeAmend,
		Durability:   DurabilityRelaxed,
		Index: IndexConfig{
			DBPath:       dbPath,
			Mode:         IndexModeHistory,
			Interval:     -3 * time.Second,
			Jitter:       -2 * time.Second,
			BatchCommits: 7,
			Fast:         true,
			Fetch:        true,
			OnlyChanges:  true,
			EmitResults:  true,
		},
	}
	client := newFormatTestClient(t, cfg)
	if client.cfg != cfg {
		t.Fatalf("config changed:\n got  %+v\n want %+v", client.cfg, cfg)
	}
	if client.WatchResults() != nil {
		t.Fatal("New must not start a watch even with AutoWatch")
	}

	for _, batch := range []int{0, -5} {
		cfg.Index.BatchCommits = batch
		if got := newFormatTestClient(t, cfg).cfg.Index.BatchCommits; got != 1 {
			t.Fatalf("BatchCommits %d became %d, want 1", batch, got)
		}
	}

	// The repo path is kept as written, spaces included; the default index
	// path is derived from it with filepath.Join.
	odd := " rel" + string(filepath.Separator) + "path "
	client = newFormatTestClient(t, Config{RepoPath: odd})
	if got := client.RepoPath(); got != odd {
		t.Fatalf("RepoPath() = %q, want %q", got, odd)
	}
	if got, want := client.cfg.Index.DBPath, filepath.Join(odd, "index.db"); got != want {
		t.Fatalf("default index path = %q, want %q", got, want)
	}
}

// TestNewGivesTheStoreTheseOptions pins what the client's git store is built
// with, and the history mode the client hands to every write and sync (no
// option of the store any more; see charWriteOptions): durability "ordered"
// when the config leaves it empty or blank (the CLI default is "full"), the
// configured durability otherwise (case and surrounding spaces ignored), the
// history mode of the repository, and the signing settings as given. Unlike
// the CLI, a sign key alone does not turn signing on.
//
// The SDK builds its store with the constructors it shares with the CLI
// (core.Process.Repo): taking the CLI defaults would make every SDK write
// flush the device (several milliseconds per write) or sign commits, with no
// other test failing.
//
// Time: O(c) | Space: O(1), plus one New per case, where c is the number of
// cases.
func TestNewGivesTheStoreTheseOptions(t *testing.T) {
	appendRepo := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	amendRepo := newFormatTestRepo(t, domain.StreamLayoutFlat, domain.HistoryModeAmend)
	cases := []struct {
		name string
		cfg  Config
		want charWriteOptions
	}{
		{"zero config", Config{RepoPath: appendRepo},
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityOrdered}},
		{"default config", DefaultConfig(appendRepo),
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityOrdered}},
		{"blank durability", Config{RepoPath: appendRepo, Durability: "  "},
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityOrdered}},
		{"full", Config{RepoPath: appendRepo, Durability: DurabilityFull},
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityFull}},
		{"ordered", Config{RepoPath: appendRepo, Durability: DurabilityOrdered},
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityOrdered}},
		{"relaxed", Config{RepoPath: appendRepo, Durability: DurabilityRelaxed},
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityRelaxed}},
		{"case and spaces", Config{RepoPath: appendRepo, Durability: " FULL "},
			charWriteOptions{HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityFull}},
		{"amend repository", Config{RepoPath: amendRepo},
			charWriteOptions{HistoryMode: domain.HistoryModeAmend, Durability: domain.DurabilityOrdered}},
		{"sign key alone", Config{RepoPath: appendRepo, SignKey: "KEY"},
			charWriteOptions{SignKey: "KEY", HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityOrdered}},
		{"signing", Config{RepoPath: appendRepo, SignCommits: true, SignKey: "KEY"},
			charWriteOptions{SignCommits: true, SignKey: "KEY", HistoryMode: domain.HistoryModeAppend, Durability: domain.DurabilityOrdered}},
	}
	for _, tc := range cases {
		client := newFormatTestClient(t, tc.cfg)
		if got := charStoreOptions(t, client); got != tc.want {
			t.Errorf("%s: store options and history mode = %+v, want %+v", tc.name, got, tc.want)
		}
		// The config keeps the durability as written; only the store gets
		// the default.
		if client.cfg.Durability != tc.cfg.Durability {
			t.Errorf("%s: config durability = %q, want %q", tc.name, client.cfg.Durability, tc.cfg.Durability)
		}
	}
}

// TestNewAndOpenRequireARepoPath pins that an empty or blank repository path
// is rejected with ErrRepoPathRequired itself (not wrapped), by New and by
// Open, before any other setting is looked at.
//
// Callers compare this error; a constructor rebuilt on shared wiring could
// report a different error first (an invalid durability, a manifest problem
// of the working directory).
func TestNewAndOpenRequireARepoPath(t *testing.T) {
	for _, path := range []string{"", " ", "\t\n"} {
		cfg := Config{RepoPath: path, Durability: "fast", StreamLayout: "weird", HistoryMode: "weird"}
		client, err := New(cfg)
		if err != ErrRepoPathRequired || client != nil {
			t.Fatalf("New(%q) = %v, %v; want nil, ErrRepoPathRequired", path, client, err)
		}
		client, err = Open(context.Background(), cfg)
		if err != ErrRepoPathRequired || client != nil {
			t.Fatalf("Open(%q) = %v, %v; want nil, ErrRepoPathRequired", path, client, err)
		}
	}
}

// TestNewResolvesARelativePathOnce pins that New resolves a relative
// repository path once, against the working directory of that moment: the
// client works on the absolute path for its whole life, also after the
// process changed directory, while RepoPath and the default sidecar path
// keep the path as configured. The git adapter keys its handles on the path
// it is given and the use cases resolve nothing, so a client that handed
// them the path as configured would work on another repository, or none,
// once the working directory changed.
func TestNewResolvesARelativePathOnce(t *testing.T) {
	ctx := context.Background()
	repo := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	parent, name := filepath.Split(repo)
	t.Chdir(parent)
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	client := newFormatTestClient(t, offlineTestConfig(name))
	resolved := filepath.Join(wd, name)
	if client.RepoPath() != name || client.repoPath != resolved {
		t.Fatalf("RepoPath() = %q and the client works on %q; want %q, as configured, and %q", client.RepoPath(), client.repoPath, name, resolved)
	}
	if got, want := client.cfg.Index.DBPath, filepath.Join(name, "index.db"); got != want {
		t.Fatalf("default index path = %q, want %q, from the path as configured", got, want)
	}
	put, err := client.Put(ctx, "users", "u1", []byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	t.Chdir(t.TempDir())
	if doc, err := client.Get(ctx, "users", "u1"); err != nil || doc.TxHash != put.TxHash {
		t.Fatalf("Get after a change of directory = %+v, %v; want the document written, tx %s", doc, err, put.TxHash)
	}
	if report, err := client.Doctor(ctx); err != nil || report.RepoPath != resolved {
		t.Fatalf("Doctor after a change of directory: repository %q, error %v; want %q", report.RepoPath, err, resolved)
	}
}

// TestNewRejectsInvalidSettingsWithTheseTexts pins the error of every
// setting New validates and the order of the checks: the stream layout, then
// the history mode (each first as a value, then against the repository), and
// the durability last. The index mode is not validated by New.
//
// The texts are what a caller sees: of these errors only the mismatch wraps
// a sentinel of the SDK (ErrManifestMismatch), and the durability's wraps
// domain.ErrInvalidDurability, which the SDK does not export. The order
// decides which problem a caller is told about first.
func TestNewRejectsInvalidSettingsWithTheseTexts(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	notARepo := filepath.Join(t.TempDir(), "nothing")
	const mismatch = "ledgerdb-sdk: config does not match repository manifest: stream layout flat, but the repository uses sharded (per db.yaml)"
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"layout", Config{RepoPath: repoPath, StreamLayout: "weird"}, "invalid stream layout: weird"},
		{"layout is case sensitive", Config{RepoPath: repoPath, StreamLayout: "Sharded"}, "invalid stream layout: Sharded"},
		{"history mode", Config{RepoPath: repoPath, HistoryMode: "rewrite"}, "invalid history mode: rewrite"},
		{"durability", Config{RepoPath: repoPath, Durability: "fast"}, `invalid durability "fast": expected "full", "ordered" or "relaxed"`},
		{"layout before history mode", Config{RepoPath: repoPath, StreamLayout: "weird", HistoryMode: "rewrite"}, "invalid stream layout: weird"},
		{"layout mismatch before invalid history mode", Config{RepoPath: repoPath, StreamLayout: StreamLayoutFlat, HistoryMode: "rewrite"}, mismatch},
		{"history mode before durability", Config{RepoPath: repoPath, HistoryMode: "rewrite", Durability: "fast"}, "invalid history mode: rewrite"},
		{"mismatch before durability", Config{RepoPath: repoPath, StreamLayout: StreamLayoutFlat, Durability: "fast"}, mismatch},
		{"layout without a repository", Config{RepoPath: notARepo, StreamLayout: "weird"}, "invalid stream layout: weird"},
		{"durability without a repository", Config{RepoPath: notARepo, Durability: "fast"}, `invalid durability "fast": expected "full", "ordered" or "relaxed"`},
	}
	for _, tc := range cases {
		client, err := New(tc.cfg)
		if client != nil {
			_ = client.Close()
		}
		if err == nil || err.Error() != tc.want {
			t.Errorf("%s: error = %v, want %q", tc.name, err, tc.want)
		}
	}

	_, err := New(Config{RepoPath: repoPath, Durability: "fast"})
	if !errors.Is(err, domain.ErrInvalidDurability) {
		t.Fatalf("an invalid durability must wrap domain.ErrInvalidDurability, got %v", err)
	}
	for _, sentinel := range []error{ErrManifestMismatch, ErrRepoPathRequired} {
		if errors.Is(err, sentinel) {
			t.Fatalf("an invalid durability must not match %v", sentinel)
		}
	}

	// New keeps any index mode. The SDK refuses an invalid one at each sync
	// instead, in Client.indexSyncService ("invalid index mode: <mode>"),
	// and no test of this package pins that refusal. The CLI gives the same
	// text from its own check, indexapp.ParseMode: `index sync --mode bogus`
	// in TestUsageErrorsAreValidationErrors (internal/cli/usage_test.go)
	// pins it through the CLI, and TestCharIndexModesAndLimits
	// (internal/app/index) pins ParseMode itself.
	client := newFormatTestClient(t, Config{RepoPath: repoPath, Index: IndexConfig{Mode: "bogus"}})
	if client.cfg.Index.Mode != "bogus" {
		t.Fatalf("index mode = %q, want it kept as given", client.cfg.Index.Mode)
	}
}

// TestManifestMismatchErrorTexts pins the full text of ErrManifestMismatch
// for a layout and for a history mode that contradict the repository, both
// when the format comes from db.yaml and when it was detected from the
// documents, and that a config contradicting both reports the layout.
//
// Existing tests check errors.Is only; the text names the two values and
// where the repository's format came from, which is how an operator finds the
// wrong setting.
func TestManifestMismatchErrorTexts(t *testing.T) {
	const prefix = "ledgerdb-sdk: config does not match repository manifest: "
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")

	check := func(source string) {
		t.Helper()
		cases := []struct {
			layout  StreamLayout
			history HistoryMode
			want    string
		}{
			{StreamLayoutFlat, "", prefix + "stream layout flat, but the repository uses sharded (" + source + ")"},
			{"", HistoryModeAmend, prefix + "history mode amend, but the repository uses append (" + source + ")"},
			{StreamLayoutFlat, HistoryModeAmend, prefix + "stream layout flat, but the repository uses sharded (" + source + ")"},
			{StreamLayoutSharded, HistoryModeAmend, prefix + "history mode amend, but the repository uses append (" + source + ")"},
		}
		for _, tc := range cases {
			cfg := offlineTestConfig(repoPath)
			cfg.StreamLayout, cfg.HistoryMode = tc.layout, tc.history
			client, err := New(cfg)
			if client != nil {
				_ = client.Close()
			}
			if !errors.Is(err, ErrManifestMismatch) || err == ErrManifestMismatch {
				t.Fatalf("%s/%s: expected an error wrapping ErrManifestMismatch, got %v", tc.layout, tc.history, err)
			}
			if err.Error() != tc.want {
				t.Fatalf("%s/%s: error = %q, want %q", tc.layout, tc.history, err.Error(), tc.want)
			}
		}
	}
	check("per db.yaml")
	removeFormatTestManifest(t, repoPath)
	check("detected from its documents; db.yaml is missing")
}

// TestNewWithAnUnusableManifest pins what New returns when it cannot tell the
// format of the repository: without db.yaml and with collections in two
// formats, an error that wraps ErrFormatAmbiguous, names the formats found
// and gives the repair command; with a db.yaml that has an invalid value, the
// parse error with the advice to fix or rewrite the file. A version 1 db.yaml
// without a layout still opens as flat/append.
//
// The messages are produced by the git adapter and returned by New unchanged,
// and the "ambiguous format" sentinel is the domain's (ErrFormatAmbiguous is
// domain.ErrFormatAmbiguous): the message and its errors.Is identity must
// survive a change to either layer.
func TestNewWithAnUnusableManifest(t *testing.T) {
	repoPath := newFormatTestRepo(t, domain.StreamLayoutSharded, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "users", "u1")
	writeFormatTestManifest(t, repoPath, domain.StreamLayoutFlat, domain.HistoryModeAppend)
	putFormatTestDocs(t, newFormatTestClient(t, offlineTestConfig(repoPath)), "orders", "o1")
	removeFormatTestManifest(t, repoPath)

	_, err := New(offlineTestConfig(repoPath))
	wantAmbiguous := "db.yaml is missing in " + repoPath + " and stream format is ambiguous: collections disagree: " +
		"flat/append (orders); sharded/append (users); choose the format and write it with " +
		"`ledgerdb --repo " + repoPath + " repair manifest --layout <flat|sharded> --history-mode <append|amend> --force`"
	if err == nil || err.Error() != wantAmbiguous {
		t.Fatalf("ambiguous format error =\n %v\nwant\n %s", err, wantAmbiguous)
	}
	if !errors.Is(err, ErrFormatAmbiguous) || errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("expected ErrFormatAmbiguous and not ErrManifestMismatch, got %v", err)
	}

	manifestPath := filepath.Join(repoPath, "db.yaml")
	if err := os.WriteFile(manifestPath, []byte("version: 2\nname: x\nstream_layout: diagonal\nhistory_mode: append\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = New(offlineTestConfig(repoPath))
	wantBroken := "parse manifest stream_layout: invalid stream layout: diagonal " +
		"(fix db.yaml or rewrite it with `ledgerdb --repo " + repoPath + " repair manifest`)"
	if err == nil || err.Error() != wantBroken {
		t.Fatalf("broken db.yaml error =\n %v\nwant\n %s", err, wantBroken)
	}
	if errors.Is(err, ErrFormatAmbiguous) || errors.Is(err, ErrManifestMismatch) {
		t.Fatalf("a broken db.yaml must not match the format sentinels, got %v", err)
	}

	// A manifest written by the first releases has no stream_layout and no
	// history_mode: it means flat and append.
	if err := os.WriteFile(manifestPath, []byte("version: 1\nname: legacy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	client := newFormatTestClient(t, offlineTestConfig(repoPath))
	if client.layout != domain.StreamLayoutFlat || client.historyMode != domain.HistoryModeAppend {
		t.Fatalf("version 1 manifest opened as %s/%s, want flat/append", client.layout, client.historyMode)
	}
	if client.cfg.StreamLayout != StreamLayoutFlat || client.cfg.HistoryMode != HistoryModeAppend {
		t.Fatalf("config holds %s/%s, want flat/append", client.cfg.StreamLayout, client.cfg.HistoryMode)
	}
}

// TestClientOnAPathThatIsNotARepository pins that New succeeds on a path
// that is not a repository (missing or empty directory) with the default
// format sharded/append and creates nothing, and that every operation then
// fails with the error of its adapter: "open git repo: repository does not
// exist" (go-git's ErrRepositoryNotExists) for documents, sync, fetch, push
// and index sync, and "... is not a git repository" for Doctor and Maintain.
//
// Callers see these texts. Errors are classified by the layer that owns them
// (docs/refactor/PLAN.md, section 4), so an adapter error may come to match
// a domain error too: the text and the errors.Is identity must stay.
func TestClientOnAPathThatIsNotARepository(t *testing.T) {
	ctx := context.Background()
	missing := filepath.Join(t.TempDir(), "nothing")
	empty := t.TempDir()
	for _, dir := range []string{missing, empty} {
		cfg := Config{RepoPath: dir, Index: IndexConfig{DBPath: filepath.Join(t.TempDir(), "index.db")}}
		client := newFormatTestClient(t, cfg)
		if client.layout != domain.StreamLayoutSharded || client.historyMode != domain.HistoryModeAppend {
			t.Fatalf("%s: format = %s/%s, want the defaults sharded/append", dir, client.layout, client.historyMode)
		}

		calls := map[string]func() error{
			"Get":          func() error { _, err := client.Get(ctx, "users", "u1"); return err },
			"Put":          func() error { _, err := client.Put(ctx, "users", "u1", []byte(`{}`)); return err },
			"Patch":        func() error { _, err := client.Patch(ctx, "users", "u1", []byte(`[]`)); return err },
			"Delete":       func() error { _, err := client.Delete(ctx, "users", "u1"); return err },
			"Revert":       func() error { _, err := client.Revert(ctx, "users", "u1", RevertOptions{TxID: "x"}); return err },
			"Log":          func() error { _, err := client.Log(ctx, "users", "u1"); return err },
			"LogPaginated": func() error { _, err := client.LogPaginated(ctx, "users", "u1", LogOptions{}); return err },
			"Sync":         func() error { _, err := client.Sync(ctx, SyncOptions{}); return err },
			"Fetch":        func() error { return client.Fetch(ctx) },
			"Push":         func() error { return client.Push(ctx) },
		}
		for name, call := range calls {
			err := call()
			if err == nil || err.Error() != "open git repo: repository does not exist" {
				t.Errorf("%s on %s: error = %v, want %q", name, dir, err, "open git repo: repository does not exist")
				continue
			}
			if !errors.Is(err, git.ErrRepositoryNotExists) || errors.Is(err, ErrNotFound) {
				t.Errorf("%s on %s: the error must wrap go-git's ErrRepositoryNotExists and not match ErrNotFound: %v", name, dir, err)
			}
		}

		if _, err := client.Doctor(ctx); err == nil || err.Error() != "inspect repository: "+dir+" is not a git repository" {
			t.Errorf("Doctor on %s: error = %v", dir, err)
		}
		if _, err := client.Maintain(ctx, MaintainOptions{}); err == nil || err.Error() != "lock repository for maintenance: "+dir+" is not a git repository" {
			t.Errorf("Maintain on %s: error = %v", dir, err)
		}

		// The index database opens on its own; syncing it needs the repository.
		if err := client.OpenIndex(ctx); err != nil {
			t.Fatalf("OpenIndex on %s: %v", dir, err)
		}
		if _, err := client.SyncIndex(ctx); err == nil || err.Error() != "open git repo: repository does not exist" {
			t.Errorf("SyncIndex on %s: error = %v", dir, err)
		}
	}

	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the client must not create the repository directory, stat: %v", err)
	}
	if entries, err := os.ReadDir(empty); err != nil || len(entries) != 0 {
		t.Fatalf("the client must not write into a directory that is not a repository: %v, %v", entries, err)
	}
}
