package wire

import (
	"context"
	"io"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// The instant and the id sequence the tests give a process through the
// options of NewProcess. The instant is neither UTC nor a whole second, so
// a use case that converted or truncated it would show. Read-only.
var (
	testNow = time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.FixedZone("BRT", -3*60*60))
	testIDs = "01WIRE%020d"
)

// TestDepsWiresEveryFamily builds the Deps of a process and checks, by
// reflection, that every family is wired and that every builder of a family
// (a method that takes only the Config of an invocation and returns a use
// case) returns one, bound to a repository that does not exist, without
// touching it and without panicking. The CLI calls a builder each time a
// command runs, so a family left nil, or a builder that returned nil, would
// crash the command that needs it, and only that command's own test would
// say so; this test also covers a family or a builder added later, which no
// command test knows yet.
//
// Time: O(f·m) | Space: O(1), where f is the number of families and m the
// number of methods of one.
func TestDepsWiresEveryFamily(t *testing.T) {
	t.Parallel()
	p := NewProcess()
	defer p.Close()
	cfg := reflect.ValueOf(cli.Config{
		RepoPath:     filepath.Join(t.TempDir(), "absent"),
		StreamLayout: domain.DefaultStreamLayout,
		HistoryMode:  domain.HistoryModeAppend,
		Durability:   domain.DurabilityRelaxed,
	})

	deps := reflect.ValueOf(p.Deps())
	builders := 0
	for i := 0; i < deps.NumField(); i++ {
		name, family := deps.Type().Field(i).Name, deps.Field(i)
		if family.IsNil() {
			t.Errorf("Deps.%s is nil: the family is not wired", name)
			continue
		}
		if got := family.Elem().Interface(); got != any(p) {
			t.Errorf("Deps.%s is %T, want the process itself: its use cases would not share the runtime of the process", name, got)
		}
		// The methods of the family as the CLI sees them: those of the
		// interface, not every method of the process behind it.
		for m := 0; m < family.NumMethod(); m++ {
			method, signature := family.Type().Method(m), family.Method(m).Type()
			if signature.NumIn() != 1 || signature.In(0) != cfg.Type() || signature.NumOut() != 1 {
				continue
			}
			builders++
			if out := family.Method(m).Call([]reflect.Value{cfg})[0]; out.Kind() == reflect.Interface && out.IsNil() {
				t.Errorf("Deps.%s.%s returned nil: the command that asks for it would crash", name, method.Name)
			}
		}
	}
	// Every use case of the CLI but the index sync and the query plan, which
	// take more than a Config.
	if builders < 25 {
		t.Fatalf("called %d builders: the walk missed the families", builders)
	}
	if p.ExplainService() == nil {
		t.Error("Deps.Index.ExplainService returned nil")
	}
}

// TestEveryFamilyWorksOnOneRepository runs one use case of each family that
// works on a repository, in the order a user would, on one process whose
// clock and ids the test chose: init, a write, a read, the log, the
// integrity check, the health report, the head of main, the manifest and a
// log handler. Each result names what the family before it wrote, so a
// family wired to another store, to other codecs, to another repository or
// to another clock than its siblings fails here: the write must carry the
// injected id and time, the manifest and the report the injected time, and
// the resident process must see the commit the write returned.
//
// Time: O(1) | Space: O(1): one small repository, one document.
func TestEveryFamilyWorksOnOneRepository(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ids := &fakes.SeqIDs{Format: testIDs}
	p := NewProcess(WithClock(fakes.Clock{At: testNow}), WithIDs(ids))
	defer p.Close()
	deps := p.Deps()
	cfg := cli.Config{
		RepoPath:     filepath.Join(t.TempDir(), "repo"),
		StreamLayout: domain.DefaultStreamLayout,
		HistoryMode:  domain.HistoryModeAppend,
		Durability:   domain.DurabilityRelaxed,
	}

	if err := deps.Repo.InitService(cfg).Init(ctx, repoapp.InitOptions{Name: "wired"}); err != nil {
		t.Fatalf("Repo.InitService: %v", err)
	}
	manifest, err := deps.Repo.LoadManifest(ctx, cfg, cfg.RepoPath)
	if err != nil || manifest.Name != "wired" || !manifest.CreatedAt.Equal(testNow) {
		t.Fatalf("Repo.LoadManifest = %+v, %v; want the manifest init wrote, created at the clock's time %v", manifest, err, testNow)
	}

	put, err := deps.Docs.PutService(cfg).Put(ctx, "users", "u1", []byte(`{"name":"ana"}`))
	if err != nil {
		t.Fatalf("Docs.PutService: %v", err)
	}
	wantID := "01WIRE00000000000000000001"
	if put.TxID != wantID || put.CommitHash == "" {
		t.Fatalf("Docs.PutService wrote %+v, want the first id of the injected generator, %s", put, wantID)
	}
	got, err := deps.Docs.GetService(cfg).Get(ctx, "users", "u1")
	if err != nil || string(got.Payload) != `{"name":"ana"}` || got.TxID != wantID || got.TxHash != put.TxHash {
		t.Fatalf("Docs.GetService = %+v (%s), %v; want what the put wrote", got, got.Payload, err)
	}
	page, err := deps.Docs.LogService(cfg).LogPaginated(ctx, "users", "u1", docapp.LogOptions{})
	if err != nil || len(page.Entries) != 1 || page.Entries[0].TxID != wantID || page.Entries[0].Timestamp != testNow.UnixNano() {
		t.Fatalf("Docs.LogService = %+v, %v; want one entry with the injected id, written at the clock's time", page, err)
	}

	verified, err := deps.Inspect.VerifyService(cfg).Verify(ctx, integrityapp.VerifyOptions{})
	if err != nil || verified.Streams != 1 || verified.Valid != 1 {
		t.Fatalf("Inspect.VerifyService = %+v, %v; want one valid stream", verified, err)
	}
	report, err := deps.Maintenance.DoctorService(cfg).Diagnose(ctx, doctorapp.Options{})
	if err != nil || !report.CheckedAt.Equal(testNow) || report.RepoPath != cfg.RepoPath {
		t.Fatalf("Maintenance.DoctorService = %+v, %v; want a report of this repository, checked at the clock's time", report, err)
	}
	head, err := deps.Resident.MainHead(ctx, cfg)
	if err != nil || head != put.CommitHash {
		t.Fatalf("Resident.MainHead = %q, %v; want the commit of the put, %s", head, err, put.CommitHash)
	}
	status, err := deps.Repo.StatusService(cfg).Status(ctx)
	if err != nil || status.HeadHash != put.CommitHash || !status.HasManifest {
		t.Fatalf("Repo.StatusService = %+v, %v; want the commit of the put and the manifest", status, err)
	}
	if handler, err := deps.Logging.LogHandler("info", "text", io.Discard); err != nil || handler == nil {
		t.Fatalf("Logging.LogHandler = %v, %v; want a handler", handler, err)
	}
}

// TestOptionsReplaceOnlyWhatTheyName pins the two options of NewProcess: a
// process made without any has the wall clock and its own ULID generator,
// as the binary's; WithClock and WithIDs each replace their member and
// leave the other, the last option of a kind wins, and no option touches
// the codecs a write is encoded and hashed with. The characterization tests
// of the CLI run on processes made with them.
func TestOptionsReplaceOnlyWhatTheyName(t *testing.T) {
	t.Parallel()
	plain := NewProcess()
	defer plain.Close()
	if _, ok := plain.Codecs.Clock.(platform.RealClock); !ok {
		t.Fatalf("the clock of a process without options is %T, want the wall clock", plain.Codecs.Clock)
	}
	if _, ok := plain.Codecs.IDs.(*ident.ULIDGenerator); !ok {
		t.Fatalf("the id generator of a process without options is %T, want its ULID generator", plain.Codecs.IDs)
	}

	first, last := fakes.Clock{At: testNow}, fakes.Clock{At: testNow.Add(time.Hour)}
	ids := &fakes.SeqIDs{Format: testIDs}
	for _, c := range []struct {
		name      string
		opts      []Option
		wantClock any
		wantIDs   any
	}{
		{"a clock alone", []Option{WithClock(first)}, first, nil},
		{"ids alone", []Option{WithIDs(ids)}, platform.RealClock{}, ids},
		{"both", []Option{WithIDs(ids), WithClock(first)}, first, ids},
		{"the last clock wins", []Option{WithClock(first), WithClock(last)}, last, nil},
	} {
		p := NewProcess(c.opts...)
		if p.Codecs.Clock != c.wantClock {
			t.Errorf("%s: the clock is %v, want %v", c.name, p.Codecs.Clock, c.wantClock)
		}
		if _, own := p.Codecs.IDs.(*ident.ULIDGenerator); c.wantIDs == nil && !own || c.wantIDs != nil && p.Codecs.IDs != c.wantIDs {
			t.Errorf("%s: the id generator is %T, want %T (nil: its own ULID generator)", c.name, p.Codecs.IDs, c.wantIDs)
		}
		got, want := p.Codecs, plain.Codecs
		got.Clock, got.IDs, want.Clock, want.IDs = nil, nil, nil, nil
		if got != want {
			t.Errorf("%s: the options changed the other codecs: %+v, want %+v", c.name, got, want)
		}
		p.Close()
	}
}
