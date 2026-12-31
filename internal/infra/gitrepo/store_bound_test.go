package gitrepo

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// TestLoadManifestRefusesABlankPath checks the guard of the manifest port
// of the migrations, the one use case that keeps no path of its own to
// check: a store bound to a blank path reads nothing and answers
// domain.ErrRepoPathRequired itself. Without the guard the blank path named
// the working directory: an empty one read the db.yaml that happens to be
// there, and one of white space failed further on, as a repository that
// cannot be opened.
func TestLoadManifestRefusesABlankPath(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	manifest := domain.Manifest{Version: domain.ManifestVersion, Name: "here", StreamLayout: domain.StreamLayoutFlat, HistoryMode: domain.HistoryModeAmend}
	rt := newTestRuntime(t)
	if err := rt.NewStore(dir, StoreOptions{Durability: domain.DurabilityRelaxed}).WriteManifest(ctx, manifest); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	for _, blank := range []string{"", " \t"} {
		got, err := rt.NewStore(blank, StoreOptions{}).LoadManifest(ctx)
		if err != domain.ErrRepoPathRequired || !reflect.DeepEqual(got, domain.Manifest{}) {
			t.Fatalf("LoadManifest of a store bound to %q = %+v, %v; want nothing read and domain.ErrRepoPathRequired itself", blank, got, err)
		}
	}
	if got, err := rt.NewStore(dir, StoreOptions{}).LoadManifest(ctx); err != nil || got.Name != "here" {
		t.Fatalf("LoadManifest of the directory itself = %+v, %v", got, err)
	}
}

// TestLoadStreamHeadTellsTheTimestampOfTheHead checks what a put stamps
// later than: with the hash of the head, the store tells the timestamp the
// name of the head's file begins with, which in the append mode is the
// timestamp of the transaction (<unix nanoseconds>_<op>.txpb); the one file
// of an amend-mode stream is named after no timestamp, and a stream without
// head has none, so both answer 0.
func TestLoadStreamHeadTellsTheTimestampOfTheHead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	at := time.Unix(1_700_000_000, 123).UTC()
	last := time.Unix(0, math.MaxInt64).UTC() // the largest timestamp: nineteen digits
	for _, tc := range []struct {
		mode domain.HistoryMode
		at   time.Time
		want int64
	}{
		{domain.HistoryModeAppend, at, at.UnixNano()},
		{domain.HistoryModeAppend, last, math.MaxInt64},
		{domain.HistoryModeAmend, at, 0},
	} {
		repo := t.TempDir()
		store := newTestRuntime(t).NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
		if err := store.Init(ctx); err != nil {
			t.Fatal(err)
		}
		stream := domain.StreamPath(domain.StreamLayoutSharded, "users", "a")
		if hash, stamp, err := store.LoadStreamHead(ctx, stream); hash != "" || stamp != 0 || err != nil {
			t.Fatalf("%s: a repository without main: %q, %d, %v", tc.mode, hash, stamp, err)
		}
		put := doc.NewPutService(repo, doc.PutPorts{Write: store, Canonicalizer: canonicaljson.Canonicalizer{}, Encoder: txv3.Encoder{},
			Clock: fakes.Clock{At: tc.at}, IDs: &fakes.SeqIDs{Format: "01HEAD%020d"}}, domain.StreamLayoutSharded, tc.mode, doc.Options{})
		result, err := put.Put(ctx, "users", "a", []byte(`{"n":1}`))
		if err != nil {
			t.Fatalf("%s: put: %v", tc.mode, err)
		}
		if hash, stamp, err := store.LoadStreamHead(ctx, stream); hash != result.TxHash || stamp != tc.want || err != nil {
			t.Fatalf("%s: LoadStreamHead = %q, %d, %v; want the head %s and the timestamp %d", tc.mode, hash, stamp, err, result.TxHash, tc.want)
		}
		other := domain.StreamPath(domain.StreamLayoutSharded, "users", "b")
		if hash, stamp, err := store.LoadStreamHead(ctx, other); hash != "" || stamp != 0 || err != nil {
			t.Fatalf("%s: a stream without head: %q, %d, %v", tc.mode, hash, stamp, err)
		}
	}
}

// TestHeadTxMissingIsTheDomainsClass checks that the class of a HEAD that
// names no transaction file of its stream is the sentinel of the domain,
// with the text the adapter's own had: a use case and a driver match what
// the readers of this package wrap.
func TestHeadTxMissingIsTheDomainsClass(t *testing.T) {
	t.Parallel()
	err := invalidHead("documents/users/DOC_a", []byte("../elsewhere"))
	if !errors.Is(err, domain.ErrHeadTxMissing) || domain.ErrHeadTxMissing.Error() != "stream tx missing" {
		t.Fatalf("invalidHead = %v; want it to match domain.ErrHeadTxMissing (%q)", err, domain.ErrHeadTxMissing)
	}
	if !errors.Is(errHeadTxNotFound, domain.ErrHeadTxMissing) || !errors.Is(errHeadTxNotFound, domain.ErrDocNotFound) {
		t.Fatalf("errHeadTxNotFound must match the class and domain.ErrDocNotFound")
	}
}
