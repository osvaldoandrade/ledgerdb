package objstore

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestBatchPublishReportsAnExternalObjectItCannotFlush fails the flushes a
// batch issues for an object another program wrote (the commit git
// commit-tree signs, tracked with TrackExternal): the writeout of the loose
// object, then that of its directory, then that of objects/. Publish names
// the step and wraps the cause each time, and the object stays tracked: the
// publish that follows, once the device answers, flushes it. A signed write
// would otherwise be acknowledged while its commit, which no pack of the
// batch holds, could still be lost with the power.
func TestBatchPublishReportsAnExternalObjectItCannotFlush(t *testing.T) {
	t.Parallel()
	failed := errors.New("injected flush failure")
	signed := plumbing.NewHash(strings.Repeat("ab", 20))
	for _, step := range []struct {
		name string
		arm  func(ops *Ops) // makes one flush of ops fail
		text string         // how the error of Publish starts
	}{
		{"the object", func(ops *Ops) { ops.External = func(string) error { return failed } }, "sync object " + signed.String() + ": "},
		{"the directory of the object", func(ops *Ops) {
			ops.Dir = func(dir string) error {
				if filepath.Base(dir) == "ab" {
					return failed
				}
				return nil
			}
		}, "sync object directory: "},
		{"the objects directory", func(ops *Ops) {
			ops.Dir = func(dir string) error {
				if filepath.Base(dir) == "objects" {
					return failed
				}
				return nil
			}
		}, "sync object directory: "},
	} {
		t.Run(step.name, func(t *testing.T) {
			t.Parallel()
			batch, _, _ := newTestBatch(t, domain.DurabilityFull)
			counter := &gittest.SyncCounter{}
			batch.Ops = syncOps(counter)
			step.arm(&batch.Ops)
			batch.TrackExternal(signed)
			if err := batch.Publish(); !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), step.text) {
				t.Fatalf("Publish = %v; want %q... wrapping the failed flush", err, step.text)
			}

			batch.Ops = syncOps(counter)
			before := counter.Externals.Load()
			if err := batch.Publish(); err != nil || counter.Externals.Load() != before+1 {
				t.Fatalf("the publish that followed: %v, %d more flushes of the object; want it flushed once more", err, counter.Externals.Load()-before)
			}
			if err := batch.Publish(); err != nil || counter.Externals.Load() != before+1 {
				t.Fatalf("a third publish: %v, %d flushes of an object that is flushed; want none", err, counter.Externals.Load()-before-1)
			}
		})
	}
}
