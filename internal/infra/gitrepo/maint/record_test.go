package maint

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestWriteRecordReportsAFlushThatFailed checks what WriteRecord answers
// when a flush its caller asked for fails, for each of the three moments a
// platform.Persist flushes at: the error names the step and wraps the
// cause. A file or a barrier that could not be flushed leaves the record
// that was there and no temporary file; a directory that could not be
// flushed leaves the new record in place, since the rename came first.
//
// The directory is the case that used to panic: the table that words the
// steps had no entry for it, so a write whose directory flush failed
// indexed past its end instead of returning the error.
func TestWriteRecordReportsAFlushThatFailed(t *testing.T) {
	t.Parallel()
	failed := errors.New("device flush failed")
	fail := func(string) error { return failed }
	old := domain.MaintenanceRecord{Version: 1, Status: domain.MaintenanceOK, StartedAt: time.Unix(1, 0), FinishedAt: time.Unix(2, 0)}
	next := domain.MaintenanceRecord{Version: 1, Status: domain.MaintenanceFailed, StartedAt: time.Unix(3, 0), FinishedAt: time.Unix(4, 0)}
	for _, tc := range []struct {
		name    string
		persist platform.Persist
		text    string
		want    domain.MaintenanceRecord // what the git directory holds afterwards
	}{
		{"the file", platform.Persist{File: func(*os.File) error { return failed }}, "sync ledgerdb-maintenance.json: device flush failed", old},
		{"the barrier", platform.Persist{Barrier: fail}, "sync ledgerdb-maintenance.json: device flush failed", old},
		{"the directory", platform.Persist{Dir: fail}, "sync directory of ledgerdb-maintenance.json: device flush failed", next},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gitDir := t.TempDir()
			if err := WriteRecord(gitDir, old, platform.Persist{}); err != nil {
				t.Fatalf("the first record: %v", err)
			}
			err := WriteRecord(gitDir, next, tc.persist)
			if !errors.Is(err, failed) || err.Error() != tc.text {
				t.Fatalf("WriteRecord whose flush of %s failed: %v; want %q wrapping the cause", tc.name, err, tc.text)
			}
			got, ok, err := ReadRecord(gitDir)
			if err != nil || !ok || got.Status != tc.want.Status || !got.StartedAt.Equal(tc.want.StartedAt) {
				t.Fatalf("the record afterwards = %+v, %v, %v; want the one of status %q", got, ok, err, tc.want.Status)
			}
			entries, err := os.ReadDir(gitDir)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, entry := range entries {
				names = append(names, entry.Name())
			}
			gittest.EqualStrings(t, "the git directory afterwards", names, []string{domain.MaintenanceRecordFile})
		})
	}
}

// TestWriteRecordWordsEveryStep pins that the table WriteRecord words a
// failed step with covers every step of platform.WriteFileAtomic, the last
// one, the flush of the directory, included: an index past the table is a
// panic in the write that was about to report a failure.
func TestWriteRecordWordsEveryStep(t *testing.T) {
	t.Parallel()
	if got, want := len(recordWriteTexts), int(platform.WriteDir)+1; got != want {
		t.Fatalf("recordWriteTexts words %d steps, want the %d of platform.WriteFileAtomic", got, want)
	}
	for step, text := range recordWriteTexts {
		if text == "" {
			t.Errorf("step %d of the write has no words", step)
		}
	}
}
