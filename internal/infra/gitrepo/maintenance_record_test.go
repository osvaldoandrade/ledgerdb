package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestMaintenanceRecordHonoursItsContext checks that the record is neither
// read nor written with a context that has ended: both fail with the
// context's error itself, and no record appears. A maintenance run records
// how it ended with a context that is not canceled, so an interrupted run is
// still recorded.
func TestMaintenanceRecordHonoursItsContext(t *testing.T) {
	t.Parallel()
	repoDir := gittest.NewBareRepo(t)
	m := testRuntime.NewMaintainer(repoDir)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.WriteRecord(ctx, domain.MaintenanceRecord{Version: 1, Status: domain.MaintenanceOK}); err != context.Canceled {
		t.Fatalf("WriteRecord with a canceled context = %v, want context.Canceled itself", err)
	}
	if _, err := os.Stat(filepath.Join(repoDir, domain.MaintenanceRecordFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a canceled WriteRecord left a record: %v", err)
	}
	if err := m.WriteRecord(context.Background(), domain.MaintenanceRecord{Version: 1, Status: domain.MaintenanceOK}); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	if record, ok, err := m.ReadRecord(ctx); err != context.Canceled || ok || record.Version != 0 {
		t.Fatalf("ReadRecord with a canceled context = %+v, %v, %v; want no record and context.Canceled itself", record, ok, err)
	}
	if _, ok, err := m.ReadRecord(context.WithoutCancel(ctx)); err != nil || !ok {
		t.Fatalf("ReadRecord with the context a run records with = %v, %v; want the record", ok, err)
	}
}
