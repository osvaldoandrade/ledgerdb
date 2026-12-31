package ledgerdbsdk

import (
	"context"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
)

// TestAZeroClientAnswersWithTheseErrors pins what a Client that New did not
// make, the zero value, answers where it answers at all: OpenIndex with the
// sidecar adapter's error for a path that is required, Maintain and Doctor
// with the domain's for a repository path that is required, each itself and
// with a result that holds nothing; the calls of the sidecar with
// ErrIndexNotOpen; a watch with the refusal of its interval. The calls of
// the repository (the documents, the sync, Close) have no store to work on
// and are not called here.
//
// A program can hold such a Client: the type is exported, and these calls
// have always returned an error on it.
func TestAZeroClientAnswersWithTheseErrors(t *testing.T) {
	ctx := context.Background()
	var client Client

	if err := client.OpenIndex(ctx); err != sqliteindex.ErrPathRequired || err.Error() != "sqlite path required" {
		t.Errorf("OpenIndex = %v; want the sidecar's ErrPathRequired itself, \"sqlite path required\"", err)
	}
	result, err := client.Maintain(ctx, MaintainOptions{})
	if err != domain.ErrRepoPathRequired || err.Error() != "repo path is required" || !reflect.DeepEqual(result, MaintainResult{Steps: []MaintenanceStep{}}) {
		t.Errorf("Maintain = %+v, %v; want a result without a step and the domain's ErrRepoPathRequired itself, \"repo path is required\"", result, err)
	}
	report, err := client.Doctor(ctx)
	if err != domain.ErrRepoPathRequired || !reflect.DeepEqual(report, DoctorReport{}) {
		t.Errorf("Doctor = %+v, %v; want a zero report and the domain's ErrRepoPathRequired itself", report, err)
	}

	if _, err := client.DB(); err != ErrIndexNotOpen {
		t.Errorf("DB = %v; want ErrIndexNotOpen", err)
	}
	if _, err := client.GetIndexed(ctx, "users", "u1"); err != ErrIndexNotOpen {
		t.Errorf("GetIndexed = %v; want ErrIndexNotOpen", err)
	}
	if _, _, err := client.QueryPaginated(ctx, "SELECT 1 ORDER BY 1", nil, "", 1); err != ErrIndexNotOpen {
		t.Errorf("QueryPaginated = %v; want ErrIndexNotOpen", err)
	}
	if _, err := client.SyncIndex(ctx); err != ErrIndexNotOpen {
		t.Errorf("SyncIndex = %v; want ErrIndexNotOpen", err)
	}
	if err := client.StartIndexWatch(ctx); err == nil || err.Error() != "index watch interval must be > 0" {
		t.Errorf("StartIndexWatch = %v; want the refusal of an interval of zero", err)
	}
	if err := client.StopIndexWatch(); err != nil || client.RepoPath() != "" || client.WatchResults() != nil {
		t.Errorf("StopIndexWatch = %v, RepoPath %q; want nil, no path and no watch", err, client.RepoPath())
	}
}
