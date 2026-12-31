package cli

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// Tests of the idle maintenance of serve (serve_maintenance.go) on fake
// families; cmd_serve_test.go has its schedule.

// panickingMaintenance is the Resident and the Maintenance of a serve whose
// idle maintenance is always due and whose first run panics; the runs after
// it succeed. It tells the test of every run that began.
//
// Invariants: the embedded families are nil, so anything else panics.
type panickingMaintenance struct {
	Resident    // nil: only ObjectStats is called
	Maintenance // nil: only RunService is called

	runs chan int // the number of each run, as it begins
	ran  int
}

// ObjectStats reports more pending objects with every count, so that a run
// is due in every idle period outside a backoff.
func (m *panickingMaintenance) ObjectStats(context.Context, Config) (domain.ObjectStats, error) {
	return domain.ObjectStats{PendingObjects: int64(1000 * (m.ran + 1))}, nil
}

// RunService returns m as the use case of the maintenance run.
func (m *panickingMaintenance) RunService(Config) MaintenanceRunner { return m }

// Run panics the first time and succeeds afterwards.
func (m *panickingMaintenance) Run(context.Context, maintenanceapp.RunOptions) (maintenanceapp.RunResult, error) {
	m.ran++
	m.runs <- m.ran
	if m.ran == 1 {
		panic("the repack exploded")
	}
	return maintenanceapp.RunResult{}, nil
}

// TestServeSurvivesAPanicOfItsIdleMaintenance checks what a panic of the
// idle maintenance does to serve: it is logged as an error with its value
// and its stack, it counts for the due policy as a run that failed, so the
// next idle periods wait out its backoff, and the loop goes on: the request
// after it is answered. Before, the panic ended the process.
func TestServeSurvivesAPanicOfItsIdleMaintenance(t *testing.T) {
	now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	srv := shutdownServer(t)
	logs := &serveLogBuffer{}
	srv.log = slog.New(slog.NewTextHandler(logs, nil))
	idle := &panickingMaintenance{runs: make(chan int, 4)}
	srv.deps.Resident, srv.deps.Maintenance = idle, idle
	srv.due = maintenanceapp.DuePolicy{Enabled: true, Threshold: 100, Clock: serveTestClock(func() time.Time { return now })}
	srv.idle = time.Millisecond

	reader, writer := io.Pipe()
	defer func() { _ = writer.Close() }()
	out := newShutdownOut()
	done := make(chan error, 1)
	go func() { done <- srv.run(context.Background(), reader, out, nil) }()

	if n := testutil.Receive(t, "the idle maintenance to run", idle.runs); n != 1 {
		t.Fatalf("run %d came first", n)
	}
	// The loop is still there: it answers a request sent after the panic.
	if _, err := io.WriteString(writer, shutdownGet("1")+"\n"); err != nil {
		t.Fatal(err)
	}
	testutil.Receive(t, "the answer to a request after the panic", out.wrote)
	if responses := passedResponses(t, out.String()); len(responses) != 1 || responses[0].ExitCode != 0 {
		t.Fatalf("after a panic of the idle maintenance serve answered %s; want the request answered", out.String())
	}
	_ = writer.Close()
	if err := testutil.Receive(t, "serve to end", done); err != nil {
		t.Fatalf("serve returned %v, want nil", err)
	}

	text := logs.String()
	for _, want := range []string{
		`level=ERROR msg="serve: auto-maintenance panicked" repo=`,
		` panic="the repack exploded" stack=`,
		` retry_in=1m0s`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the log lacks %s:\n%s", want, text)
		}
	}
	if srv.due.Failures != 1 || !srv.due.NotBefore.Equal(now.Add(maintenanceapp.DueMinBackoff)) {
		t.Errorf("after the panic the policy holds %d failure(s) and waits until %v; want one failure and its backoff", srv.due.Failures, srv.due.NotBefore)
	}
	if idle.ran != 1 {
		t.Errorf("the idle maintenance ran %d time(s) inside the backoff of the panic, want once", idle.ran)
	}
}
