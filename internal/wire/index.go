package wire

import (
	"context"
	"io"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/telemetry"
	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// IndexSync implements cli.Index: it opens the sidecar at db and returns a
// constructor of the sync of it from the repository of cfg, which also
// materializes the index specs of the collections and reports to the
// observer the constructor is given, and the sidecar to close. Opening a
// sidecar has no context to consult.
//
// Errors: those of opening the sidecar (core.OpenSidecar), with nothing
// built.
// Why a constructor: index watch makes its observers only once the sidecar
// opened, so that a failure to open it comes first, and a sync is complete
// once built.
//
// Time: O(1) | Space: O(1) for an up-to-date sidecar; a migration of its
// schema costs what sqliteindex documents.
func (p *Process) IndexSync(_ context.Context, cfg cli.Config, db string, fast bool) (func(indexapp.Observer) *indexapp.SyncService, io.Closer, error) {
	sidecar, err := core.OpenSidecar(db, fast)
	if err != nil {
		return nil, nil, err
	}
	repo := p.repo(cfg)
	build := func(observer indexapp.Observer) *indexapp.SyncService {
		return repo.IndexSyncService(sidecar, indexapp.Options{Observer: observer, IndexSpecs: repo.Store})
	}
	return build, sidecar, nil
}

// ServeMetrics implements cli.Index: it makes the Prometheus metrics of the
// index sync and serves them (see telemetry.Metrics.RunServer), until stop
// is called or ctx ends.
//
// Guarantees: on an error nothing is bound and the observer is nil, never a
// typed nil.
// Errors: those of RunServer.
// Concurrency: the server runs on a goroutine of the metrics adapter, which
// stop or the end of ctx shuts down (see RunServer).
//
// Time: O(1) | Space: O(1).
func (*Process) ServeMetrics(ctx context.Context, addr string, allowPublic bool, onError func(error)) (indexapp.Observer, string, func() error, error) {
	metrics := telemetry.NewMetrics()
	bound, stop, err := metrics.RunServer(ctx, telemetry.ServerConfig{Addr: addr, AllowPublic: allowPublic}, onError)
	if err != nil {
		return nil, "", nil, err
	}
	return metrics, bound, stop, nil
}

// OpenAuditLog implements cli.Index: it opens the audit log of the index
// sync at path and starts its flusher, which flushes every flush (see
// telemetry.AuditLogger) until ctx ends or the log is closed.
//
// Guarantees: on an error nothing is open and the observer is nil, never a
// typed nil.
// Errors: those of telemetry.NewAuditLogger.
// Concurrency: the flusher is a goroutine of the logger; Close stops it and
// waits for it.
// Why the interval goes to Start only: the flusher takes its interval from
// Start; telemetry.AuditOptions.FlushInterval is accepted and ignored, so it
// stays unset.
//
// Time: O(1) | Space: O(1), the logger's buffer.
func (*Process) OpenAuditLog(ctx context.Context, path string, stdout io.Writer, flush time.Duration) (indexapp.Observer, io.Closer, error) {
	audit, err := telemetry.NewAuditLogger(telemetry.AuditOptions{Path: path, Stdout: stdout})
	if err != nil {
		return nil, nil, err
	}
	audit.Start(ctx, flush)
	return audit, audit, nil
}

// ExplainQueryPlan implements cli.Index: the plan of query on the sidecar at
// db, from the sidecar adapter (sqliteindex.ExplainQueryPlan), as the rows
// the CLI prints.
//
// Errors: the adapter's, as they are: domain.ErrInvalidSQL, wrapped, for SQL
// the sidecar cannot run.
//
// Time: O(s) | Space: O(s), where s is the number of steps of the plan, plus
// the cost of the query.
func (*Process) ExplainQueryPlan(ctx context.Context, db, query string) ([]cli.PlanRow, error) {
	rows, err := sqliteindex.ExplainQueryPlan(ctx, db, query)
	if err != nil {
		return nil, err
	}
	plan := make([]cli.PlanRow, len(rows))
	for i, row := range rows {
		plan[i] = cli.PlanRow(row)
	}
	return plan, nil
}
