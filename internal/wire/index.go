package wire

import (
	"context"
	"io"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	queryapp "github.com/osvaldoandrade/ledgerdb/internal/app/query"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/telemetry"
)

// IndexSync implements cli.Index: it opens the sidecar at db, creating it
// and bringing its schema up to date under ctx, with relaxed SQLite
// durability when fast, and returns a constructor of the sync of it from the
// repository of cfg, built as the SDK builds its own (core.Repo), which
// reports to the observer the constructor is given, and the sidecar to
// close.
//
// Errors: those of opening the sidecar (sqliteindex.OpenWithOptions), the
// error of a ctx that ended meanwhile among them, with nothing built and
// nothing left open.
// Why a constructor: index watch makes its observers only once the sidecar
// opened, so that a failure to open it comes first, and a sync is complete
// once built.
//
// Time: see sqliteindex.OpenWithOptions, to open the sidecar. The returned
// function: O(1) | O(1), it only fills a struct.
func (p *Process) IndexSync(ctx context.Context, cfg cli.Config, db string, fast bool) (func(indexapp.Observer) cli.IndexSyncer, io.Closer, error) {
	sidecar, err := sqliteindex.OpenWithOptions(ctx, db, sqliteindex.OpenOptions{Fast: fast})
	if err != nil {
		return nil, nil, err
	}
	repo := p.repo(cfg)
	build := func(observer indexapp.Observer) cli.IndexSyncer {
		return repo.IndexSyncService(sidecar, observer)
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
// Time: see telemetry.Metrics.RunServer.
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
// telemetry.AuditLogger) until ctx ends or the log is closed. onError gets
// the errors of writing the log that Close does not return
// (telemetry.AuditOptions.OnError): without it a flush that failed on a
// tick lost its records and told nobody.
//
// Guarantees: on an error nothing is open and the observer is nil, never a
// typed nil.
// Errors: those of telemetry.NewAuditLogger.
// Concurrency: the flusher is a goroutine of the logger; Close stops it and
// waits for it. onError is called from the flusher and from the goroutine
// of a sync, possibly both at once.
// Why the interval goes to Start only: the flusher takes its interval from
// Start; telemetry.AuditOptions.FlushInterval is accepted and ignored, so it
// stays unset.
//
// Time: O(1) | Space: O(1) to open the log (one file, the logger's buffer);
// see telemetry.AuditLogger.Start for its flusher.
func (*Process) OpenAuditLog(ctx context.Context, path string, stdout io.Writer, flush time.Duration, onError func(error)) (indexapp.Observer, io.Closer, error) {
	audit, err := telemetry.NewAuditLogger(telemetry.AuditOptions{Path: path, Stdout: stdout, OnError: onError})
	if err != nil {
		return nil, nil, err
	}
	audit.Start(ctx, flush)
	return audit, audit, nil
}

// ExplainService implements cli.Index: `query explain`, which asks the
// sidecar adapter (sqliteindex.Sidecar) for the plan of a query on the
// sidecar the command names, on a query-only connection that creates and
// writes nothing.
func (*Process) ExplainService() cli.QueryExplainer {
	return queryapp.NewExplainService(sqliteindex.Sidecar{})
}
