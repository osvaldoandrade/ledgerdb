package wire

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/cli"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqliteindex"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/telemetry"
)

// IndexSync implements cli.Index: it opens the sidecar at db, creating it
// and bringing its schema up to date under ctx, with relaxed SQLite
// durability when fast and with the clock of the process, by which it
// stamps the duplicate keys a sync finds, and returns it with the
// constructor of its syncs from the repository of cfg, built as the SDK
// builds its own (core.Repo), each reporting to the observer the
// constructor is given.
//
// Errors: those of opening the sidecar (sqliteindex.OpenWithOptions), the
// error of a ctx that ended meanwhile among them, with nothing built and
// nothing left open.
//
// Time: see sqliteindex.OpenWithOptions, to open the sidecar. The
// constructor: O(1) | O(1), it only fills a struct.
func (p *Process) IndexSync(ctx context.Context, cfg cli.Config, db string, fast bool) (cli.Sidecar, error) {
	sidecar, err := sqliteindex.OpenWithOptions(ctx, db, sqliteindex.OpenOptions{Fast: fast, Clock: p.Core.Codecs.Clock})
	if err != nil {
		return cli.Sidecar{}, err
	}
	repo := p.repo(cfg)
	return cli.Sidecar{
		New:    func(observer indexapp.Observer) cli.IndexSyncer { return repo.IndexSyncService(sidecar, observer) },
		Closer: sidecar,
	}, nil
}

// ServeMetrics implements cli.Index: it makes the Prometheus metrics of the
// index sync and serves them (see telemetry.Metrics.RunServer), until the
// server is stopped or ctx ends.
//
// Guarantees: on an error nothing is bound and the observer is nil, never a
// typed nil.
// Errors: those of RunServer.
// Concurrency: the server runs on a goroutine of the metrics adapter, which
// Stop or the end of ctx shuts down (see RunServer).
//
// Time: see telemetry.Metrics.RunServer.
func (*Process) ServeMetrics(ctx context.Context, addr string, allowPublic bool, onError func(error)) (cli.MetricsServer, error) {
	metrics := telemetry.NewMetrics()
	bound, stop, err := metrics.RunServer(ctx, telemetry.ServerConfig{Addr: addr, AllowPublic: allowPublic}, onError)
	if err != nil {
		return cli.MetricsServer{}, err
	}
	return cli.MetricsServer{Observer: metrics, Addr: bound, Stop: stop}, nil
}

// OpenAuditLog implements cli.Index: it opens the audit log of the index
// sync at opts.Path and starts its flusher, which flushes every opts.Flush
// (see telemetry.AuditLogger) until ctx ends or the log is closed.
// opts.OnError gets the errors of writing the log that Close does not
// return (telemetry.AuditOptions.OnError): without it a flush that failed
// on a tick lost its records and told nobody.
//
// Guarantees: on an error nothing is open and the observer is nil, never a
// typed nil.
// Errors: those of telemetry.NewAuditLogger.
// Concurrency: the flusher is a goroutine of the logger; Close stops it and
// waits for it. opts.OnError is called from the flusher and from the
// goroutine of a sync, possibly both at once.
// Why the interval goes to Start only: the flusher takes its interval from
// Start; telemetry.AuditOptions.FlushInterval is accepted and ignored, so it
// stays unset.
//
// Time: O(1) | Space: O(1) to open the log (one file, the logger's buffer);
// see telemetry.AuditLogger.Start for its flusher.
func (*Process) OpenAuditLog(ctx context.Context, opts cli.AuditLogOptions) (cli.AuditLog, error) {
	audit, err := telemetry.NewAuditLogger(telemetry.AuditOptions{Path: opts.Path, Stdout: opts.Stdout, OnError: opts.OnError})
	if err != nil {
		return cli.AuditLog{}, err
	}
	audit.Start(ctx, opts.Flush)
	return cli.AuditLog{Observer: audit, Closer: audit}, nil
}

// QueryExplainer implements cli.Index: the sidecar adapter itself
// (sqliteindex.Sidecar), which `query explain` asks for the plan of a query
// on the sidecar the command names, on a query-only connection that creates
// and writes nothing.
func (*Process) QueryExplainer() cli.QueryExplainer {
	return sqliteindex.Sidecar{}
}

// Sleeper implements cli.Index: the timer of the process (chain.Timer),
// through which `index watch` waits between two syncs and draws the jitter
// of its waits, as the sync with origin waits between two passes
// (core.Repo.RemoteService).
func (*Process) Sleeper() chain.Sleeper {
	return chain.Timer{}
}
