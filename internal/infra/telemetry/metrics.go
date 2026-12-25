package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics exposes the Prometheus collectors used by the `ledgerdb index watch`
// command and implements indexapp.Observer so the SyncService can drive them
// with per-tx events.
//
// Metrics is opt-in: it is constructed only when --metrics-addr is provided
// on the watch command. Its collectors are registered against an isolated
// Registry so it never touches Prometheus' global default registry — this
// keeps the CLI well behaved when embedded or invoked repeatedly in tests.
//
// Concurrency: safe for concurrent use. The collectors guard themselves; mu
// guards caughtUpAt, which OnSyncSuccess writes on the sync loop while a
// scrape reads it through lagSeconds.
type Metrics struct {
	registry *prometheus.Registry // this Metrics' own, never the default one

	txApplied        *prometheus.CounterVec // ledgerdb_tx_applied_total{collection}
	syncErrors       *prometheus.CounterVec // ledgerdb_sync_errors_total{collection,reason}
	replicationLag   prometheus.GaugeFunc   // ledgerdb_replication_lag_seconds, computed per scrape
	lastSuccess      prometheus.Gauge       // ledgerdb_index_last_success_timestamp_seconds
	uniqueViolations prometheus.Gauge       // ledgerdb_index_unique_violations
	syncDuration     prometheus.Histogram   // ledgerdb_index_sync_duration_seconds
	casRetriesTotal  prometheus.Counter     // ledgerdb_cas_retries_observed_total: deprecated, always 0

	clock func() time.Time // time.Now, or a manual clock in tests
	mu    sync.Mutex       // guards caughtUpAt
	// caughtUpAt is when the index last caught up with the head it observed:
	// the end of the last successful sync, or the creation of Metrics before
	// the first one.
	caughtUpAt time.Time
}

// syncDurationBuckets returns the upper bounds, in seconds, of the buckets
// of ledgerdb_index_sync_duration_seconds: Prometheus' default buckets (5 ms
// to 10 s) followed by longer ones. An initial sync or a catch-up after
// downtime takes minutes, and with the default buckets every sync over 10 s
// fell into +Inf, so an alert on slow syncs could never fire.
//
// Guarantees: a new slice on every call. The histogram keeps the slice it
// is given, so each Metrics owns its bounds and no package-level slice can
// change under a histogram. Dashboards and alerts are written against these
// bounds, and the characterization tests pin them.
//
// Time: O(1) | Space: O(1), sixteen bounds.
func syncDurationBuckets() []float64 {
	return []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}
}

// NewMetrics returns a Metrics instance with its collectors registered against
// a private Registry. Construction does not bind any sockets; call
// (*Metrics).Server to obtain an HTTP server.
//
// Concurrency: safe from any goroutine; every call builds its own registry.
//
// Time: O(1) | Space: O(1).
func NewMetrics() *Metrics {
	return newMetrics(time.Now)
}

// newMetrics builds a Metrics that reads the time from clock: its seven
// collectors, with their names, help texts, types, labels and buckets,
// registered in a registry of its own. The replication lag counts from this
// call until the first successful sync.
//
// Requires: clock may be called from the sync loop and a scrape at once
// (time.Now may).
// Guarantees: what dashboards and alerts are written against stays as it
// is; the characterization tests pin the full text of a scrape.
// Concurrency: safe from any goroutine.
// Why the clock is a parameter: tests drive a manual clock, so the lag and
// the timestamps can be pinned exactly; NewMetrics passes time.Now.
//
// Time: O(1) | Space: O(1).
func newMetrics(clock func() time.Time) *Metrics {
	registry := prometheus.NewRegistry()
	metrics := &Metrics{
		registry: registry,
		clock:    clock,
		txApplied: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ledgerdb_tx_applied_total",
				Help: "Total transactions applied to the SQLite index by ledgerdb index watch.",
			},
			[]string{"collection"},
		),
		syncErrors: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "ledgerdb_sync_errors_total",
				Help: "Total errors encountered while syncing the index, labelled by collection and reason.",
			},
			[]string{"collection", "reason"},
		),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ledgerdb_index_last_success_timestamp_seconds",
			Help: "Unix time of the last successful index sync. Zero until the first success.",
		}),
		uniqueViolations: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ledgerdb_index_unique_violations",
			Help: "Duplicate keys recorded for unique index specs (table ledger_index_violations) after the last successful sync.",
		}),
		syncDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ledgerdb_index_sync_duration_seconds",
			Help:    "Wall time spent in a single index sync iteration.",
			Buckets: syncDurationBuckets(),
		}),
		casRetriesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ledgerdb_cas_retries_observed_total",
			Help: "Deprecated: always 0, and removed in v0.5.0. index watch writes nothing, so it has no CAS retries to observe; a writer whose attempts run out exits 4 with retryable true.",
		}),
	}
	metrics.caughtUpAt = clock()
	// The lag is computed at scrape time so it keeps growing while syncs fail
	// or hang, which is exactly when an alert on it must fire.
	metrics.replicationLag = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "ledgerdb_replication_lag_seconds",
		Help: "Seconds since the index last caught up with the head it observed (end of the last successful sync; process start before the first). Grows while syncs fail.",
	}, metrics.lagSeconds)
	registry.MustRegister(
		metrics.txApplied,
		metrics.syncErrors,
		metrics.replicationLag,
		metrics.lastSuccess,
		metrics.uniqueViolations,
		metrics.syncDuration,
		metrics.casRetriesTotal,
	)
	return metrics
}

// Registry exposes the underlying Prometheus registry for tests and advanced
// embedding scenarios: it is the one registry this Metrics' collectors live
// in.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// OnTxApplied increments ledgerdb_tx_applied_total for the tx's collection,
// "unknown" when the event has none, so that every series stays queryable.
//
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1), plus one series the first time a collection is
// seen.
func (m *Metrics) OnTxApplied(event indexapp.TxEvent) {
	collection := event.Collection
	if collection == "" {
		collection = "unknown"
	}
	m.txApplied.WithLabelValues(collection).Inc()
}

// OnSyncError increments ledgerdb_sync_errors_total. Empty collection or
// reason values are normalized to non-empty placeholders ("_" and
// "unknown") so the metric is always queryable.
//
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1), plus one series the first time a pair of
// collection and reason is seen.
func (m *Metrics) OnSyncError(collection, reason string) {
	if collection == "" {
		collection = "_"
	}
	if reason == "" {
		reason = "unknown"
	}
	m.syncErrors.WithLabelValues(collection, reason).Inc()
}

// OnSyncDuration observes a sync iteration's wall time, in seconds; a bucket
// bound is inclusive.
//
// Concurrency: safe from any goroutine.
func (m *Metrics) OnSyncDuration(seconds float64) {
	m.syncDuration.Observe(seconds)
}

// OnSyncSuccess records that the index caught up with the head it observed:
// it resets ledgerdb_replication_lag_seconds and updates the last-success
// timestamp and the unique violation gauge.
//
// Concurrency: safe from any goroutine; it takes mu to move caughtUpAt.
func (m *Metrics) OnSyncSuccess(result indexapp.SyncResult) {
	now := m.clock()
	m.mu.Lock()
	m.caughtUpAt = now
	m.mu.Unlock()
	m.lastSuccess.Set(float64(now.UnixNano()) / float64(time.Second))
	m.uniqueViolations.Set(float64(result.UniqueViolations))
}

// lagSeconds is the value of ledgerdb_replication_lag_seconds at a scrape:
// the seconds from caughtUpAt to the clock's time now.
//
// Guarantees: never negative. A wall clock that steps back behind the last
// catch-up (NTP) reports 0, and the lag grows again once the clock passes
// that instant.
// Concurrency: called on the scrape's goroutine; it takes mu to read
// caughtUpAt.
func (m *Metrics) lagSeconds() float64 {
	m.mu.Lock()
	caughtUpAt := m.caughtUpAt
	m.mu.Unlock()
	lag := m.clock().Sub(caughtUpAt).Seconds()
	if lag < 0 {
		return 0
	}
	return lag
}

// ServerConfig configures how Metrics.Server binds.
type ServerConfig struct {
	// Addr is the host:port to bind. The literal "auto" resolves to
	// 127.0.0.1:9090 as a convenience for users who do not care about the
	// exact port.
	Addr string
	// AllowPublic must be true to bind to a non-loopback address. By default
	// the metrics endpoint refuses to bind on 0.0.0.0 or any non-loopback
	// host to follow the loopback-only-by-default posture of LedgerDB v0.2.x.
	AllowPublic bool
}

// ErrPublicBindRefused is returned when ServerConfig.Addr resolves to a
// non-loopback host and AllowPublic was not set. The CLI prints its text as
// it is.
var ErrPublicBindRefused = errors.New("metrics endpoint refusing to bind on non-loopback host; pass --metrics-allow-public to override")

// Server returns an *http.Server pre-configured to serve /metrics. The
// listener is not started here, so the caller can integrate it with their
// context lifecycle: the caller starts it (ListenAndServe, or Serve on a
// listener of their own: pass srv.Addr to net.Listen("tcp", srv.Addr)) and
// stops it with Shutdown. RunServer does both.
//
// Guarantees: the only route is the exact path /metrics, for any method,
// and the only timeout a 5 s read-header timeout. srv.Addr is cfg.Addr
// trimmed, with "auto" (any case) replaced by 127.0.0.1:9090. Without
// AllowPublic the host must be "localhost" (any case) or a loopback IP;
// AllowPublic skips the check altogether, and the port is never checked
// here (binding fails later). The first call registers promhttp's own error
// counter in the registry; later calls reuse it.
// Errors: "metrics addr is empty"; ErrPublicBindRefused; "invalid metrics
// addr \"<addr>\": <cause>" (see assertLoopback). Nothing is bound in any
// case.
// Concurrency: safe from any goroutine.
// Why only a read-header timeout: it is the protection against a slow
// client, while a write timeout would cut a slow scrape.
//
// Time: O(n) | Space: O(n), where n is len(cfg.Addr).
func (m *Metrics) Server(cfg ServerConfig) (*http.Server, error) {
	addr := strings.TrimSpace(cfg.Addr)
	if strings.EqualFold(addr, "auto") {
		addr = "127.0.0.1:9090"
	}
	if addr == "" {
		return nil, fmt.Errorf("metrics addr is empty")
	}
	if !cfg.AllowPublic {
		if err := assertLoopback(addr); err != nil {
			return nil, err
		}
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry}))
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}, nil
}

// assertLoopback returns nil only when the host portion of addr is a loopback
// address (127.0.0.0/8 or ::1) or the conventional "localhost".
//
// Errors: "invalid metrics addr \"<addr>\": <cause>", with the
// *net.AddrError of net.SplitHostPort wrapped, for an address without a
// port or with too many colons; ErrPublicBindRefused for any other host,
// an empty one (every interface) included.
// Concurrency: pure; safe from any goroutine.
// Why names are not resolved: the check does no I/O, so a name other than
// "localhost" ("localhost." too) is refused, and --metrics-allow-public is
// the way to bind it.
//
// Time: O(n) | Space: O(n), where n is len(addr).
func assertLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid metrics addr %q: %w", addr, err)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return ErrPublicBindRefused
}

// RunServer binds the endpoint Server describes and serves it until stop is
// called or ctx ends, whichever comes first. It returns the address actually
// bound (a real port when port 0 was asked for) and stop.
//
// Guarantees: when RunServer returns without an error the listener is bound,
// so a scrape can connect at once. stop shuts the server down gracefully,
// giving open scrapes up to 2 s, and returns the error of
// http.Server.Shutdown (nil after a clean shutdown); it may be called again,
// also after ctx already stopped the server. A shutdown is never reported
// through onError.
// Errors: those of Server, with nothing bound; "bind metrics endpoint:
// <cause>" with the error of net.Listen wrapped. onError, when not nil,
// receives the error Serve ends with when it is not http.ErrServerClosed,
// on the serving goroutine.
// Concurrency: stop may be called from any goroutine, any number of times.
// Serve runs on a goroutine of its own, which ends when Serve returns: after
// a shutdown, or on a failure of its own. A shutdown comes from stop, or
// from the end of ctx, when context.AfterFunc runs one on another goroutine
// that ends within the 2 s timeout. stop unregisters that trigger, so once
// stop has returned nothing is left waiting on ctx.
// Why stop does not wait for a shutdown that ctx already started: both wait
// for the same listener and connections, and the earlier one polls for idle
// connections at longer intervals, so waiting for it could only make stop
// return later than it always has.
//
// Time: O(1) | Space: O(1), besides what the server and its connections
// hold.
func (m *Metrics) RunServer(ctx context.Context, cfg ServerConfig, onError func(error)) (string, func() error, error) {
	srv, err := m.Server(cfg)
	if err != nil {
		return "", nil, err
	}
	listener, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return "", nil, fmt.Errorf("bind metrics endpoint: %w", err)
	}
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) && onError != nil {
			onError(err)
		}
	}()
	shutdown := func() error {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
	unwatch := context.AfterFunc(ctx, func() { _ = shutdown() })
	stop := func() error {
		unwatch()
		return shutdown()
	}
	return listener.Addr().String(), stop, nil
}
