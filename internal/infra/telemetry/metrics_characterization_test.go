package telemetry

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/prometheus/client_golang/prometheus"
)

// Characterization tests of the Prometheus metrics and of the HTTP server
// that exposes them (metrics.go). They pin what a scrape returns and how the
// endpoint binds today, so that a refactor of this adapter cannot change
// what an operator's Prometheus and dashboards receive.

// charScrape returns the body and the headers of GET /metrics, served by the
// handler of Metrics.Server without opening a socket. It fails the test
// when the server cannot be built or the scrape does not answer 200.
//
// Time: O(s) | Space: O(s), where s is the size of the scrape.
func charScrape(t *testing.T, metrics *Metrics) (string, http.Header) {
	t.Helper()
	srv, err := metrics.Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	return rec.Body.String(), rec.Header()
}

// charEqualText fails with the first line that differs, which reads better
// than two long texts side by side.
//
// Time: O(g + w) | Space: O(g + w), where g and w are the lengths of got and
// want; equal texts cost one comparison and no allocation.
func charEqualText(t *testing.T, what, got, want string) {
	t.Helper()
	if got == want {
		return
	}
	gotLines, wantLines := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(gotLines) || i < len(wantLines); i++ {
		var g, w string
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if g != w {
			t.Fatalf("%s differs at line %d:\n got: %q\nwant: %q\n\nfull text:\n%s", what, i+1, g, w, got)
		}
	}
	t.Fatalf("%s differs:\n%s", what, got)
}

// charFreshScrape is the full text of a scrape of a Metrics that no observer
// call has reached yet.
const charFreshScrape = `# HELP ledgerdb_cas_retries_observed_total Deprecated: always 0, and removed in v0.5.0. index watch writes nothing, so it has no CAS retries to observe; a writer whose attempts run out exits 4 with retryable true.
# TYPE ledgerdb_cas_retries_observed_total counter
ledgerdb_cas_retries_observed_total 0
# HELP ledgerdb_index_last_success_timestamp_seconds Unix time of the last successful index sync. Zero until the first success.
# TYPE ledgerdb_index_last_success_timestamp_seconds gauge
ledgerdb_index_last_success_timestamp_seconds 0
# HELP ledgerdb_index_sync_duration_seconds Wall time spent in a single index sync iteration.
# TYPE ledgerdb_index_sync_duration_seconds histogram
ledgerdb_index_sync_duration_seconds_bucket{le="0.005"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="0.01"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="0.025"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="0.05"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="0.1"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="0.25"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="0.5"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="1"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="2.5"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="5"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="10"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="30"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="60"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="120"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="300"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="600"} 0
ledgerdb_index_sync_duration_seconds_bucket{le="+Inf"} 0
ledgerdb_index_sync_duration_seconds_sum 0
ledgerdb_index_sync_duration_seconds_count 0
# HELP ledgerdb_index_unique_violations Duplicate keys recorded for unique index specs (table ledger_index_violations) after the last successful sync.
# TYPE ledgerdb_index_unique_violations gauge
ledgerdb_index_unique_violations 0
# HELP ledgerdb_replication_lag_seconds Seconds since the index last caught up with the head it observed (end of the last successful sync; process start before the first). Grows while syncs fail.
# TYPE ledgerdb_replication_lag_seconds gauge
ledgerdb_replication_lag_seconds 0
# HELP promhttp_metric_handler_errors_total Total number of internal errors encountered by the promhttp metric handler.
# TYPE promhttp_metric_handler_errors_total counter
promhttp_metric_handler_errors_total{cause="encoding"} 0
promhttp_metric_handler_errors_total{cause="gathering"} 0
`

// charBusyScrape is the full text of a scrape of charBusyMetrics.
const charBusyScrape = `# HELP ledgerdb_cas_retries_observed_total Deprecated: always 0, and removed in v0.5.0. index watch writes nothing, so it has no CAS retries to observe; a writer whose attempts run out exits 4 with retryable true.
# TYPE ledgerdb_cas_retries_observed_total counter
ledgerdb_cas_retries_observed_total 0
# HELP ledgerdb_index_last_success_timestamp_seconds Unix time of the last successful index sync. Zero until the first success.
# TYPE ledgerdb_index_last_success_timestamp_seconds gauge
ledgerdb_index_last_success_timestamp_seconds 1.7000000905e+09
# HELP ledgerdb_index_sync_duration_seconds Wall time spent in a single index sync iteration.
# TYPE ledgerdb_index_sync_duration_seconds histogram
ledgerdb_index_sync_duration_seconds_bucket{le="0.005"} 2
ledgerdb_index_sync_duration_seconds_bucket{le="0.01"} 2
ledgerdb_index_sync_duration_seconds_bucket{le="0.025"} 2
ledgerdb_index_sync_duration_seconds_bucket{le="0.05"} 2
ledgerdb_index_sync_duration_seconds_bucket{le="0.1"} 2
ledgerdb_index_sync_duration_seconds_bucket{le="0.25"} 2
ledgerdb_index_sync_duration_seconds_bucket{le="0.5"} 3
ledgerdb_index_sync_duration_seconds_bucket{le="1"} 3
ledgerdb_index_sync_duration_seconds_bucket{le="2.5"} 3
ledgerdb_index_sync_duration_seconds_bucket{le="5"} 3
ledgerdb_index_sync_duration_seconds_bucket{le="10"} 3
ledgerdb_index_sync_duration_seconds_bucket{le="30"} 3
ledgerdb_index_sync_duration_seconds_bucket{le="60"} 4
ledgerdb_index_sync_duration_seconds_bucket{le="120"} 4
ledgerdb_index_sync_duration_seconds_bucket{le="300"} 4
ledgerdb_index_sync_duration_seconds_bucket{le="600"} 4
ledgerdb_index_sync_duration_seconds_bucket{le="+Inf"} 5
ledgerdb_index_sync_duration_seconds_sum 745.429
ledgerdb_index_sync_duration_seconds_count 5
# HELP ledgerdb_index_unique_violations Duplicate keys recorded for unique index specs (table ledger_index_violations) after the last successful sync.
# TYPE ledgerdb_index_unique_violations gauge
ledgerdb_index_unique_violations 2
# HELP ledgerdb_replication_lag_seconds Seconds since the index last caught up with the head it observed (end of the last successful sync; process start before the first). Grows while syncs fail.
# TYPE ledgerdb_replication_lag_seconds gauge
ledgerdb_replication_lag_seconds 12.5
# HELP ledgerdb_sync_errors_total Total errors encountered while syncing the index, labelled by collection and reason.
# TYPE ledgerdb_sync_errors_total counter
ledgerdb_sync_errors_total{collection="_",reason="other"} 2
ledgerdb_sync_errors_total{collection="_",reason="unknown"} 1
ledgerdb_sync_errors_total{collection="users",reason="missing_document"} 1
# HELP ledgerdb_tx_applied_total Total transactions applied to the SQLite index by ledgerdb index watch.
# TYPE ledgerdb_tx_applied_total counter
ledgerdb_tx_applied_total{collection="my docs"} 1
ledgerdb_tx_applied_total{collection="orders"} 1
ledgerdb_tx_applied_total{collection="unknown"} 1
ledgerdb_tx_applied_total{collection="users"} 2
# HELP promhttp_metric_handler_errors_total Total number of internal errors encountered by the promhttp metric handler.
# TYPE promhttp_metric_handler_errors_total counter
promhttp_metric_handler_errors_total{cause="encoding"} 0
promhttp_metric_handler_errors_total{cause="gathering"} 0
`

// charBusyMetrics drives a Metrics through a fixed sequence of observer
// calls on a manual clock; a scrape of it must be charBusyScrape. Each call
// builds a Metrics and a clock of its own.
//
// Time: O(1) | Space: O(1): the sequence is fixed.
func charBusyMetrics() *Metrics {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	metrics := newMetrics(clock.Now)

	metrics.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	metrics.OnTxApplied(indexapp.TxEvent{TxID: "t2", Collection: "users", DocID: "u1", Op: "delete"})
	metrics.OnTxApplied(indexapp.TxEvent{TxID: "t3", Collection: "orders", DocID: "o1", Op: "put"})
	metrics.OnTxApplied(indexapp.TxEvent{TxID: "t4", Collection: "my docs", DocID: "d1", Op: "patch"})
	metrics.OnTxApplied(indexapp.TxEvent{}) // no collection: counted as "unknown"

	metrics.OnSyncError("users", "missing_document")
	metrics.OnSyncError("", "other") // what SyncService.Sync reports
	metrics.OnSyncError("", "other")
	metrics.OnSyncError("", "") // both placeholders

	for _, seconds := range []float64{0.004, 0.005, 0.42, 45, 700} {
		metrics.OnSyncDuration(seconds)
	}

	clock.Advance(90*time.Second + 500*time.Millisecond)
	metrics.OnSyncSuccess(indexapp.SyncResult{UniqueViolations: 2, Commits: 7, TxsApplied: 9})
	clock.Advance(12*time.Second + 500*time.Millisecond)
	return metrics
}

// TestCharMetricsScrapeOfAFreshProcess pins the full text of a scrape before
// any sync ran: metric names, help texts, types, the 16 bucket boundaries, the
// zero values, and the fact that the two labelled counters have no series
// yet. Dashboards and alerts are written against these names and buckets; a
// refactor that rebuilds the collectors in another package could rename one,
// drop a bucket or register them in another registry without failing any
// other test.
func TestCharMetricsScrapeOfAFreshProcess(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	body, header := charScrape(t, newMetrics(clock.Now))
	charEqualText(t, "scrape of a fresh registry", body, charFreshScrape)

	// The exposition format is Prometheus text 0.0.4. Only the prefix is
	// pinned here: the escaping parameter after it follows the Accept
	// header, and the differential tests pin it for each.
	if got := header.Get("Content-Type"); !strings.HasPrefix(got, "text/plain; version=0.0.4; charset=utf-8") {
		t.Fatalf("Content-Type = %q, want Prometheus text format 0.0.4", got)
	}
}

// TestCharMetricsScrapeAfterObserverCalls pins the full text of a scrape
// after a fixed sequence of observer calls: the label names (collection,
// reason), the placeholders for empty label values ("unknown" for a tx
// without collection; "_" and "unknown" for an error without collection or
// reason), which bucket each duration falls in (a bound is inclusive), and
// the three values derived from the clock. The clock is injected, so nothing
// is normalised. A refactor could change a placeholder, a label or the unit
// of the timestamp without any other test noticing.
func TestCharMetricsScrapeAfterObserverCalls(t *testing.T) {
	metrics := charBusyMetrics()
	body, _ := charScrape(t, metrics)
	charEqualText(t, "scrape after observer calls", body, charBusyScrape)

	// Scraping changes nothing, and a second handler on the same Metrics
	// serves the same registry.
	again, _ := charScrape(t, metrics)
	charEqualText(t, "second scrape", again, charBusyScrape)
}

// TestCharMetricsUseAPrivateRegistry pins where the collectors live: in
// their own Metrics, never in Prometheus' default registry, so two Metrics
// in one process do not collide and do not share counts. It also pins a
// side effect of Server: it adds promhttp's own error counter to the
// families of that Metrics (once, however many servers are built). A
// refactor that creates the collectors with promauto, or keeps them in
// package-level state, would panic on the second NewMetrics or leak series
// between instances.
func TestCharMetricsUseAPrivateRegistry(t *testing.T) {
	first, second := NewMetrics(), NewMetrics()
	first.OnTxApplied(indexapp.TxEvent{Collection: "users"})

	names := func(families []family) []string {
		var out []string
		for _, family := range families {
			out = append(out, family.name+" "+strings.ToUpper(family.kind.String()))
		}
		return out
	}
	// The registry of a Metrics is what gather reads: gathered twice, it
	// reports the same families, and the update of one Metrics is not in
	// the other's.
	own, again, other := names(first.gather()), names(first.gather()), names(second.gather())
	if !slices.Equal(own, again) || slices.Equal(own, other) {
		t.Fatal("each Metrics must own exactly one registry")
	}

	wantSecond := []string{
		"ledgerdb_cas_retries_observed_total COUNTER",
		"ledgerdb_index_last_success_timestamp_seconds GAUGE",
		"ledgerdb_index_sync_duration_seconds HISTOGRAM",
		"ledgerdb_index_unique_violations GAUGE",
		"ledgerdb_replication_lag_seconds GAUGE",
	}
	if got := names(second.gather()); strings.Join(got, "\n") != strings.Join(wantSecond, "\n") {
		t.Fatalf("registry of an unused Metrics:\n got %q\nwant %q", got, wantSecond)
	}
	wantFirst := append(append([]string{}, wantSecond...), "ledgerdb_tx_applied_total COUNTER")
	if got := names(first.gather()); strings.Join(got, "\n") != strings.Join(wantFirst, "\n") {
		t.Fatalf("registry after one applied tx:\n got %q\nwant %q", got, wantFirst)
	}
	defaults, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range defaults {
		if strings.HasPrefix(family.GetName(), "ledgerdb_") {
			t.Fatalf("%s is registered in Prometheus' default registry", family.GetName())
		}
	}

	for range 2 {
		if _, err := first.Server(ServerConfig{Addr: "127.0.0.1:0"}); err != nil {
			t.Fatalf("Server: %v", err)
		}
	}
	wantServed := append(append([]string{}, wantFirst...), "promhttp_metric_handler_errors_total COUNTER")
	if got := names(first.gather()); strings.Join(got, "\n") != strings.Join(wantServed, "\n") {
		t.Fatalf("registry after Server:\n got %q\nwant %q", got, wantServed)
	}
}

// TestCharMetricsLagIsNeverNegative pins the clamp of the replication lag: a
// wall clock that steps back (NTP) after a sync reports 0, not a negative
// number of seconds, and the lag grows again from the same instant once the
// clock passes it. The clamp is one branch that a rewrite of lagSeconds could
// drop.
func TestCharMetricsLagIsNeverNegative(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	metrics := newMetrics(clock.Now)
	metrics.OnSyncSuccess(indexapp.SyncResult{})

	clock.Advance(-10 * time.Second)
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 0 {
		t.Fatalf("lag with the clock 10 s behind the last sync = %v, want 0", got)
	}
	clock.Advance(13 * time.Second)
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 3 {
		t.Fatalf("lag 3 s after the last sync = %v, want 3", got)
	}
}

// TestCharMetricsServerAddressRules pins how Server resolves and checks the
// address: surrounding spaces are trimmed, "auto" in any case is
// 127.0.0.1:9090, an empty address is an error, and without AllowPublic the
// host must be "localhost" (any case) or a loopback IP. It also pins the
// exact errors, which the CLI prints as they are, and three things the rule
// does not do: it does not check the port, it does not resolve names (so
// "localhost." and an empty host are refused), and AllowPublic skips the
// check altogether, even for an address that cannot be bound. A refactor
// could tighten or loosen any of these.
func TestCharMetricsServerAddressRules(t *testing.T) {
	const refused = "metrics endpoint refusing to bind on non-loopback host; pass --metrics-allow-public to override"
	if ErrPublicBindRefused.Error() != refused {
		t.Fatalf("ErrPublicBindRefused = %q", ErrPublicBindRefused)
	}

	cases := []struct {
		cfg      ServerConfig
		wantAddr string
		wantErr  string
	}{
		{cfg: ServerConfig{Addr: "127.0.0.1:0"}, wantAddr: "127.0.0.1:0"},
		{cfg: ServerConfig{Addr: " 127.0.0.1:9100 "}, wantAddr: "127.0.0.1:9100"},
		{cfg: ServerConfig{Addr: "127.9.8.7:1"}, wantAddr: "127.9.8.7:1"},
		{cfg: ServerConfig{Addr: "[::1]:9090"}, wantAddr: "[::1]:9090"},
		{cfg: ServerConfig{Addr: "[::ffff:127.0.0.1]:80"}, wantAddr: "[::ffff:127.0.0.1]:80"},
		{cfg: ServerConfig{Addr: "localhost:9090"}, wantAddr: "localhost:9090"},
		{cfg: ServerConfig{Addr: "LocalHost:1"}, wantAddr: "LocalHost:1"},
		{cfg: ServerConfig{Addr: "auto"}, wantAddr: "127.0.0.1:9090"},
		{cfg: ServerConfig{Addr: " AUTO "}, wantAddr: "127.0.0.1:9090"},
		// The port is not checked here; binding fails later.
		{cfg: ServerConfig{Addr: "127.0.0.1:http"}, wantAddr: "127.0.0.1:http"},
		{cfg: ServerConfig{Addr: "127.0.0.1:99999"}, wantAddr: "127.0.0.1:99999"},

		{cfg: ServerConfig{Addr: ""}, wantErr: "metrics addr is empty"},
		{cfg: ServerConfig{Addr: "   "}, wantErr: "metrics addr is empty"},
		{cfg: ServerConfig{Addr: "", AllowPublic: true}, wantErr: "metrics addr is empty"},

		{cfg: ServerConfig{Addr: "0.0.0.0:9090"}, wantErr: refused},
		{cfg: ServerConfig{Addr: "[::]:9090"}, wantErr: refused},
		{cfg: ServerConfig{Addr: ":9090"}, wantErr: refused},
		{cfg: ServerConfig{Addr: "192.168.1.10:9090"}, wantErr: refused},
		{cfg: ServerConfig{Addr: "example.com:9090"}, wantErr: refused},
		{cfg: ServerConfig{Addr: "localhost.:9090"}, wantErr: refused},

		{cfg: ServerConfig{Addr: "127.0.0.1"}, wantErr: `invalid metrics addr "127.0.0.1": address 127.0.0.1: missing port in address`},
		{cfg: ServerConfig{Addr: "localhost"}, wantErr: `invalid metrics addr "localhost": address localhost: missing port in address`},
		{cfg: ServerConfig{Addr: "::1"}, wantErr: `invalid metrics addr "::1": address ::1: too many colons in address`},

		{cfg: ServerConfig{Addr: "0.0.0.0:9090", AllowPublic: true}, wantAddr: "0.0.0.0:9090"},
		{cfg: ServerConfig{Addr: "example.com:9090", AllowPublic: true}, wantAddr: "example.com:9090"},
		{cfg: ServerConfig{Addr: "not an address", AllowPublic: true}, wantAddr: "not an address"},
	}
	metrics := NewMetrics()
	for _, tc := range cases {
		srv, err := metrics.Server(tc.cfg)
		if tc.wantErr != "" {
			if err == nil || err.Error() != tc.wantErr || srv != nil {
				t.Errorf("Server(%+v) = %v, %v; want the error %q", tc.cfg, srv, err, tc.wantErr)
			}
			if (tc.wantErr == refused) != errors.Is(err, ErrPublicBindRefused) {
				t.Errorf("Server(%+v): errors.Is(err, ErrPublicBindRefused) = %v", tc.cfg, errors.Is(err, ErrPublicBindRefused))
			}
			continue
		}
		if err != nil || srv == nil || srv.Addr != tc.wantAddr {
			t.Errorf("Server(%+v) = %v, %v; want the address %q", tc.cfg, srv, err, tc.wantAddr)
		}
	}

	// A malformed address keeps the net error in the chain.
	_, err := metrics.Server(ServerConfig{Addr: "127.0.0.1"})
	var addrErr *net.AddrError
	if !errors.As(err, &addrErr) || addrErr.Err != "missing port in address" {
		t.Fatalf("expected a wrapped *net.AddrError, got %#v", err)
	}
}

// TestCharMetricsServerShape pins the http.Server that Server returns: the
// only route is the exact path /metrics, for any method, and the only
// timeout is a 5 s read-header timeout (the protection against a slow
// client; a write timeout would cut a slow scrape). The caller starts and
// stops this server, so a refactor that changes its fields changes the
// endpoint.
func TestCharMetricsServerShape(t *testing.T) {
	srv, err := NewMetrics().Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	if srv.ReadHeaderTimeout != 5*time.Second || srv.ReadTimeout != 0 || srv.WriteTimeout != 0 || srv.IdleTimeout != 0 {
		t.Fatalf("timeouts: read header %v, read %v, write %v, idle %v",
			srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
	if srv.TLSConfig != nil || srv.BaseContext != nil {
		t.Fatal("the server is plain HTTP with the default base context")
	}

	for _, tc := range []struct {
		method, target string
		want           int
	}{
		{http.MethodGet, "/metrics", http.StatusOK},
		{http.MethodGet, "/metrics?name=x", http.StatusOK},
		{http.MethodHead, "/metrics", http.StatusOK},
		{http.MethodPost, "/metrics", http.StatusOK},
		{http.MethodGet, "/", http.StatusNotFound},
		{http.MethodGet, "/metrics/", http.StatusNotFound},
		{http.MethodGet, "/metrics/x", http.StatusNotFound},
		{http.MethodGet, "/METRICS", http.StatusNotFound},
		{http.MethodGet, "/healthz", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.target, nil))
		if rec.Code != tc.want {
			t.Errorf("%s %s = %d, want %d", tc.method, tc.target, rec.Code, tc.want)
		}
	}
}

// charGet fetches url with a client that keeps no connection open, so a
// stopped server has nothing left to wait for. It returns the body, or the
// error of the request (5 s at most) or of reading the body.
//
// Time: O(s) | Space: O(s), plus one TCP connection, where s is the size of
// the body.
func charGet(url string) (string, error) {
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

// TestCharMetricsRunServerServesAndStops pins the life of the endpoint that
// `index watch --metrics-addr` starts: RunServer binds at once and returns
// the address really bound (port 0 becomes a real port), a GET over the
// socket returns the same text as the handler, stop returns nil and may be
// called again, and a normal shutdown is not reported through onError. The
// listener and its goroutines belong to this adapter; this is the behaviour
// the watch command relies on when it defers stop after the context already
// stopped the server.
func TestCharMetricsRunServerServesAndStops(t *testing.T) {
	metrics := charBusyMetrics()
	var reported atomic.Int32
	addr, stop, err := metrics.RunServer(context.Background(), ServerConfig{Addr: "127.0.0.1:0"}, func(error) {
		reported.Add(1)
	})
	if err != nil {
		t.Fatalf("RunServer: %v", err)
	}
	t.Cleanup(func() { _ = stop() })

	host, port, err := net.SplitHostPort(addr)
	if err != nil || host != "127.0.0.1" || port == "0" || port == "" {
		t.Fatalf("bound address = %q (%v), want 127.0.0.1 and a real port", addr, err)
	}

	body, err := charGet("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	charEqualText(t, "scrape over the socket", body, charBusyScrape)

	if err := stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := stop(); err != nil {
		t.Fatalf("second stop: %v", err)
	}
	if n := reported.Load(); n != 0 {
		t.Fatalf("a normal shutdown was reported %d time(s) through onError", n)
	}
}

// TestCharMetricsRunServerStopsWithItsContext pins the other way the
// endpoint ends: cancelling the context given to RunServer shuts the server
// down without anybody calling stop, which is how SIGTERM ends it in the
// watch command. A refactor that gives the goroutines another owner could
// lose this link and leave the port bound.
func TestCharMetricsRunServerStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, stop, err := NewMetrics().RunServer(ctx, ServerConfig{Addr: "127.0.0.1:0"}, nil)
	if err != nil {
		t.Fatalf("RunServer: %v", err)
	}
	t.Cleanup(func() { _ = stop() })
	if _, err := charGet("http://" + addr + "/metrics"); err != nil {
		t.Fatalf("GET /metrics before the cancel: %v", err)
	}

	cancel()
	// The shutdown runs in a goroutine: wait until the endpoint is gone. A
	// body without the ledgerdb metrics also counts, in case another process
	// took the freed port.
	deadline := time.Now().Add(10 * time.Second)
	for {
		body, err := charGet("http://" + addr + "/metrics")
		if err != nil || !strings.Contains(body, "ledgerdb_") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the endpoint still serves 10 s after its context was cancelled")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := stop(); err != nil {
		t.Fatalf("stop after the context stopped the server: %v", err)
	}
}

// TestCharMetricsRunServerErrors pins what RunServer returns when it cannot
// serve: the address rules of Server apply first and nothing is bound, and a
// failed bind is wrapped as "bind metrics endpoint: ..." with the net error
// in the chain. The watch command returns these errors as its own.
func TestCharMetricsRunServerErrors(t *testing.T) {
	metrics := NewMetrics()

	addr, stop, err := metrics.RunServer(context.Background(), ServerConfig{Addr: "0.0.0.0:0"}, nil)
	if !errors.Is(err, ErrPublicBindRefused) || addr != "" || stop != nil {
		t.Fatalf("RunServer on a public address = %q, %v", addr, err)
	}
	addr, stop, err = metrics.RunServer(context.Background(), ServerConfig{}, nil)
	if err == nil || err.Error() != "metrics addr is empty" || addr != "" || stop != nil {
		t.Fatalf("RunServer without address = %q, %v", addr, err)
	}

	// AllowPublic skips the address check, so a malformed address reaches
	// the bind.
	addr, stop, err = metrics.RunServer(context.Background(), ServerConfig{Addr: "nonsense", AllowPublic: true}, nil)
	const wantBind = "bind metrics endpoint: listen tcp: address nonsense: missing port in address"
	if err == nil || err.Error() != wantBind || addr != "" || stop != nil {
		t.Fatalf("RunServer on a malformed address = %q, %v; want %q", addr, err, wantBind)
	}

	// A port that is taken.
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = taken.Close() }()
	addr, stop, err = metrics.RunServer(context.Background(), ServerConfig{Addr: taken.Addr().String()}, nil)
	var opErr *net.OpError
	if err == nil || !strings.HasPrefix(err.Error(), "bind metrics endpoint: listen tcp "+taken.Addr().String()+": ") ||
		!errors.As(err, &opErr) || opErr.Op != "listen" || addr != "" || stop != nil {
		t.Fatalf("RunServer on a taken port = %q, %v", addr, err)
	}
}
