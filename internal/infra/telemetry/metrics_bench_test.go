package telemetry

import (
	"net/http"
	"net/http/httptest"
	"testing"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Benchmarks of the metrics adapter: the observer calls the sync loop makes,
// which must stay cheap because OnTxApplied runs once per applied
// transaction, and a scrape of the endpoint. They use only the observer
// methods and the handler of Server, so the same file measures any
// implementation of Metrics.

// BenchmarkMetricsOnTxApplied measures one applied transaction of a
// collection that already has its series, the call the sync loop makes for
// every transaction it applies.
func BenchmarkMetricsOnTxApplied(b *testing.B) {
	metrics := NewMetrics()
	event := indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"}
	metrics.OnTxApplied(event)
	b.ReportAllocs()
	for b.Loop() {
		metrics.OnTxApplied(event)
	}
}

// BenchmarkMetricsOnSyncDuration measures one observation of the sync
// duration histogram, made once per sync.
func BenchmarkMetricsOnSyncDuration(b *testing.B) {
	metrics := NewMetrics()
	b.ReportAllocs()
	for b.Loop() {
		metrics.OnSyncDuration(0.42)
	}
}

// BenchmarkMetricsOnSyncError measures one failed sync of a reason that
// already has its series.
func BenchmarkMetricsOnSyncError(b *testing.B) {
	metrics := NewMetrics()
	metrics.OnSyncError("", "other")
	b.ReportAllocs()
	for b.Loop() {
		metrics.OnSyncError("", "other")
	}
}

// BenchmarkMetricsOnSyncSuccess measures one successful sync: the clock, the
// catch-up time and the two gauges.
func BenchmarkMetricsOnSyncSuccess(b *testing.B) {
	metrics := NewMetrics()
	result := indexapp.SyncResult{UniqueViolations: 2, Commits: 7, TxsApplied: 9}
	b.ReportAllocs()
	for b.Loop() {
		metrics.OnSyncSuccess(result)
	}
}

// benchScrape serves one GET /metrics with the given Accept and
// Accept-Encoding headers per iteration, through the handler of Server and
// without a socket, on the metrics of charBusyMetrics.
func benchScrape(b *testing.B, accept, encoding string) {
	srv, err := charBusyMetrics().Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		b.Fatalf("Server: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", accept)
	if encoding != "" {
		req.Header.Set("Accept-Encoding", encoding)
	}
	b.ReportAllocs()
	for b.Loop() {
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("GET /metrics = %d", rec.Code)
		}
	}
}

// BenchmarkMetricsScrapeText measures a scrape in the text format, as
// Prometheus asks for it by default.
func BenchmarkMetricsScrapeText(b *testing.B) {
	benchScrape(b, "application/openmetrics-text;version=1.0.0;q=0.5,application/openmetrics-text;version=0.0.1;q=0.4,text/plain;version=0.0.4;q=0.3,*/*;q=0.2", "")
}

// BenchmarkMetricsScrapeProtobufGzip measures a scrape in the delimited
// protobuf format, compressed, as Prometheus asks for it when it scrapes
// native histograms.
func BenchmarkMetricsScrapeProtobufGzip(b *testing.B) {
	benchScrape(b, "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.6,text/plain;version=0.0.4;q=0.3,*/*;q=0.2", "gzip")
}
