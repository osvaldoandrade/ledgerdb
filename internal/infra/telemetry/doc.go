// Package telemetry is the driven adapter through which `ledgerdb index
// watch` reports its work to operators: Prometheus metrics served on
// /metrics (Metrics) and a JSON Lines audit log of the applied transactions
// (AuditLogger). Both implement indexapp.Observer, the port the sync service
// of internal/app/index calls; the watch command combines them with
// indexapp.NewCombinedObserver.
//
// The metrics are its own: the series (metrics.go), the negotiation of a
// scrape (scrape.go) and the exposition formats (format.go: the text format
// 0.0.4, the delimited protobuf format written with protowire, and the
// protobuf text formats), with no Prometheus library linked (see Metrics
// for why).
//
// Why an adapter: the collectors, the HTTP server and the log file are a
// framework and I/O, which the use case layer must not hold. The observer
// callbacks are the only contract between the two, so the sync service knows
// nothing of what listens.
//
// Invariants: what operators read does not change: the metric names, help
// texts, types, labels and buckets; every response of the endpoint, byte for
// byte as client_golang's promhttp handler wrote it (a label value that is
// not valid UTF-8, on which client_golang panicked, is made valid); the
// loopback rule of the endpoint and its errors; the keys, order and
// timestamp format of each audit line, and when the lines reach their
// destination: buffered, flushed at an interval, never synced, so the log
// is written at most once and a crash loses its last records (AuditLogger
// says which). The characterization tests of this package pin them, the
// differential tests compare the endpoint with client_golang (a test
// dependency only), and the dashboard test keeps
// dashboards/grafana/ledgerdb-watch.json in step with the metrics.
//
// Errors: ErrPublicBindRefused, which errors.Is matches, when the endpoint
// would bind a non-loopback host without ServerConfig.AllowPublic. An empty
// address or path is a plain error ("metrics addr is empty", "audit log path
// is empty"); the errors of net and os come wrapped with %w behind a prefix
// that names what failed ("bind metrics endpoint: ..."). A failed write of
// the audit log loses the records it held and no others: Flush returns the
// destination's error as it is, Close the errors of its flush and of closing
// the file joined, and AuditOptions.OnError receives the errors no caller
// waits for (the flusher's, and a full buffer's while a record is written).
//
// Concurrency: the sync loop calls the observer methods while a scrape or
// the audit flusher runs on another goroutine; Metrics and AuditLogger each
// guard the state they share with a mutex, and a scrape encodes a copy of
// the series without holding it. Every goroutine has an owner and
// an end: RunServer serves on one goroutine until its stop function or the
// end of its context shuts the server down, and stop waits for that
// goroutine and leaves nothing waiting on the context; the flusher that
// AuditLogger.Start launches ends with its context or with Close, which
// waits for it.
package telemetry
