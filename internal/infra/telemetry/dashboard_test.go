package telemetry

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// TestGrafanaDashboardMatchesTheMetrics keeps dashboards/grafana/ledgerdb-watch.json
// in step with what `index watch` exports. Every ledgerdb_* series a panel
// queries must be one of these metrics: the dashboard queried two that never
// existed until #151. Every link into the repository must name a file that
// exists, and every other GitHub link must go to the wiki, where the
// documentation lives: the dashboard linked to docs/ pages that were never
// there.
func TestGrafanaDashboardMatchesTheMetrics(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "dashboards", "grafana", "ledgerdb-watch.json"))
	if err != nil {
		t.Fatalf("read dashboard: %v", err)
	}
	var dashboard any
	if err := json.Unmarshal(raw, &dashboard); err != nil {
		t.Fatalf("parse dashboard: %v", err)
	}

	// Give every labelled metric a series, so that Gather reports it.
	metrics := newMetrics(time.Now)
	metrics.OnTxApplied(indexapp.TxEvent{Collection: "tasks"})
	metrics.OnSyncError("tasks", "decode")
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	exported := map[string]bool{}
	for _, family := range families {
		exported[family.GetName()] = true
		if family.GetType().String() == "HISTOGRAM" {
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				exported[family.GetName()+suffix] = true
			}
		}
	}

	const repoURL = "https://github.com/osvaldoandrade/ledgerdb/"
	series := regexp.MustCompile(`\bledgerdb_[a-z0-9_]+`)
	queried, linked := 0, 0
	walkDashboard(dashboard, "", func(key, value string) {
		switch key {
		case "expr":
			for _, name := range series.FindAllString(value, -1) {
				queried++
				if !exported[name] {
					t.Errorf("a panel queries %s, which index watch does not export: %s", name, value)
				}
			}
		case "url":
			linked++
			path, inRepo := strings.CutPrefix(value, repoURL+"blob/main/")
			switch {
			case inRepo:
				if _, err := os.Stat(filepath.Join("..", "..", "..", filepath.FromSlash(path))); err != nil {
					t.Errorf("link %s names a file the repository does not have", value)
				}
			case strings.HasPrefix(value, repoURL) && !strings.HasPrefix(value, repoURL+"wiki/"):
				t.Errorf("link %s goes neither to a repository file nor to the wiki", value)
			}
		}
	})
	if queried == 0 || linked == 0 {
		t.Fatalf("found %d queried series and %d links: the dashboard layout changed, update this test", queried, linked)
	}
}

// walkDashboard calls visit for every string value in v, with its key; a
// string in an array gets the key of the array. v is what encoding/json
// decodes into an any.
//
// Time: O(n) | Space: O(h), where n is the number of values in v and h the
// depth of its nesting (the recursion).
func walkDashboard(v any, key string, visit func(key, value string)) {
	switch v := v.(type) {
	case map[string]any:
		for k, child := range v {
			walkDashboard(child, k, visit)
		}
	case []any:
		for _, child := range v {
			walkDashboard(child, key, visit)
		}
	case string:
		visit(key, v)
	}
}
