package query

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

// fakeExplainer is an Explainer that records the arguments of every call and
// returns plan and err.
type fakeExplainer struct {
	plan  []PlanRow
	err   error
	calls [][2]string // dbPath and query of each call, in order
}

// ExplainQueryPlan records dbPath and query and returns the plan and the
// error held.
func (f *fakeExplainer) ExplainQueryPlan(_ context.Context, dbPath, query string) ([]PlanRow, error) {
	f.calls = append(f.calls, [2]string{dbPath, query})
	return f.plan, f.err
}

// TestExplainRefusesABlankQueryBeforeThePort checks that a query that is
// empty or only white space fails with ErrQueryRequired itself, whose text
// the CLI prints, and that the port is not called for it: the sidecar must
// not be opened for a query that cannot be explained.
func TestExplainRefusesABlankQueryBeforeThePort(t *testing.T) {
	if got := ErrQueryRequired.Error(); got != "sql query is required" {
		t.Fatalf("ErrQueryRequired = %q; the CLI prints this text", got)
	}
	for _, query := range []string{"", " ", "\t\n "} {
		port := &fakeExplainer{plan: []PlanRow{{ID: 1}}}
		plan, err := NewExplainService(port).Explain(context.Background(), "index.db", query)
		if err != ErrQueryRequired || plan != nil {
			t.Errorf("Explain(%q) = %v, %v; want no plan and ErrQueryRequired itself", query, plan, err)
		}
		if len(port.calls) != 0 {
			t.Errorf("Explain(%q) called the port: %v", query, port.calls)
		}
	}
}

// TestExplainHandsThePortItsArgumentsAndReturnsItsAnswer checks that the
// sidecar path and the query reach the port as given, untrimmed, a blank
// path included (the adapter names that mistake), and that the plan and the
// error of the port come back as they are, so the CLI can still match the
// sentinel an adapter wrapped.
func TestExplainHandsThePortItsArgumentsAndReturnsItsAnswer(t *testing.T) {
	want := []PlanRow{{ID: 2, Parent: 0, Detail: "SCAN tasks"}, {ID: 5, Parent: 2, Detail: "USE TEMP B-TREE FOR ORDER BY"}}
	port := &fakeExplainer{plan: want}
	plan, err := NewExplainService(port).Explain(context.Background(), " ", " SELECT 1 ")
	if err != nil || !reflect.DeepEqual(plan, want) {
		t.Fatalf("Explain = %v, %v; want the plan of the port", plan, err)
	}
	if got := [][2]string{{" ", " SELECT 1 "}}; !reflect.DeepEqual(port.calls, got) {
		t.Fatalf("the port was called with %q, want %q", port.calls, got)
	}

	cause := errors.New("no such table")
	port = &fakeExplainer{err: cause}
	if plan, err := NewExplainService(port).Explain(context.Background(), "index.db", "SELECT 1"); err != cause || plan != nil {
		t.Fatalf("Explain = %v, %v; want the error of the port itself", plan, err)
	}
}

// TestPlanRowJSON pins the JSON of a step, which `query explain --json`
// prints for every row of a plan: the names id, parent and detail, in this
// order, with a zero parent kept.
func TestPlanRowJSON(t *testing.T) {
	got, err := json.Marshal(PlanRow{ID: 3, Parent: 0, Detail: "SEARCH tasks USING INDEX idx (status=?)"})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"id":3,"parent":0,"detail":"SEARCH tasks USING INDEX idx (status=?)"}`; string(got) != want {
		t.Fatalf("PlanRow JSON = %s, want %s", got, want)
	}
}
