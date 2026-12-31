package query

import (
	"encoding/json"
	"testing"
)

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
