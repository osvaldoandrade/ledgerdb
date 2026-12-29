package truncate_test

// Characterization tests of the truncate use case, from the outside as a
// caller sees it. TestCharTruncateDataTypeShapes is the part of
// TestCharDataTypeShapes of internal/app/dr/archive_characterization_test.go
// that pinned the truncate types, moved here with them when the use case
// left package dr; it pins the same lines. Every identifier of the file
// starts with "char", as in the other characterization files.

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
)

// TestCharTruncateDataTypeShapes pins the fields of the exported data types
// of the package: their names, order, types and JSON tags. They are what the
// CLI and the git adapter exchange with the service, and they kept the names
// they had in package dr, so a rewrite of types.go must not rename, reorder
// or retag them.
//
// Time: O(F) | Space: O(F), where F is the number of fields of the types.
func TestCharTruncateDataTypeShapes(t *testing.T) {
	t.Parallel()
	qualifier := regexp.MustCompile(`\b[a-z]+\.`)
	shape := func(value any) string {
		typ := reflect.TypeOf(value)
		var b strings.Builder
		b.WriteString(typ.Name() + "\n")
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			// The package a field type lives in is not part of the shape.
			fmt.Fprintf(&b, "  %s %s", field.Name, qualifier.ReplaceAllString(field.Type.String(), ""))
			if field.Tag != "" {
				fmt.Fprintf(&b, " `%s`", field.Tag)
			}
			b.WriteString("\n")
		}
		return b.String()
	}
	got := shape(truncate.TruncateOptions{}) + shape(truncate.TruncatePlan{}) + shape(truncate.TruncateStreamPlan{}) +
		shape(truncate.TruncateExecution{}) + shape(truncate.TruncateResult{})
	const want = "TruncateOptions\n" +
		"  Before string\n" +
		"  Collection string\n" +
		"  DryRun bool\n" +
		"  Yes bool\n" +
		"TruncatePlan\n" +
		"  ThresholdTimestamp int64\n" +
		"  ThresholdTxID string\n" +
		"  Collection string\n" +
		"  Streams []TruncateStreamPlan\n" +
		"TruncateStreamPlan\n" +
		"  StreamPath string\n" +
		"  KeptTx int\n" +
		"  DroppedTx int\n" +
		"  NewBaseHash string\n" +
		"TruncateExecution\n" +
		"  BackupBranch string\n" +
		"  NewBranch string\n" +
		"  PlanCommit string\n" +
		"TruncateResult\n" +
		"  Plan TruncatePlan `json:\"plan\"`\n" +
		"  Execution *TruncateExecution `json:\"execution,omitempty\"`\n" +
		"  DryRun bool `json:\"dry_run\"`\n"
	if got != want {
		t.Fatalf("data types changed:\n got:\n%s\nwant:\n%s", got, want)
	}
}
