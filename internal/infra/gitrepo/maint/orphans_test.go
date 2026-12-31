package maint

import (
	"reflect"
	"testing"
)

// TestOrphanKindsCostNoStartUp pins the shape of the table of orphan kinds:
// an array, which the linker lays out, not a map, which every process built
// when it started, to delete a file in a maintenance run. Its rows are the
// two files of a pack that are useless alone.
func TestOrphanKindsCostNoStartUp(t *testing.T) {
	t.Parallel()
	if kind := reflect.TypeOf(orphanKinds).Kind(); kind != reflect.Array {
		t.Fatalf("orphanKinds is a %v, want an array: a map is built at start-up", kind)
	}
	counterparts := map[string]string{}
	for _, kind := range orphanKinds {
		counterparts[kind.ext] = kind.counterpart
	}
	if !reflect.DeepEqual(counterparts, map[string]string{".pack": ".idx", ".idx": ".pack"}) {
		t.Fatalf("orphan kinds %v, want a pack file without its index and an index without its pack file", counterparts)
	}
}
