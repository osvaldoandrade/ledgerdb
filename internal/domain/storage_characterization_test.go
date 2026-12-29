package domain

import (
	"encoding/json"
	"reflect"
	"testing"
)

// TestStorageFileNames pins the names inside the directory of a document,
// one of the constant blocks of storage.go. They are the format on disk:
// HEAD holds the path of the newest transaction, tx/ holds the transactions,
// each a .txpb file, and tx/current.txpb is the single transaction of a
// state directory and of a stream in the amend mode. A refactor that renamed
// one would stop reading every document already written. StreamDirPrefix,
// also in storage.go, is pinned by the paths hds_characterization_test.go
// expects.
func TestStorageFileNames(t *testing.T) {
	tests := []struct{ name, got, want string }{
		{"StreamHeadFile", StreamHeadFile, "HEAD"},
		{"TxDirName", TxDirName, "tx"},
		{"TxFileExt", TxFileExt, ".txpb"},
		{"TxCompactFile", TxCompactFile, "current.txpb"},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

// TestIndexSpecJSONShape pins the JSON form of an index: the keys "name",
// "fields" and "unique", in that order, with "unique" left out when false.
// The git adapter writes this struct to collections/<name>/indexes.json with
// encoding/json and reads it back, so the struct tags are a file format: a
// refactor that renamed a field or a tag, or dropped the omitempty, would
// write files an earlier release cannot read and stop reading the ones it
// wrote.
func TestIndexSpecJSONShape(t *testing.T) {
	tests := []struct {
		name string
		spec IndexSpec
		want string
	}{
		{"unique single field", IndexSpec{Name: "by_email", Fields: []string{"email"}, Unique: true}, `{"name":"by_email","fields":["email"],"unique":true}`},
		{"composite, not unique", IndexSpec{Name: "by_name_age", Fields: []string{"name", "age"}}, `{"name":"by_name_age","fields":["name","age"]}`},
		{"zero value", IndexSpec{}, `{"name":"","fields":null}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.spec)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if string(data) != tc.want {
				t.Fatalf("Marshal = %s, want %s", data, tc.want)
			}
			var back IndexSpec
			if err := json.Unmarshal([]byte(tc.want), &back); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if !reflect.DeepEqual(back, tc.spec) {
				t.Fatalf("Unmarshal = %+v, want %+v", back, tc.spec)
			}
		})
	}
}

// TestCollectionPolicyJSONShape pins the JSON form of a collection policy:
// one key, "enforce_schema", written even when false, and a file without the
// key means no enforcement. The git adapter writes this struct to
// collections/<name>/policy.json with encoding/json, so a refactor that
// renamed the field or its tag would silently turn schema enforcement off in
// every repository that has it on.
func TestCollectionPolicyJSONShape(t *testing.T) {
	tests := []struct {
		name   string
		policy CollectionPolicy
		want   string
	}{
		{"enforced", CollectionPolicy{EnforceSchema: true}, `{"enforce_schema":true}`},
		{"zero value", CollectionPolicy{}, `{"enforce_schema":false}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.policy)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			if string(data) != tc.want {
				t.Fatalf("Marshal = %s, want %s", data, tc.want)
			}
			var back CollectionPolicy
			if err := json.Unmarshal([]byte(tc.want), &back); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if back != tc.policy {
				t.Fatalf("Unmarshal = %+v, want %+v", back, tc.policy)
			}
		})
	}

	var absent CollectionPolicy
	if err := json.Unmarshal([]byte(`{}`), &absent); err != nil {
		t.Fatalf("Unmarshal of {}: %v", err)
	}
	if absent.EnforceSchema {
		t.Errorf("a policy file without enforce_schema enforces the schema")
	}
}
