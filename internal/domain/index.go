package domain

// IndexSpec describes a secondary index that the SQLite sidecar materializes
// for one collection: one field or several (a composite index), unique or
// not. Collections declare them in collections/<name>/indexes.json.
//
// Invariants: the JSON form is a file format. The git adapter writes it with
// encoding/json, so the keys "name", "fields" and "unique" keep their names
// and "unique" is left out when false. The file may also hold the legacy
// form, a plain string per single-field index named after its field;
// package collection decodes both.
// Concurrency: a plain value; copies share the Fields array, which no reader
// modifies.
type IndexSpec struct {
	Name   string   `json:"name"`
	Fields []string `json:"fields"`
	Unique bool     `json:"unique,omitempty"`
}
