package domain

// CollectionPolicy holds the write rules of one collection, stored next to
// its schema in collections/<name>/policy.json.
//
// Invariants: the JSON form is a file format. The git adapter writes it with
// encoding/json, so the key "enforce_schema" keeps its name and is written
// even when false. The zero value is the policy of a collection without
// policy.json: nothing is enforced.
// Concurrency: a plain value; every copy is independent.
type CollectionPolicy struct {
	// EnforceSchema rejects puts, patches and reverts whose resulting document
	// does not validate against the collection's JSON schema. Off by default:
	// existing collections keep accepting any JSON document.
	EnforceSchema bool `json:"enforce_schema"`
}
