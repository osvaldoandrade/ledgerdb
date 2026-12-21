package domain

// CollectionPolicy holds per-collection write rules stored next to the
// collection schema (collections/<name>/policy.json).
type CollectionPolicy struct {
	// EnforceSchema rejects puts, patches and reverts whose resulting document
	// does not validate against the collection's JSON schema. Off by default:
	// existing collections keep accepting any JSON document.
	EnforceSchema bool `json:"enforce_schema"`
}
