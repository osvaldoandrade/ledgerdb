package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
)

const (
	DocumentsRoot = "documents"
	StateRoot     = "state"
	HDSSeparator  = "/"
)

func HDSHash(collection, key string) string {
	payload := collection + HDSSeparator + key
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}

// StreamPath is the path of a document's transaction stream inside the git
// tree. Tree paths always use '/', whatever the operating system.
func StreamPath(layout StreamLayout, collection, key string) string {
	layout = NormalizeStreamLayout(layout)
	hash := HDSHash(collection, key)
	switch layout {
	case StreamLayoutSharded:
		return path.Join(DocumentsRoot, collection, hash[0:2], hash[2:4], "DOC_"+hash)
	default:
		return path.Join(DocumentsRoot, collection, "DOC_"+hash)
	}
}

func HDSPath(collection, key string) string {
	return StreamPath(StreamLayoutFlat, collection, key)
}

// StatePath is the path of a document's current state inside the git tree.
func StatePath(layout StreamLayout, collection, key string) string {
	layout = NormalizeStreamLayout(layout)
	hash := HDSHash(collection, key)
	switch layout {
	case StreamLayoutSharded:
		return path.Join(StateRoot, collection, hash[0:2], hash[2:4], "DOC_"+hash)
	default:
		return path.Join(StateRoot, collection, "DOC_"+hash)
	}
}
