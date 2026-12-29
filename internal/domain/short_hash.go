package domain

// ShortHashLen is the number of characters of a commit hash that messages
// and tables print: twelve name a commit of any repository in practice and
// leave room for the rest of the line.
const ShortHashLen = 12

// ShortHash returns the first ShortHashLen characters of hash, the
// abbreviation the doctor's messages print, or hash itself when it is
// shorter ("" stays "").
//
// Concurrency: pure; safe from any goroutine.
func ShortHash(hash string) string {
	return hash[:min(len(hash), ShortHashLen)]
}
