package packread

import "container/list"

// baseCache keeps inflated delta bases, keyed by pack and offset, so objects
// that share a delta chain (successive versions of a tree or a document)
// inflate the shared part once. It evicts the least recently used bases.
//
// Invariants: entries and lru hold the same entries, the most recently used
// at the front of lru; size is the sum of their capacities, at most limit
// after every put.
// Concurrency: not safe for concurrent use; the Reader's mutex serializes it.
// Why bound bytes, not entries: a base can be a few bytes or megabytes, and
// memory is what the bound protects.
// Why capacities, not lengths: a slice keeps its whole array alive, whatever
// its length. inflate and applyDelta allocate their results to the exact
// size, so today the two agree, but the bound must not depend on how a
// caller allocated what it offers.
type baseCache struct {
	limit   int                       // bytes
	size    int                       // bytes held: the capacities of the bases
	lru     *list.List                // of *baseEntry
	entries map[baseKey]*list.Element // the elements of lru, by key
}

// baseKey names an entry of a pack. Why the pack's pointer, not its name:
// it hashes faster, and a pack that leaves the list and comes back is a new
// *pack, so it never meets the bases of its predecessor.
type baseKey struct {
	pack   *pack
	offset int64
}

// baseEntry is one cached base: its key, for eviction, its whole type and
// its inflated content, which nobody modifies.
type baseEntry struct {
	key  baseKey
	typ  int
	data []byte
}

// newBaseCache returns an empty cache bounded to limit bytes.
//
// Time: O(1) | Space: O(1).
func newBaseCache(limit int) *baseCache {
	return &baseCache{limit: limit, lru: list.New(), entries: make(map[baseKey]*list.Element)}
}

// get returns the base at offset in p and marks it most recently used.
//
// Time: O(1) | Space: O(1).
func (c *baseCache) get(p *pack, offset int64) (int, []byte, bool) {
	el, ok := c.entries[baseKey{p, offset}]
	if !ok {
		return 0, nil, false
	}
	c.lru.MoveToFront(el)
	e := el.Value.(*baseEntry)
	return e.typ, e.data, true
}

// put caches data as the base at offset in p, evicting the least recently
// used bases to stay within the limit. A base whose capacity passes a
// quarter of the limit is not cached: it would evict everything else for a
// single reuse. A key already cached only moves to the front: the same entry
// inflates to the same bytes.
//
// Time: O(1) amortized | Space: O(1), plus the entry; an eviction costs O(1)
// per base evicted.
func (c *baseCache) put(p *pack, offset int64, typ int, data []byte) {
	if cap(data) > c.limit/4 {
		return
	}
	key := baseKey{p, offset}
	if el, ok := c.entries[key]; ok {
		c.lru.MoveToFront(el)
		return
	}
	for c.size+cap(data) > c.limit && c.lru.Len() > 0 {
		c.remove(c.lru.Back())
	}
	c.entries[key] = c.lru.PushFront(&baseEntry{key: key, typ: typ, data: data})
	c.size += cap(data)
}

// remove forgets the entry of el and gives its capacity back to the bound.
//
// Time: O(1) | Space: O(1).
func (c *baseCache) remove(el *list.Element) {
	e := el.Value.(*baseEntry)
	c.lru.Remove(el)
	delete(c.entries, e.key)
	c.size -= cap(e.data)
}

// dropPack forgets every base read from p. The Reader calls it (through
// forget) when p leaves the pack list, deleted, or when p's index was
// rewritten in place, so that no base outlives the pack it came from: it
// would hold memory no lookup can reach, or describe a file that changed.
//
// Time: O(b) | Space: O(1), where b is the number of cached bases: the walk
// visits every base, since nothing indexes them by pack.
func (c *baseCache) dropPack(p *pack) {
	for el := c.lru.Front(); el != nil; {
		next := el.Next()
		if el.Value.(*baseEntry).key.pack == p {
			c.remove(el)
		}
		el = next
	}
}

// clear forgets every base.
//
// Time: O(1) | Space: O(1): the old entries are left to the collector.
func (c *baseCache) clear() {
	c.lru.Init()
	c.entries = make(map[baseKey]*list.Element)
	c.size = 0
}
