package packread

import "container/list"

// baseCache keeps inflated delta bases, keyed by pack and offset, so objects
// that share a delta chain (successive versions of a tree or a document)
// inflate the shared part once. It is bounded by bytes and evicts the least
// recently used entries.
type baseCache struct {
	limit   int
	size    int
	lru     *list.List
	entries map[baseKey]*list.Element
}

type baseKey struct {
	pack   *pack
	offset int64
}

type baseEntry struct {
	key  baseKey
	typ  int
	data []byte
}

func newBaseCache(limit int) *baseCache {
	return &baseCache{limit: limit, lru: list.New(), entries: make(map[baseKey]*list.Element)}
}

func (c *baseCache) get(p *pack, offset int64) (int, []byte, bool) {
	el, ok := c.entries[baseKey{p, offset}]
	if !ok {
		return 0, nil, false
	}
	c.lru.MoveToFront(el)
	e := el.Value.(*baseEntry)
	return e.typ, e.data, true
}

func (c *baseCache) put(p *pack, offset int64, typ int, data []byte) {
	// One huge base would evict everything else for a single reuse.
	if len(data) > c.limit/4 {
		return
	}
	key := baseKey{p, offset}
	if el, ok := c.entries[key]; ok {
		c.lru.MoveToFront(el)
		return
	}
	for c.size+len(data) > c.limit && c.lru.Len() > 0 {
		c.remove(c.lru.Back())
	}
	c.entries[key] = c.lru.PushFront(&baseEntry{key: key, typ: typ, data: data})
	c.size += len(data)
}

func (c *baseCache) remove(el *list.Element) {
	e := el.Value.(*baseEntry)
	c.lru.Remove(el)
	delete(c.entries, e.key)
	c.size -= len(e.data)
}

// dropPack forgets every base read from p (closed or replaced pack).
func (c *baseCache) dropPack(p *pack) {
	for el := c.lru.Front(); el != nil; {
		next := el.Next()
		if el.Value.(*baseEntry).key.pack == p {
			c.remove(el)
		}
		el = next
	}
}

func (c *baseCache) clear() {
	c.lru.Init()
	c.entries = make(map[baseKey]*list.Element)
	c.size = 0
}
