
package blockmanager

import (
    "container/list"
    "sync"
)

// Jedinstveni identifikator bloka.
type BlockKey struct {
    Path  string
    Index int
}

// Jedan element LRU kesa.
type cacheEntry struct {
    key  BlockKey
    data []byte
}

type LRUCache struct {
    capacity int
    items    map[BlockKey]*list.Element//Ova mapa nam omogućava da za određeni blok odmah pronađemo njegov element u povezanoj listi.
    order    *list.List//Lista čuva redoslijed korišćenja blokova
    mu       sync.Mutex
}

func NewLRUCache(capacity int) *LRUCache {
    if capacity <= 0 {
        panic("LRU cache capacity must be positive")
    }

    return &LRUCache{
        capacity: capacity,
        items:    make(map[BlockKey]*list.Element),
        order:    list.New(),
    }
}

// Get vraca blok iz kesa ako postoji.
func (c *LRUCache) Get(key BlockKey) ([]byte, bool) {
    c.mu.Lock()
    defer c.mu.Unlock()

    element, exists := c.items[key]
    if !exists {
        return nil, false
    }

    // Blok je upravo koriscen.
    c.order.MoveToFront(element)

    entry := element.Value.(*cacheEntry)

    // Vracamo kopiju da pozivalac ne mijenja kes.
    data := make([]byte, len(entry.data))
    copy(data, entry.data)

    return data, true
}

// Put dodaje ili azurira blok u kesu.
func (c *LRUCache) Put(key BlockKey, data []byte) {
    c.mu.Lock()
    defer c.mu.Unlock()

    dataCopy := make([]byte, len(data))
    copy(dataCopy, data)

    // Ako blok vec postoji, azuriramo ga.
    if element, exists := c.items[key]; exists {
        entry := element.Value.(*cacheEntry)
        entry.data = dataCopy
        c.order.MoveToFront(element)
        return
    }

    // Ako je kes pun, izbacujemo najstariji blok.
    if c.order.Len() >= c.capacity {
        oldest := c.order.Back()
        if oldest != nil {
            entry := oldest.Value.(*cacheEntry)
            delete(c.items, entry.key)
            c.order.Remove(oldest)
        }
    }

    // Novi blok ide na pocetak liste.
    entry := &cacheEntry{
        key:  key,
        data: dataCopy,
    }

    element := c.order.PushFront(entry)
    c.items[key] = element
}

// Remove uklanja blok iz kesa.
func (c *LRUCache) Remove(key BlockKey) {
    c.mu.Lock()
    defer c.mu.Unlock()

    if element, exists := c.items[key]; exists {
        c.order.Remove(element)
        delete(c.items, key)
    }
}
