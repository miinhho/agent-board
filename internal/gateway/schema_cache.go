package gateway

import (
	"container/list"
	"sync"

	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const schemaCacheLimit = 128

type schemaCacheEntry struct {
	text   string
	schema *jsonschema.Schema
}

// schemaCache retains recently used immutable validators by exact schema text.
// Eviction does not change the registry or invalidate an in-flight validator.
type schemaCache struct {
	mu      sync.Mutex
	entries map[string]*list.Element
	recent  list.List
}

func (c *schemaCache) schema(text string) (*jsonschema.Schema, error) {
	c.mu.Lock()
	schema := c.lookup(text)
	c.mu.Unlock()
	if schema != nil {
		return schema, nil
	}

	// Compilation may be expensive; do not hold up hits on other schemas.
	schema, err := CompileObjectSchema([]byte(text))
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.lookup(text); existing != nil {
		return existing, nil
	}
	if c.entries == nil {
		c.entries = make(map[string]*list.Element)
	} else if len(c.entries) == schemaCacheLimit {
		oldest := c.recent.Back()
		delete(c.entries, oldest.Value.(schemaCacheEntry).text)
		c.recent.Remove(oldest)
	}
	c.entries[text] = c.recent.PushFront(schemaCacheEntry{text: text, schema: schema})
	return schema, nil
}

func (c *schemaCache) lookup(text string) *jsonschema.Schema {
	entry := c.entries[text]
	if entry == nil {
		return nil
	}
	c.recent.MoveToFront(entry)
	return entry.Value.(schemaCacheEntry).schema
}
