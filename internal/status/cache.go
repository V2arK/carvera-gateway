// Package status caches the machine's latest status reply.
package status

import (
	"bytes"
	"sync"
	"time"
)

// Cache holds the most recent 0x81 status payload and when it arrived.
type Cache struct {
	mu      sync.RWMutex
	payload []byte
	at      time.Time
}

// Set stores a copy of payload received at the given time.
func (c *Cache) Set(payload []byte, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.payload = bytes.Clone(payload)
	c.at = at
}

// Get returns the cached status only if it is no older than maxAge at now.
func (c *Cache) Get(now time.Time, maxAge time.Duration) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.payload == nil || now.Sub(c.at) > maxAge {
		return nil, false
	}
	return bytes.Clone(c.payload), true
}

// Last returns the cached status regardless of age; it is served unchanged
// while a transfer keeps the machine from answering.
func (c *Cache) Last() ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.payload == nil {
		return nil, false
	}
	return bytes.Clone(c.payload), true
}

// State returns the machine state name from "<State|...>", or "" if unknown.
func (c *Cache) State() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	rest, ok := bytes.CutPrefix(c.payload, []byte("<"))
	if !ok {
		return ""
	}
	end := bytes.IndexAny(rest, "|>")
	if end < 0 {
		return ""
	}
	return string(rest[:end])
}
