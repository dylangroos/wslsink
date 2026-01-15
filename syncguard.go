package main

import (
	"sync"
	"time"
)

// SyncGuard tracks files currently being synced to prevent infinite loops.
// When we sync a file from A to B, B's watcher will see the change.
// The guard prevents that event from being synced back to A.
type SyncGuard struct {
	mu       sync.RWMutex
	inflight map[string]time.Time // relPath -> expiry time
	ttl      time.Duration
}

func NewSyncGuard(ttl time.Duration) *SyncGuard {
	return &SyncGuard{
		inflight: make(map[string]time.Time),
		ttl:      ttl,
	}
}

// MarkSyncing marks a file as being synced. Events for this file
// will be ignored until TTL expires.
func (g *SyncGuard) MarkSyncing(relPath string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inflight[relPath] = time.Now().Add(g.ttl)
}

// ShouldIgnore returns true if an event for this path should be
// ignored because we recently synced this file.
func (g *SyncGuard) ShouldIgnore(relPath string) bool {
	g.mu.RLock()
	expiry, exists := g.inflight[relPath]
	g.mu.RUnlock()

	if !exists {
		return false
	}

	if time.Now().After(expiry) {
		// TTL expired, clean up and allow the event
		g.mu.Lock()
		delete(g.inflight, relPath)
		g.mu.Unlock()
		return false
	}

	return true // Still in grace period, ignore this event
}

// Cleanup removes expired entries (call periodically to prevent memory leaks)
func (g *SyncGuard) Cleanup() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	for path, expiry := range g.inflight {
		if now.After(expiry) {
			delete(g.inflight, path)
		}
	}
}
