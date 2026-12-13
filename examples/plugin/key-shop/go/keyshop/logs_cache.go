package keyshop

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

// statsCacheTTL is how long a computed dashboard aggregate stays cached. Hot
// request writes (admit, rejection, usage notes, finalize, sweeps) no longer
// wipe the cache, so dashboard aggregates may lag up to the TTL; billing and
// quota numbers never do, because they read keys.tokens_used transactionally.
// Admin mutations (key update, reset, delete, group changes) still invalidate
// immediately. statsTTL is a field so tests can disable caching with 0.
const statsCacheTTL = 10 * time.Second

// statsCacheMax bounds the cache; when exceeded it is cleared wholesale.
const statsCacheMax = 256

// statsEntry is one cached dashboard aggregate with its expiry.
type statsEntry struct {
	value     any
	expiresAt time.Time
}

// statsFlight lets concurrent loads of one aggregate share a single query.
type statsFlight struct {
	done  chan struct{}
	value any
	err   error
}

// cachedStats returns the cached aggregate for key when it is fresh, joins the
// in-flight load for the same key when one is running, and otherwise runs load
// once and publishes the result. A zero or negative s.statsTTL disables the
// cache and every call runs load.
func cachedStats[T any](s *Store, key string, load func() (T, error)) (T, error) {
	if s.statsTTL <= 0 {
		return load()
	}
	now := s.cfg.Now()
	s.statsMu.Lock()
	if entry, ok := s.statsCache[key]; ok && now.Before(entry.expiresAt) {
		value, _ := entry.value.(T)
		s.statsMu.Unlock()
		return value, nil
	}
	if flight, ok := s.statsFlights[key]; ok {
		// Another goroutine is already computing this aggregate; share it.
		s.statsMu.Unlock()
		<-flight.done
		value, _ := flight.value.(T)
		return value, flight.err
	}
	flight := &statsFlight{done: make(chan struct{})}
	s.statsFlights[key] = flight
	s.statsMu.Unlock()

	value, err := load()

	s.statsMu.Lock()
	delete(s.statsFlights, key)
	if err == nil {
		if len(s.statsCache) >= statsCacheMax {
			// Bounded size: drop the whole cache instead of tracking ages.
			s.statsCache = map[string]statsEntry{}
		}
		s.statsCache[key] = statsEntry{value: value, expiresAt: now.Add(s.statsTTL)}
	}
	s.statsMu.Unlock()
	// Publish the result before closing the flight so waiters waking on the
	// channel never race with these writes.
	flight.value = value
	flight.err = err
	close(flight.done)
	return value, err
}

// invalidateStats drops every cached dashboard aggregate after a write changed
// the requests table, so tests and admin actions always see fresh data.
func (s *Store) invalidateStats() {
	s.statsMu.Lock()
	s.statsCache = map[string]statsEntry{}
	s.statsMu.Unlock()
}

// statsCacheKey builds a cache key from a kind tag and the key parts. Cursor
// paging never reaches the key because page cursors are only applied to the
// page query, not the summary filter.
func statsCacheKey(kind string, parts ...any) string {
	var b strings.Builder
	b.WriteString(kind)
	for _, part := range parts {
		fmt.Fprintf(&b, "\x00%v", part)
	}
	return b.String()
}

// openReadOnly opens the SQLite file through a separate read-only connection
// pool. WAL mode (set on the primary connection) lets these readers run beside
// the single writer, with a busy timeout in case the file is momentarily
// unrecoverable.
func openReadOnly(path string) (*sql.DB, error) {
	// URI paths use forward slashes on every platform.
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}
