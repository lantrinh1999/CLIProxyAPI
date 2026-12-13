package keyshop

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// benchWindow returns a range covering every generated row. The edges sit a
// day outside the data because RFC3339Nano trims trailing fraction zeros, so
// rows like "00:00:00.9Z" sort before "00:00:00Z" by string comparison and an
// exact-start window would drop them.
func benchWindow() (time.Time, time.Time) {
	from := time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC)
	return from, from.Add(48 * time.Hour)
}

// TestUsageStatsSanity300k guards the dashboard aggregation cost on a generated
// 300000-row log, in the style of TestModelUsageColdSanity: the first
// (uncached) full-range call must complete well under the UI timeout and the
// cached repeat must be near-instant. Run with: go test ./keyshop/ -run Sanity300k -v
func TestUsageStatsSanity300k(t *testing.T) {
	if testing.Short() {
		t.Skip("generates a 300000-row database")
	}
	if raceBuild {
		// The 300000-row generation alone costs minutes under the race
		// detector and the wall-clock bounds are meaningless there; the
		// timing is asserted on non-race builds and by the benchmark.
		t.Skip("timing asserts are meaningless under the race detector")
	}
	store, _, _ := buildUsageBenchStore(t)
	from, to := benchWindow()

	start := time.Now()
	first, err := store.UsageStats(from, to, "hour")
	cold := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if first.Summary.Total != 300000 {
		t.Fatalf("cold summary total=%d want 300000", first.Summary.Total)
	}
	t.Logf("cold UsageStats over 300000 rows took %s", cold)
	if raceBuild {
		// Under the race detector the pure-Go SQLite scans run tens of times
		// slower, so only a generous hang guard applies here; the wall-clock
		// bounds below are asserted on non-race builds.
		if cold > 60*time.Second {
			t.Fatalf("cold UsageStats took %s, want <= 60s under the race detector", cold)
		}
	} else if cold > 1500*time.Millisecond {
		t.Fatalf("cold UsageStats took %s, want <= 1.5s", cold)
	}

	start = time.Now()
	cached, err := store.UsageStats(from, to, "hour")
	warm := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if cached.Summary.Total != 300000 {
		t.Fatalf("cached summary total=%d want 300000", cached.Summary.Total)
	}
	t.Logf("cached UsageStats took %s", warm)
	if warm > 50*time.Millisecond {
		t.Fatalf("cached UsageStats took %s, want <= 50ms", warm)
	}
}

// BenchmarkUsageStats300k measures the uncached full-range aggregation over the
// same 300000-row log. The TTL cache is disabled so every iteration computes.
func BenchmarkUsageStats300k(b *testing.B) {
	store, _, _ := buildUsageBenchStore(b)
	store.statsTTL = 0
	from, to := benchWindow()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.UsageStats(from, to, "hour"); err != nil {
			b.Fatal(err)
		}
	}
}

// TestDashboardReadDoesNotBlockWrites proves the two directions the dashboard
// timeout depends on: a read finishes while a write transaction holds the
// database (WAL readers beside the writer), and request writes finish while a
// dashboard read is in flight (the reads no longer hold s.mu or the writer
// connection).
func TestDashboardReadDoesNotBlockWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("generates a 50000-row database")
	}
	store := testStore(t, time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC))
	key, _, err := store.Create(CreateInput{Label: "a"})
	if err != nil {
		t.Fatal(err)
	}
	// Enough rows that one dashboard read outlasts five single-row writes.
	if err := bulkInsertRequests(t, store, key.ID, 50000, 5, time.Date(2026, 10, 17, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	store.statsTTL = 0
	from := time.Date(2026, 10, 17, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)

	// A reader must finish while an uncommitted write transaction is open.
	tx, err := store.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(`INSERT INTO requests (request_id, key_id, model, transport, protocol, status, http_status, latency_ms, ttft_ms, input_tokens, output_tokens, reasoning_tokens, cached_tokens, billed_tokens, requested_at, completed_at, rejection_code)
VALUES ('tx-pending', ?, '', 'http', '', 'pending', 0, 0, 0, 0, 0, 0, 0, 0, ?, ?, '')`, key.ID, store.cfg.Now().UTC().Format(time.RFC3339Nano), store.cfg.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	readDone := make(chan error, 1)
	go func() {
		_, _, _, err := store.AdminRequests(AdminRequestQuery{})
		readDone <- err
	}()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("dashboard read failed while a write transaction was open: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("dashboard read did not finish while a write transaction was open")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// Writes must finish while dashboard reads are still in flight: the reads
	// are several full scans of 300000 rows, the writes are single-row
	// transactions, so the old s.mu ordering would make every write wait for
	// one whole aggregation.
	readErrs := make(chan error, 1)
	go func() {
		for range 4 {
			if _, err := store.UsageStats(from, to, "hour"); err != nil {
				readErrs <- err
				return
			}
		}
		readErrs <- nil
	}()
	writeStart := time.Now()
	for i := range 5 {
		if err := store.RecordRejection(fmt.Sprintf("blocked-write-%d", i), key.ID, "test_code", 429); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	writeElapsed := time.Since(writeStart)
	t.Logf("5 request writes while dashboard reads were in flight took %s", writeElapsed)
	if writeElapsed > 2*time.Second {
		t.Fatalf("5 writes took %s while reads were in flight, want < 2s", writeElapsed)
	}
	if err := <-readErrs; err != nil {
		t.Fatalf("dashboard reads: %v", err)
	}
	// The written rows are visible to the read pool afterwards.
	rows, _, summary, err := store.AdminRequests(AdminRequestQuery{KeyID: key.ID, Status: "rejected"})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Total != 5 || len(rows) != 5 {
		t.Fatalf("rejected rows=%d summary total=%d want 5", len(rows), summary.Total)
	}
}

// TestStatsCacheTTLAndInvalidation drives the dashboard aggregate cache with a
// fake clock: hits within the TTL skip the query, hits after it recompute, a
// zero TTL disables caching, hot store-method writes leave the cache alone,
// and an admin mutation invalidates immediately.
func TestStatsCacheTTLAndInvalidation(t *testing.T) {
	base := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	store := testStore(t, base)
	clock := base
	store.cfg.Now = func() time.Time { return clock }
	key, _, err := store.Create(CreateInput{Label: "a"})
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 10, 17, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	load := func() UsageStats {
		st, err := store.UsageStats(from, to, "hour")
		if err != nil {
			t.Fatal(err)
		}
		return st
	}

	// Direct database writes do not invalidate; they only show up after the
	// TTL, which is how a recompute is detected below.
	insertUsageRow(t, store, usageRow{keyID: key.ID, requestID: "r1", model: "a", billed: 10, at: base})
	if st := load(); st.Summary.Total != 1 {
		t.Fatalf("first call total=%d want 1", st.Summary.Total)
	}
	// Within the TTL the cached value is returned even though the log grew.
	insertUsageRow(t, store, usageRow{keyID: key.ID, requestID: "r2", model: "b", billed: 5, at: base})
	if st := load(); st.Summary.Total != 1 {
		t.Fatalf("cached call total=%d want 1", st.Summary.Total)
	}
	// After the TTL the query runs again and sees the new row.
	clock = base.Add(11 * time.Second)
	if st := load(); st.Summary.Total != 2 {
		t.Fatalf("expired call total=%d want 2", st.Summary.Total)
	}

	// A hot store-method write does not invalidate the cache: the dashboard
	// aggregate may lag up to the TTL on purpose so request writes never pay
	// for a cache wipe.
	clock = base.Add(15 * time.Second)
	if err := store.RecordRejection("r3", key.ID, "test_code", 429); err != nil {
		t.Fatal(err)
	}
	if st := load(); st.Summary.Total != 2 {
		t.Fatalf("hot-write call total=%d want stale 2", st.Summary.Total)
	}
	// After the TTL the recompute sees the hot write.
	clock = base.Add(31 * time.Second)
	if st := load(); st.Summary.Total != 3 || st.Summary.Rejected != 1 {
		t.Fatalf("expired call total=%d rejected=%d want 3/1", st.Summary.Total, st.Summary.Rejected)
	}

	// An admin mutation still invalidates immediately: the cache entry from
	// the hot-write call above expires at +25s, so a recompute at +20s only
	// happens because ResetUsage wiped it.
	clock = base.Add(20 * time.Second)
	if _, err := store.ResetUsage(key.ID); err != nil {
		t.Fatal(err)
	}
	insertUsageRow(t, store, usageRow{keyID: key.ID, requestID: "r6", model: "d", billed: 3, at: base})
	if st := load(); st.Summary.Total != 4 {
		t.Fatalf("invalidated call total=%d want 4", st.Summary.Total)
	}

	// A zero TTL disables caching: a direct write shows up on the next call.
	store.statsTTL = 0
	insertUsageRow(t, store, usageRow{keyID: key.ID, requestID: "r4", model: "c", billed: 7, at: base})
	if st := load(); st.Summary.Total != 5 {
		t.Fatalf("uncached call total=%d want 5", st.Summary.Total)
	}

	// The AdminRequests summary cache behaves the same: hot writes leave it
	// alone, admin mutations invalidate it.
	store.statsTTL = statsCacheTTL
	clock = base.Add(40 * time.Second)
	if _, _, summary, err := store.AdminRequests(AdminRequestQuery{KeyID: key.ID}); err != nil || summary.Total != 5 {
		t.Fatalf("admin requests err=%v total=%d want 5", err, summary.Total)
	}
	if err := store.RecordRejection("r5", key.ID, "test_code", 429); err != nil {
		t.Fatal(err)
	}
	if _, _, summary, err := store.AdminRequests(AdminRequestQuery{KeyID: key.ID}); err != nil || summary.Total != 5 {
		t.Fatalf("hot-write summary err=%v total=%d want stale 5", err, summary.Total)
	}
	if _, err := store.Update(UpdateInput{ID: key.ID, Label: "renamed", LabelSet: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, summary, err := store.AdminRequests(AdminRequestQuery{KeyID: key.ID}); err != nil || summary.Total != 6 {
		t.Fatalf("invalidated summary err=%v total=%d want 6", err, summary.Total)
	}
}

// TestStatsCacheConcurrentLoads exercises the single-flight guard: many
// concurrent loads of one aggregate all get the same computed result. Run with
// -race to check the cache bookkeeping.
func TestStatsCacheConcurrentLoads(t *testing.T) {
	store := testStore(t, time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC))
	key, _, err := store.Create(CreateInput{Label: "a"})
	if err != nil {
		t.Fatal(err)
	}
	insertUsageRow(t, store, usageRow{keyID: key.ID, requestID: "r1", model: "a", billed: 10})
	from := time.Date(2026, 10, 17, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	var wg sync.WaitGroup
	errs := make([]error, 10)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st, err := store.UsageStats(from, to, "hour")
			if err != nil {
				errs[i] = err
				return
			}
			if st.Summary.Total != 1 {
				errs[i] = fmt.Errorf("concurrent load %d got total=%d", i, st.Summary.Total)
			}
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
	}
}

// TestReadOnlyPoolFallback checks that the dashboard reads keep working through
// the primary connection when the read-only pool is unavailable, and that
// opening a pool over a missing file fails.
func TestReadOnlyPoolFallback(t *testing.T) {
	if _, err := openReadOnly(filepath.Join(t.TempDir(), "missing.db")); err == nil {
		t.Fatal("openReadOnly over a missing file must fail")
	}
	store := testStore(t, time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC))
	if store.rdb == nil {
		t.Fatal("a plain store must have a read-only pool")
	}
	key, _, err := store.Create(CreateInput{Label: "a"})
	if err != nil {
		t.Fatal(err)
	}
	insertUsageRow(t, store, usageRow{keyID: key.ID, requestID: "r1", model: "a", billed: 10})

	// Drop the read-only pool and read through the primary connection.
	if err := store.rdb.Close(); err != nil {
		t.Fatal(err)
	}
	store.rdb = nil
	rows, _, summary, err := store.AdminRequests(AdminRequestQuery{KeyID: key.ID})
	if err != nil || len(rows) != 1 || summary.Total != 1 {
		t.Fatalf("fallback admin requests err=%v rows=%d total=%d", err, len(rows), summary.Total)
	}
	from := time.Date(2026, 10, 17, 0, 0, 0, 0, time.UTC)
	st, err := store.UsageStats(from, from.Add(24*time.Hour), "hour")
	if err != nil || st.Summary.Total != 1 {
		t.Fatalf("fallback usage stats err=%v total=%d", err, st.Summary.Total)
	}
}
