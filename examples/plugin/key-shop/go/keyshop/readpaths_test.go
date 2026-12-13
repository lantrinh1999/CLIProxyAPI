package keyshop

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

// seededReadPaths carries what the read-path tests need from the seed.
type seededReadPaths struct {
	store     *Store
	keyID     string
	secret    string
	planID    string
	partnerID string
	ref       string
}

// seedReadPathStore builds a small store with one key, a partner, a group, a
// plan, a minted partner order, a tunnel, request rows and partner-call rows,
// so every dashboard read path has data to scan. It returns the store, the key
// id and the client secret.
func seedReadPathStore(t *testing.T) seededReadPaths {
	t.Helper()
	base := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	store := testStore(t, base)
	key, secret, err := store.Create(CreateInput{Label: "reader", TokenLimit: 1_000_000, TokenLimitSet: true})
	if err != nil {
		t.Fatal(err)
	}
	group, err := store.CreateGroup(GroupInput{Name: "group-a", AllModels: true})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := store.CreatePlan(PlanInput{Name: "plan-a", GroupID: group.ID, TTLSeconds: 24 * 3600, TokenLimit: 1_000_000, Active: true})
	if err != nil {
		t.Fatal(err)
	}
	partner, _, err := store.CreatePartner(PartnerInput{Name: "partner-a", AllowedPlanIDs: []string{plan.ID}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.InsertTunnel(TunnelRow{Name: "tunnel-a", Kind: "quick", TargetURL: "http://127.0.0.1:9"}); err != nil {
		t.Fatal(err)
	}
	if err := bulkInsertRequests(t, store, key.ID, 200, 5, base); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if err := store.RecordPartnerCall(PartnerCall{PartnerID: "partner-a", Op: "mint", HTTPStatus: 200, Ref: fmt.Sprintf("ref-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	ref := "ref-status"
	if _, err := store.PartnerMint(partner.ID, PartnerMintInput{Ref: ref, PlanID: plan.ID, PlanRevision: plan.Revision, Quantity: 1, Secrets: []string{newMintSecret(t)}}); err != nil {
		t.Fatal(err)
	}
	return seededReadPaths{store: store, keyID: key.ID, secret: secret, planID: plan.ID, partnerID: partner.ID, ref: ref}
}

// TestReadPathsRunWhileWriterConnectionIsHeld proves the moved dashboard reads
// never touch the writer connection: the store's single writer connection is
// taken out of the pool, so any read still using it would block forever.
func TestReadPathsRunWhileWriterConnectionIsHeld(t *testing.T) {
	seed := seedReadPathStore(t)
	store, keyID, secret := seed.store, seed.keyID, seed.secret
	conn, err := store.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	errs := make(chan error, 1)
	go func() {
		if _, _, err := store.SessionPage(secret, 10, ""); err != nil {
			errs <- fmt.Errorf("session page: %w", err)
			return
		}
		if _, err := store.StatsSummary(); err != nil {
			errs <- fmt.Errorf("stats summary: %w", err)
			return
		}
		if _, err := store.ModelUsage(keyID); err != nil {
			errs <- fmt.Errorf("model usage: %w", err)
			return
		}
		if _, _, err := store.ListPartnerCalls(PartnerCallQuery{}); err != nil {
			errs <- fmt.Errorf("partner calls: %w", err)
			return
		}
		if _, err := store.ListPartners(); err != nil {
			errs <- fmt.Errorf("list partners: %w", err)
			return
		}
		if _, err := store.ListGroups(); err != nil {
			errs <- fmt.Errorf("list groups: %w", err)
			return
		}
		if _, err := store.ListTunnels(); err != nil {
			errs <- fmt.Errorf("list tunnels: %w", err)
			return
		}
		if _, err := store.ListPlans(); err != nil {
			errs <- fmt.Errorf("list plans: %w", err)
			return
		}
		if _, err := store.GetPlan(seed.planID); err != nil {
			errs <- fmt.Errorf("get plan: %w", err)
			return
		}
		if _, err := store.PartnerStatus(seed.partnerID, seed.ref); err != nil {
			errs <- fmt.Errorf("partner status: %w", err)
			return
		}
		if _, err := store.PartnerRefs(seed.partnerID, PartnerRefsQuery{}); err != nil {
			errs <- fmt.Errorf("partner refs: %w", err)
			return
		}
		if _, _, err := store.RequestsPage(RequestQuery{Limit: 10}); err != nil {
			errs <- fmt.Errorf("requests page: %w", err)
			return
		}
		errs <- nil
	}()
	select {
	case err := <-errs:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a dashboard read blocked while the writer connection was held; it did not use the read-only pool")
	}
}

// TestWritesCompleteWhileDashboardReadIsInFlight saturates the read-only pool
// so a dashboard read is queued and stays in flight with no way to finish, then
// completes request writes. Deterministic: the write never touches the read
// pool, so it cannot depend on the read finishing.
func TestWritesCompleteWhileDashboardReadIsInFlight(t *testing.T) {
	seed := seedReadPathStore(t)
	store, keyID, secret := seed.store, seed.keyID, seed.secret

	// Take every read-only connection out of the pool.
	var conns []*sql.Conn
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		conn, err := store.rdb.Conn(ctx)
		cancel()
		if err != nil {
			break
		}
		conns = append(conns, conn)
	}
	if len(conns) == 0 {
		t.Fatal("could not take any read-only connection")
	}
	release := func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}
	defer release()

	readDone := make(chan error, 1)
	go func() {
		_, _, err := store.SessionPage(secret, 10, "")
		readDone <- err
	}()

	start := time.Now()
	for i := range 5 {
		if err := store.RecordRejection(fmt.Sprintf("blocked-write-%d", i), keyID, "test_code", 429); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("5 writes took %s while a dashboard read was queued, want < 5s", elapsed)
	}
	// Hand the read-only connections back so the queued read can finish.
	release()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("queued dashboard read never finished")
	}
}

// TestSessionPageAndModelUsageMatchLockedPath compares the unlocked read paths
// with the exact queries the old s.mu-locked implementation ran, on the same
// seeded data.
func TestSessionPageAndModelUsageMatchLockedPath(t *testing.T) {
	base := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	store := testStore(t, base)
	key, secret, err := store.Create(CreateInput{Label: "mine", TokenLimit: 1_000_000, TokenLimitSet: true})
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := store.Create(CreateInput{Label: "other", TokenLimit: 1_000_000, TokenLimitSet: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := bulkInsertRequests(t, store, key.ID, 40, 5, base); err != nil {
		t.Fatal(err)
	}
	if err := bulkInsertRequests(t, store, other.ID, 20, 3, base); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Admit(AdmitInput{Secret: secret, RequestID: "pending-1", Path: "/v1/chat/completions"}); err != nil {
		t.Fatal(err)
	}

	// The old locked path: same queries on the writer connection.
	var wantTotal int
	if err := store.db.QueryRow(`SELECT COUNT(1) FROM requests WHERE key_id=?`, key.ID).Scan(&wantTotal); err != nil {
		t.Fatal(err)
	}
	wantRows, err := store.db.Query(`SELECT `+requestColumns+` FROM requests WHERE key_id=? ORDER BY requested_at DESC, request_id DESC LIMIT 31`, key.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantReqs, err := scanRequests(wantRows)
	if err := wantRows.Close(); err != nil {
		t.Fatal(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(wantReqs) > 30 {
		wantReqs = wantReqs[:30]
	}

	session, page, err := store.SessionPage(secret, 30, "")
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != wantTotal {
		t.Fatalf("session total=%d want %d", page.Total, wantTotal)
	}
	if !reflect.DeepEqual(session.Requests, wantReqs) {
		t.Fatalf("session rows differ: got %d rows want %d", len(session.Requests), len(wantReqs))
	}

	wantUsage, err := store.db.Query(`SELECT model, COUNT(1), SUM(input_tokens), SUM(output_tokens), SUM(reasoning_tokens), SUM(cached_tokens), SUM(billed_tokens),
  MIN(requested_at), MAX(requested_at)
FROM requests
WHERE key_id=? AND status NOT IN ('pending','rejected')
GROUP BY model
HAVING SUM(billed_tokens) > 0
ORDER BY SUM(billed_tokens) DESC, model ASC
LIMIT ?`, key.ID, modelUsageLimit)
	if err != nil {
		t.Fatal(err)
	}
	var wantItems []ModelUsage
	for wantUsage.Next() {
		var item ModelUsage
		var first, last string
		if err := wantUsage.Scan(&item.Model, &item.Requests, &item.InputTokens, &item.OutputTokens, &item.ReasoningTokens, &item.CachedTokens, &item.TotalTokens, &first, &last); err != nil {
			t.Fatal(err)
		}
		item.FirstUsedAt = parseTime(first).UTC().Format(time.RFC3339Nano)
		item.LastUsedAt = parseTime(last).UTC().Format(time.RFC3339Nano)
		wantItems = append(wantItems, item)
	}
	if err := wantUsage.Err(); err != nil {
		t.Fatal(err)
	}
	if err := wantUsage.Close(); err != nil {
		t.Fatal(err)
	}
	gotItems, err := store.computeModelUsage(key.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotItems, wantItems) {
		t.Fatalf("model usage differs: got %+v want %+v", gotItems, wantItems)
	}
}

// buildReadPathBenchStore mirrors buildUsageBenchStore (100000 rows for the
// measured key, 200000 for a second key) and keeps the client secret plus a
// partner-call log for the four dashboard endpoints.
func buildReadPathBenchStore(tb testing.TB) (*Store, string, string) {
	tb.Helper()
	store, err := Open(Config{
		DataFile:     filepath.Join(tb.TempDir(), "key-shop.db"),
		DefaultTTL:   168 * time.Hour,
		DefaultLimit: 100_000_000,
		Now:          func() time.Time { return time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	key, secret, err := store.Create(CreateInput{Label: "heavy"})
	if err != nil {
		tb.Fatal(err)
	}
	others, _, err := store.Create(CreateInput{Label: "others"})
	if err != nil {
		tb.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := bulkInsertRequests(tb, store, key.ID, 100000, 12, base); err != nil {
		tb.Fatal(err)
	}
	if err := bulkInsertRequests(tb, store, others.ID, 200000, 20, base); err != nil {
		tb.Fatal(err)
	}
	for i := range 2000 {
		if err := store.RecordPartnerCall(PartnerCall{PartnerID: "p-bench", Op: "mint", HTTPStatus: 200, Ref: fmt.Sprintf("ref-%06d", i)}); err != nil {
			tb.Fatal(err)
		}
	}
	return store, key.ID, secret
}

// TestReadPathEndpointsSanity300k times the four dashboard endpoints the UI
// opens on the synthetic 300000-row store, cold and with a read loop running in
// the background. The timings are the port's before/after report; only a hang
// guard is asserted. Run with: go test ./keyshop/ -run Sanity300kReadPaths -v
func TestReadPathEndpointsSanity300k(t *testing.T) {
	if testing.Short() {
		t.Skip("generates a 300000-row database")
	}
	if raceBuild {
		// Row generation and the full scans cost minutes under the race
		// detector and the timings are meaningless there.
		t.Skip("timings are meaningless under the race detector")
	}
	store, keyID, secret := buildReadPathBenchStore(t)
	from, to := benchWindow()

	measure := func(name string, call func() error) {
		t.Helper()
		start := time.Now()
		if err := call(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		elapsed := time.Since(start)
		t.Logf("%s took %s", name, elapsed)
		if elapsed > 30*time.Second {
			t.Fatalf("%s took %s, hang guard is 30s", name, elapsed)
		}
	}
	measure("stats_usage_cold", func() error {
		_, err := store.UsageStats(from, to, "hour")
		return err
	})
	measure("session_page", func() error {
		_, _, err := store.SessionPage(secret, 25, "")
		return err
	})
	measure("requests_page1", func() error {
		_, _, _, err := store.AdminRequests(AdminRequestQuery{Limit: 25})
		return err
	})
	measure("partner_calls", func() error {
		_, _, err := store.ListPartnerCalls(PartnerCallQuery{Limit: 25})
		return err
	})
	measure("stats_summary", func() error {
		_, err := store.StatsSummary()
		return err
	})
	measure("model_usage_cold", func() error {
		_, err := store.ModelUsage(keyID)
		return err
	})

	// With dashboard reads looping in the background, request writes must
	// still complete: this is the direction the UI timeout depends on. The
	// loop cycles the session page, the model-usage aggregation and the
	// usage stats, which is what a dashboard load keeps open.
	store.statsTTL = 0
	stop := make(chan struct{})
	var readLoop sync.WaitGroup
	readLoop.Add(1)
	go func() {
		defer readLoop.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			switch i % 3 {
			case 0:
				if _, err := store.UsageStats(from, to, "hour"); err != nil {
					t.Errorf("background usage stats: %v", err)
					return
				}
			case 1:
				if _, _, err := store.SessionPage(secret, 25, ""); err != nil {
					t.Errorf("background session page: %v", err)
					return
				}
			case 2:
				if _, err := store.computeModelUsage(keyID); err != nil {
					t.Errorf("background model usage: %v", err)
					return
				}
			}
		}
	}()
	start := time.Now()
	for i := range 20 {
		if err := store.RecordRejection(fmt.Sprintf("concurrent-write-%d", i), keyID, "test_code", 429); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	writeElapsed := time.Since(start)
	close(stop)
	readLoop.Wait()
	t.Logf("20 request writes while usage-stats reads looped took %s", writeElapsed)
	if writeElapsed > 30*time.Second {
		t.Fatalf("20 writes took %s while reads looped, hang guard is 30s", writeElapsed)
	}
}

// storedPartnerLastUsedAt reads the raw last_used_at column off the writer
// connection, so the assertions see what AuthenticatePartner actually wrote.
func storedPartnerLastUsedAt(t *testing.T, s *Store, id string) time.Time {
	t.Helper()
	var at string
	if err := s.db.QueryRow(`SELECT last_used_at FROM partners WHERE id=?`, id).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return parseTime(at).UTC()
}

// TestAuthenticatePartnerStampThrottle proves the stamp costs a writer round
// trip at most once per interval: it stamps on the first call, skips inside
// lastUsedStampInterval (returning the stored value and leaving the row
// untouched) and stamps again once the interval has passed.
func TestAuthenticatePartnerStampThrottle(t *testing.T) {
	f := newPartnerFixture(t)
	base := f.clock.Now().UTC()

	partner, err := f.store.AuthenticatePartner(f.secret)
	if err != nil {
		t.Fatal(err)
	}
	if partner.LastUsedAt == nil || !partner.LastUsedAt.Equal(base) {
		t.Fatalf("first call must stamp now, got %v want %v", partner.LastUsedAt, base)
	}
	if got := storedPartnerLastUsedAt(t, f.store, partner.ID); !got.Equal(base) {
		t.Fatalf("row stamp after first call = %v want %v", got, base)
	}

	f.clock.Add(30 * time.Second)
	partner, err = f.store.AuthenticatePartner(f.secret)
	if err != nil {
		t.Fatal(err)
	}
	if partner.LastUsedAt == nil || !partner.LastUsedAt.Equal(base) {
		t.Fatalf("within the interval the stored stamp must be returned unchanged, got %v want %v", partner.LastUsedAt, base)
	}
	if got := storedPartnerLastUsedAt(t, f.store, partner.ID); !got.Equal(base) {
		t.Fatalf("row must not change inside the interval, got %v want %v", got, base)
	}

	f.clock.Add(31 * time.Second)
	want := base.Add(61 * time.Second)
	partner, err = f.store.AuthenticatePartner(f.secret)
	if err != nil {
		t.Fatal(err)
	}
	if partner.LastUsedAt == nil || !partner.LastUsedAt.Equal(want) {
		t.Fatalf("after the interval the stamp must refresh, got %v want %v", partner.LastUsedAt, want)
	}
	if got := storedPartnerLastUsedAt(t, f.store, partner.ID); !got.Equal(want) {
		t.Fatalf("row stamp after the interval = %v want %v", got, want)
	}
}

// TestAuthenticatePartnerDisabledStampThrottle proves a disabled partner still
// gets ErrPartnerDisabled and is still stamped, under the same throttle.
func TestAuthenticatePartnerDisabledStampThrottle(t *testing.T) {
	f := newPartnerFixture(t)
	if _, err := f.store.UpdatePartner(f.partner.ID, PartnerUpdate{Status: "disabled", StatusSet: true}); err != nil {
		t.Fatal(err)
	}
	base := f.clock.Now().UTC()

	partner, err := f.store.AuthenticatePartner(f.secret)
	if !errors.Is(err, ErrPartnerDisabled) {
		t.Fatalf("disabled partner: got %v want ErrPartnerDisabled", err)
	}
	if got := storedPartnerLastUsedAt(t, f.store, partner.ID); !got.Equal(base) {
		t.Fatalf("disabled partner must still be stamped, got %v want %v", got, base)
	}

	f.clock.Add(30 * time.Second)
	partner, err = f.store.AuthenticatePartner(f.secret)
	if !errors.Is(err, ErrPartnerDisabled) {
		t.Fatalf("disabled partner: got %v want ErrPartnerDisabled", err)
	}
	if partner.LastUsedAt == nil || !partner.LastUsedAt.Equal(base) {
		t.Fatalf("within the interval the stored stamp must be returned unchanged, got %v want %v", partner.LastUsedAt, base)
	}
	if got := storedPartnerLastUsedAt(t, f.store, partner.ID); !got.Equal(base) {
		t.Fatalf("row must not change inside the interval, got %v want %v", got, base)
	}

	f.clock.Add(31 * time.Second)
	want := base.Add(61 * time.Second)
	partner, err = f.store.AuthenticatePartner(f.secret)
	if !errors.Is(err, ErrPartnerDisabled) {
		t.Fatalf("disabled partner: got %v want ErrPartnerDisabled", err)
	}
	if got := storedPartnerLastUsedAt(t, f.store, partner.ID); !got.Equal(want) {
		t.Fatalf("row stamp after the interval = %v want %v", got, want)
	}
}
