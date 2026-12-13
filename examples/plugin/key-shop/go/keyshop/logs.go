package keyshop

import (
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// AdminRequest is a request row joined with the key, customer and group that made it.
// It carries upstream account details, so it is only returned to the operator.
type AdminRequest struct {
	RequestID      string    `json:"request_id"`
	KeyID          string    `json:"key_id"`
	KeyLabel       string    `json:"key_label"`
	KeyDisplay     string    `json:"key_display"`
	Customer       string    `json:"customer"`
	GroupID        string    `json:"group_id"`
	GroupName      string    `json:"group_name"`
	Model          string    `json:"model"`
	RequestedModel string    `json:"requested_model"`
	Transport      string    `json:"transport"`
	Protocol       string    `json:"protocol"`
	Status         string    `json:"status"`
	HTTPStatus     int       `json:"http_status"`
	RejectionCode  string    `json:"rejection_code"`
	LatencyMs      int64     `json:"latency_ms"`
	TTFTMs         int64     `json:"ttft_ms"`
	TokPerSec      *float64  `json:"tok_per_s"`
	Input          int64     `json:"input"`
	Output         int64     `json:"output"`
	Reasoning      int64     `json:"reasoning"`
	Cached         int64     `json:"cached"`
	Billed         int64     `json:"billed"`
	Provider       string    `json:"provider"`
	AuthID         string    `json:"auth_id"`
	AuthIndex      string    `json:"auth_index"`
	AuthType       string    `json:"auth_type"`
	Effort         string    `json:"effort"`
	ServiceTier    string    `json:"service_tier"`
	RequestedAt    time.Time `json:"requested_at"`
	CompletedAt    time.Time `json:"completed_at"`
}

// AdminRequestQuery filters the operator request log. Empty fields do not filter.
type AdminRequestQuery struct {
	KeyID, Customer, GroupID, Status string
	Model, Account, Effort, Code     string
	Search                           string
	From, To                         time.Time
	Limit                            int
	Cursor                           string
}

// RequestSummary aggregates every row that matches the filter, not only the current page.
type RequestSummary struct {
	Total        int64   `json:"total"`
	Succeeded    int64   `json:"succeeded"`
	Failed       int64   `json:"failed"`
	Canceled     int64   `json:"canceled"`
	Rejected     int64   `json:"rejected"`
	Input        int64   `json:"input"`
	Output       int64   `json:"output"`
	Reasoning    int64   `json:"reasoning"`
	Cached       int64   `json:"cached"`
	Billed       int64   `json:"billed"`
	AvgLatencyMs float64 `json:"avg_latency_ms"`
	AvgTTFTMs    float64 `json:"avg_ttft_ms"`
	ErrorRate    float64 `json:"error_rate"`
}

const adminRequestFrom = ` FROM requests r
LEFT JOIN keys k ON k.id = r.key_id
LEFT JOIN model_groups g ON g.id = k.group_id`

// adminAggregateFrom serves the dashboard aggregate queries: the join to
// model_groups is only needed for the group name on the page query.
const adminAggregateFrom = ` FROM requests r
LEFT JOIN keys k ON k.id = r.key_id`

// aggregateFrom returns the FROM clause for an aggregate over one filter. The
// join to keys is only needed when the filter references its columns (customer,
// group, search); without a filter on keys the unjoined scan is several times
// cheaper, which dominates the dashboard cost.
func aggregateFrom(where string) string {
	if strings.Contains(where, "k.") {
		return adminAggregateFrom
	}
	return " FROM requests r "
}

func (q AdminRequestQuery) where() (string, []any) {
	where := ` WHERE 1=1`
	var args []any
	add := func(clause string, values ...any) {
		where += ` AND ` + clause
		args = append(args, values...)
	}
	if q.KeyID != "" {
		add(`r.key_id=?`, q.KeyID)
	}
	if q.Customer != "" {
		add(`k.customer LIKE ?`, like(q.Customer))
	}
	if q.GroupID != "" {
		add(`k.group_id=?`, q.GroupID)
	}
	if q.Status != "" {
		add(`r.status=?`, q.Status)
	}
	if q.Model != "" {
		add(`(r.model=? OR r.requested_model=?)`, q.Model, q.Model)
	}
	if q.Account != "" {
		add(`(r.auth_id LIKE ? OR r.auth_index LIKE ?)`, like(q.Account), like(q.Account))
	}
	if q.Effort != "" {
		add(`r.effort=?`, q.Effort)
	}
	if q.Code != "" {
		add(`r.rejection_code=?`, q.Code)
	}
	if !q.From.IsZero() {
		add(`r.requested_at>=?`, q.From.UTC().Format(time.RFC3339Nano))
	}
	if !q.To.IsZero() {
		add(`r.requested_at<=?`, q.To.UTC().Format(time.RFC3339Nano))
	}
	if q.Search != "" {
		p := like(q.Search)
		add(`(r.request_id LIKE ? OR r.model LIKE ? OR r.requested_model LIKE ? OR k.label LIKE ? OR k.customer LIKE ? OR k.id LIKE ?)`, p, p, p, p, p, p)
	}
	return where, args
}

func tokPerSec(output, latencyMs, ttftMs int64) *float64 {
	if output <= 0 || latencyMs <= 0 {
		return nil
	}
	window := latencyMs
	// A non-stream response often records TTFT one millisecond under latency.
	// That is not a generation window; dividing by it reports tens of thousands of tok/s.
	if ttftMs > 0 && ttftMs < latencyMs && (latencyMs-ttftMs)*20 >= latencyMs {
		window = latencyMs - ttftMs
	}
	value := float64(output) / (float64(window) / 1000)
	return &value
}

// AdminRequests returns one page of the operator request log plus a summary of
// the whole filter. It reads through the read-only pool and never takes s.mu,
// so a slow dashboard load cannot block request writes.
func (s *Store) AdminRequests(q AdminRequestQuery) ([]AdminRequest, PageInfo, RequestSummary, error) {
	db := s.readDB()
	limit := q.Limit
	if limit <= 0 {
		limit = 25
	}
	if limit > 100 {
		limit = 100
	}
	cursorTime, cursorID, err := decodeCursor(q.Cursor)
	if err != nil {
		return nil, PageInfo{}, RequestSummary{}, err
	}
	where, args := q.where()
	summary, err := s.requestSummaryOn(db, where, args)
	if err != nil {
		return nil, PageInfo{}, RequestSummary{}, err
	}
	query := `SELECT r.request_id, r.key_id, COALESCE(k.label,''), COALESCE(k.display_prefix,''), COALESCE(k.display_last4,''), COALESCE(k.customer,''), COALESCE(k.group_id,''), COALESCE(g.name,''),
r.model, r.requested_model, r.transport, r.protocol, r.status, r.http_status, r.rejection_code, r.latency_ms, r.ttft_ms,
r.input_tokens, r.output_tokens, r.reasoning_tokens, r.cached_tokens, r.billed_tokens,
r.provider, r.auth_id, r.auth_index, r.auth_type, r.effort, r.service_tier, r.requested_at, r.completed_at` + adminRequestFrom + where
	pageArgs := append([]any{}, args...)
	if cursorTime != "" {
		query += ` AND (r.requested_at < ? OR (r.requested_at = ? AND r.request_id < ?))`
		pageArgs = append(pageArgs, cursorTime, cursorTime, cursorID)
	}
	query += ` ORDER BY r.requested_at DESC, r.request_id DESC LIMIT ?`
	pageArgs = append(pageArgs, limit+1)
	rows, err := db.Query(query, pageArgs...)
	if err != nil {
		return nil, PageInfo{}, RequestSummary{}, err
	}
	defer rows.Close()
	items := []AdminRequest{}
	for rows.Next() {
		var item AdminRequest
		var prefix, last4, requested, completed string
		if err = rows.Scan(&item.RequestID, &item.KeyID, &item.KeyLabel, &prefix, &last4, &item.Customer, &item.GroupID, &item.GroupName,
			&item.Model, &item.RequestedModel, &item.Transport, &item.Protocol, &item.Status, &item.HTTPStatus, &item.RejectionCode, &item.LatencyMs, &item.TTFTMs,
			&item.Input, &item.Output, &item.Reasoning, &item.Cached, &item.Billed,
			&item.Provider, &item.AuthID, &item.AuthIndex, &item.AuthType, &item.Effort, &item.ServiceTier, &requested, &completed); err != nil {
			return nil, PageInfo{}, RequestSummary{}, err
		}
		if prefix != "" {
			item.KeyDisplay = Display(prefix, last4)
		}
		item.RequestedAt = parseTime(requested)
		item.CompletedAt = parseTime(completed)
		item.TokPerSec = tokPerSec(item.Output, item.LatencyMs, item.TTFTMs)
		items = append(items, item)
	}
	if err = rows.Err(); err != nil {
		return nil, PageInfo{}, RequestSummary{}, err
	}
	page := PageInfo{Total: int(summary.Total)}
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		page.NextCursor = encodeCursor(last.RequestedAt, last.RequestID)
		page.HasMore = true
	}
	return items, page, summary, nil
}

// requestSummaryOn returns the aggregate over one filter, memoized for
// statsCacheTTL so paging through one filter reuses the full-log COUNT/SUM.
func (s *Store) requestSummaryOn(db *sql.DB, where string, args []any) (RequestSummary, error) {
	return cachedStats(s, statsCacheKey("summary", where, args), func() (RequestSummary, error) {
		return s.computeSummary(db, where, args)
	})
}

func (s *Store) computeSummary(db *sql.DB, where string, args []any) (RequestSummary, error) {
	var out RequestSummary
	var latencyN, ttftN int64
	var latencySum, ttftSum int64
	err := db.QueryRow(`SELECT COUNT(1),
COALESCE(SUM(CASE WHEN r.status='succeeded' THEN 1 ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.status='failed' THEN 1 ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.status IN ('canceled','cancelled') THEN 1 ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.status='rejected' THEN 1 ELSE 0 END),0),
COALESCE(SUM(r.input_tokens),0), COALESCE(SUM(r.output_tokens),0), COALESCE(SUM(r.reasoning_tokens),0), COALESCE(SUM(r.cached_tokens),0), COALESCE(SUM(r.billed_tokens),0),
COALESCE(SUM(CASE WHEN r.latency_ms>0 THEN r.latency_ms ELSE 0 END),0), COALESCE(SUM(CASE WHEN r.latency_ms>0 THEN 1 ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.ttft_ms>0 THEN r.ttft_ms ELSE 0 END),0), COALESCE(SUM(CASE WHEN r.ttft_ms>0 THEN 1 ELSE 0 END),0)`+aggregateFrom(where)+where, args...).
		Scan(&out.Total, &out.Succeeded, &out.Failed, &out.Canceled, &out.Rejected, &out.Input, &out.Output, &out.Reasoning, &out.Cached, &out.Billed,
			&latencySum, &latencyN, &ttftSum, &ttftN)
	if err != nil {
		return RequestSummary{}, err
	}
	if latencyN > 0 {
		out.AvgLatencyMs = float64(latencySum) / float64(latencyN)
	}
	if ttftN > 0 {
		out.AvgTTFTMs = float64(ttftSum) / float64(ttftN)
	}
	if done := out.Succeeded + out.Failed; done > 0 {
		out.ErrorRate = float64(out.Failed) / float64(done)
	}
	return out, nil
}

// UsageBucket is one point of the usage time series.
type UsageBucket struct {
	Start     string `json:"start"`
	Requests  int64  `json:"requests"`
	Succeeded int64  `json:"succeeded"`
	Failed    int64  `json:"failed"`
	Rejected  int64  `json:"rejected"`
	Canceled  int64  `json:"canceled"`
	Input     int64  `json:"input"`
	Output    int64  `json:"output"`
	Billed    int64  `json:"billed"`
}

// UsageRank is one row of a top-N table.
type UsageRank struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	Detail   string `json:"detail,omitempty"`
	Requests int64  `json:"requests"`
	Billed   int64  `json:"billed"`
}

// LatencyStats holds percentiles for succeeded requests, in milliseconds.
type LatencyStats struct {
	LatencyP50 int64 `json:"latency_p50"`
	LatencyP95 int64 `json:"latency_p95"`
	TTFTP50    int64 `json:"ttft_p50"`
	TTFTP95    int64 `json:"ttft_p95"`
}

type UsageStats struct {
	From          string         `json:"from"`
	To            string         `json:"to"`
	Bucket        string         `json:"bucket"`
	Summary       RequestSummary `json:"summary"`
	Series        []UsageBucket  `json:"series"`
	TopModels     []UsageRank    `json:"top_models"`
	TopKeys       []UsageRank    `json:"top_keys"`
	TopCustomers  []UsageRank    `json:"top_customers"`
	TopAccounts   []UsageRank    `json:"top_accounts"`
	Latency       LatencyStats   `json:"latency"`
	CacheHitRatio float64        `json:"cache_hit_ratio"`
}

const topLimit = 8

// UsageStats aggregates the request log for the dashboard. bucket is "hour" or
// "day". The result is memoized for statsCacheTTL; a "now" window is truncated
// to the minute so repeated dashboard polls share one cache entry. The From/To
// response fields report the exact window that was aggregated.
func (s *Store) UsageStats(from, to time.Time, bucket string) (UsageStats, error) {
	if to.IsZero() {
		to = s.cfg.Now().UTC().Truncate(time.Minute)
	}
	if from.IsZero() {
		from = to.Add(-24 * time.Hour)
	}
	width := 13 // "2006-01-02T15"
	if bucket != "hour" {
		bucket, width = "day", 10
	}
	key := statsCacheKey("usage:"+bucket, from.UTC().Format(time.RFC3339Nano), to.UTC().Format(time.RFC3339Nano))
	return cachedStats(s, key, func() (UsageStats, error) {
		return s.computeUsageStats(s.readDB(), from, to, bucket, width)
	})
}

// computeUsageStats runs the full aggregation in six independent scans of the
// same window: one combined query builds both the per-bucket series and the
// whole-window summary, four grouped scans build the top tables, and the
// latency percentiles come from a single column scan (see latency). All six
// run across the read pool's two connections at once, so the wall cost is
// about half the total scan work.
func (s *Store) computeUsageStats(db *sql.DB, from, to time.Time, bucket string, width int) (UsageStats, error) {
	out := UsageStats{From: from.UTC().Format(time.RFC3339), To: to.UTC().Format(time.RFC3339), Bucket: bucket}
	q := AdminRequestQuery{From: from, To: to}
	where, args := q.where()
	var summaryPart UsageStats
	tops := make([][]UsageRank, 4)
	lat := LatencyStats{}
	jobErrs := make([]error, 6)
	var jobs sync.WaitGroup
	jobs.Add(6)
	go func() {
		defer jobs.Done()
		summaryPart, jobErrs[0] = s.loadSummarySeries(db, where, args, width)
	}()
	go func() {
		defer jobs.Done()
		tops[0], jobErrs[1] = s.rank(db, aggregateFrom(where), `CASE WHEN r.model='' THEN r.requested_model ELSE r.model END`, `''`, where, args)
	}()
	go func() {
		defer jobs.Done()
		tops[1], jobErrs[2] = s.rank(db, adminAggregateFrom, `r.key_id`, `COALESCE(MAX(k.customer),'')`, where, args, `COALESCE(MAX(k.label), r.key_id)`)
	}()
	go func() {
		defer jobs.Done()
		tops[2], jobErrs[3] = s.rank(db, adminAggregateFrom, `COALESCE(k.customer,'')`, `''`, where+` AND COALESCE(k.customer,'')<>''`, args)
	}()
	go func() {
		defer jobs.Done()
		tops[3], jobErrs[4] = s.rank(db, aggregateFrom(where), `r.auth_id`, `COALESCE(MAX(r.provider),'')`, where+` AND r.auth_id<>''`, args)
	}()
	go func() {
		defer jobs.Done()
		lat, jobErrs[5] = s.latency(db, where, args)
	}()
	jobs.Wait()
	for _, jobErr := range jobErrs {
		if jobErr != nil {
			return UsageStats{}, jobErr
		}
	}
	out.Summary, out.Series = summaryPart.Summary, summaryPart.Series
	out.TopModels, out.TopKeys, out.TopCustomers, out.TopAccounts = tops[0], tops[1], tops[2], tops[3]
	out.Latency = lat
	if out.Summary.Input > 0 {
		out.CacheHitRatio = float64(out.Summary.Cached) / float64(out.Summary.Input)
	}
	return out, nil
}

// loadSummarySeries builds the per-bucket series and the whole-window summary
// from one grouped scan. Every requests row has a non-empty requested_at, so
// each row lands in exactly one bucket and summing the buckets reproduces the
// summary exactly, including the latency averages and the reasoning/cached
// token sums that ride along in the same scan.
func (s *Store) loadSummarySeries(db *sql.DB, where string, args []any, width int) (UsageStats, error) {
	var out UsageStats
	var latencyTotal, latencyCount, ttftTotal, ttftCount int64
	var reasoningSum, cachedSum int64
	rows, err := db.Query(`SELECT substr(r.requested_at,1,`+strconv.Itoa(width)+`) AS b, COUNT(1),
SUM(CASE WHEN r.status='succeeded' THEN 1 ELSE 0 END), SUM(CASE WHEN r.status='failed' THEN 1 ELSE 0 END),
SUM(CASE WHEN r.status='rejected' THEN 1 ELSE 0 END), SUM(CASE WHEN r.status IN ('canceled','cancelled') THEN 1 ELSE 0 END),
SUM(r.input_tokens), SUM(r.output_tokens), SUM(r.reasoning_tokens), SUM(r.cached_tokens), SUM(r.billed_tokens),
COALESCE(SUM(CASE WHEN r.latency_ms>0 THEN r.latency_ms ELSE 0 END),0), COALESCE(SUM(CASE WHEN r.latency_ms>0 THEN 1 ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.ttft_ms>0 THEN r.ttft_ms ELSE 0 END),0), COALESCE(SUM(CASE WHEN r.ttft_ms>0 THEN 1 ELSE 0 END),0)`+aggregateFrom(where)+where+` GROUP BY b ORDER BY b`, args...)
	if err != nil {
		return UsageStats{}, err
	}
	out.Series = []UsageBucket{}
	for rows.Next() {
		var item UsageBucket
		var reasoning, cached, latencySum, latencyN, ttftSum, ttftN int64
		if err = rows.Scan(&item.Start, &item.Requests, &item.Succeeded, &item.Failed, &item.Rejected, &item.Canceled, &item.Input, &item.Output, &reasoning, &cached, &item.Billed,
			&latencySum, &latencyN, &ttftSum, &ttftN); err != nil {
			_ = rows.Close()
			return UsageStats{}, err
		}
		if width == 13 {
			item.Start += ":00:00Z"
		} else {
			item.Start += "T00:00:00Z"
		}
		out.Series = append(out.Series, item)
		reasoningSum += reasoning
		cachedSum += cached
		latencyTotal += latencySum
		latencyCount += latencyN
		ttftTotal += ttftSum
		ttftCount += ttftN
	}
	if err = rows.Close(); err != nil {
		return UsageStats{}, err
	}
	if err = rows.Err(); err != nil {
		return UsageStats{}, err
	}
	for _, item := range out.Series {
		out.Summary.Total += item.Requests
		out.Summary.Succeeded += item.Succeeded
		out.Summary.Failed += item.Failed
		out.Summary.Rejected += item.Rejected
		out.Summary.Canceled += item.Canceled
		out.Summary.Input += item.Input
		out.Summary.Output += item.Output
		out.Summary.Billed += item.Billed
	}
	out.Summary.Reasoning = reasoningSum
	out.Summary.Cached = cachedSum
	out.Summary.AvgLatencyMs = avgRatio(latencyTotal, latencyCount)
	out.Summary.AvgTTFTMs = avgRatio(ttftTotal, ttftCount)
	if done := out.Summary.Succeeded + out.Summary.Failed; done > 0 {
		out.Summary.ErrorRate = float64(out.Summary.Failed) / float64(done)
	}
	return out, nil
}

// avgRatio is sum/n guarded for n == 0.
func avgRatio(sum, n int64) float64 {
	if n <= 0 {
		return 0
	}
	return float64(sum) / float64(n)
}

func (s *Store) rank(db *sql.DB, from, idExpr, detailExpr, where string, args []any, labelExpr ...string) ([]UsageRank, error) {
	label := idExpr
	if len(labelExpr) > 0 {
		label = labelExpr[0]
	}
	rows, err := db.Query(`SELECT `+idExpr+` AS rank_id, `+label+`, `+detailExpr+`, COUNT(1) AS n, COALESCE(SUM(r.billed_tokens),0)`+from+where+
		` AND `+idExpr+` <> '' GROUP BY rank_id ORDER BY n DESC, rank_id LIMIT `+strconv.Itoa(topLimit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UsageRank{}
	for rows.Next() {
		var item UsageRank
		if err = rows.Scan(&item.ID, &item.Label, &item.Detail, &item.Requests, &item.Billed); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// latency computes the nearest-rank percentiles over succeeded requests. One
// scan selects the two latency columns and the percentiles are computed in Go:
// the previous implementation ran a COUNT plus an ORDER BY..OFFSET full sort
// per percentile (8 full-log scans), while one scan keeps the result exact.
func (s *Store) latency(db *sql.DB, where string, args []any) (LatencyStats, error) {
	filter := where + ` AND r.status='succeeded' AND (r.latency_ms>0 OR r.ttft_ms>0)`
	rows, err := db.Query(`SELECT r.latency_ms, r.ttft_ms`+aggregateFrom(filter)+filter, args...)
	if err != nil {
		return LatencyStats{}, err
	}
	defer rows.Close()
	var latencies, ttfts []int64
	for rows.Next() {
		var latencyMs, ttftMs int64
		if err = rows.Scan(&latencyMs, &ttftMs); err != nil {
			return LatencyStats{}, err
		}
		if latencyMs > 0 {
			latencies = append(latencies, latencyMs)
		}
		if ttftMs > 0 {
			ttfts = append(ttfts, ttftMs)
		}
	}
	if err = rows.Err(); err != nil {
		return LatencyStats{}, err
	}
	return LatencyStats{
		LatencyP50: nearestRank(latencies, 50),
		LatencyP95: nearestRank(latencies, 95),
		TTFTP50:    nearestRank(ttfts, 50),
		TTFTP95:    nearestRank(ttfts, 95),
	}, nil
}

// nearestRank returns the pct-th value of an unsorted sample by the
// nearest-rank method: rank = ceil(n*pct/100), 1-based. It sorts in place; the
// sample is always a locally built slice.
func nearestRank(values []int64, pct int) int64 {
	n := len(values)
	if n == 0 {
		return 0
	}
	slices.Sort(values)
	rank := (n*pct + 99) / 100
	if rank < 1 {
		rank = 1
	}
	return values[rank-1]
}
