package billing

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/store"
)

type usageKey struct {
	dayKey, provider, role, modelID, sku string
}

// Service tracks unified API usage in SQLite, enforces Maps monthly free-tier hard caps,
// estimates token/SKU costs, and syncs live Zhipu Coding Plan quota + optional Google BigQuery official bills.
type Service struct {
	store     *store.Store
	log       *slog.Logger
	loc       *time.Location
	httpCli   *http.Client
	mu        sync.RWMutex
	cfg       config.BillingConfig
	modelsCfg config.ModelsConfig
	zhipuBase string
	oauthURL  string
	bqBaseURL string

	// In-memory async batching for hot-path usage events.
	bufMu   sync.Mutex
	pending map[usageKey]store.APIUsageRow
	flushCh chan struct{}

	// Cached monthly Maps SKU counts for O(1) hard-cap enforcement.
	mapsMu       sync.Mutex
	mapsMonth    string
	mapsCounters map[string]int64

	// Cached GCP OAuth access token.
	tokMu       sync.Mutex
	gcpToken    string
	gcpTokenExp time.Time

	stopCh chan struct{}
	wg     sync.WaitGroup
	closed bool
}

// CostRow is one aggregated usage row enriched with estimated USD/CNY cost and cache hit rate.
type CostRow struct {
	Provider         string  `json:"provider"`
	Role             string  `json:"role"`
	ModelID          string  `json:"model_id"`
	SKU              string  `json:"sku"`
	Calls            int64   `json:"calls"`
	Errors           int64   `json:"errors"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CachedTokens     int64   `json:"cached_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheHitPct      float64 `json:"cache_hit_pct"`
	AvgLatencyMs     int64   `json:"avg_latency_ms"`
	EstUSD           float64 `json:"est_usd"`
	EstCNY           float64 `json:"est_cny"`
}

// MapsQuotaBar reports monthly free-tier consumption for one AMap or Google Maps SKU.
type MapsQuotaBar struct {
	Label    string `json:"label"`
	Provider string `json:"provider"`
	SKU      string `json:"sku"`
	Used     int64  `json:"used"`
	Limit    int64  `json:"limit"`
	Pct      int    `json:"pct"`
	Capped   bool   `json:"capped"`
	HardCap  bool   `json:"hard_cap"`
}

// ZhipuLimitItem represents one rolling quota window (e.g. 5h / weekly / MCP tool cap) from Zhipu monitor API.
type ZhipuLimitItem struct {
	Label         string  `json:"label"`
	Type          string  `json:"type"`
	Used          float64 `json:"used"`
	Limit         float64 `json:"limit"`
	Remaining     float64 `json:"remaining"`
	Percentage    float64 `json:"percentage"`
	NextResetText string  `json:"next_reset_text,omitempty"`
}

// ZhipuQuotaSnapshot caches parsed Zhipu Coding Plan quota and MCP tool usage.
type ZhipuQuotaSnapshot struct {
	Limits     []ZhipuLimitItem `json:"limits"`
	ToolCalls  int64            `json:"tool_calls"`
	SearchHits int64            `json:"search_hits"`
	FetchedAt  string           `json:"fetched_at"`
	Error      string           `json:"error,omitempty"`
}

// BigQuerySKUItem represents one billed SKU row from Google Cloud BigQuery Billing Export.
type BigQuerySKUItem struct {
	Service string  `json:"service"`
	SKU     string  `json:"sku"`
	Cost    float64 `json:"cost"`
	Credits float64 `json:"credits"`
	NetCost float64 `json:"net_cost"`
}

// BigQuerySnapshot caches official invoiced/net Google Cloud spend for a billing month ("YYYY-MM").
type BigQuerySnapshot struct {
	Month      string            `json:"month"`
	Currency   string            `json:"currency"`
	GrossCost  float64           `json:"gross_cost"`
	Credits    float64           `json:"credits"`
	NetCost    float64           `json:"net_cost"`
	TopSKUs    []BigQuerySKUItem `json:"top_skus"`
	FetchedAt  string            `json:"fetched_at"`
	Error      string            `json:"error,omitempty"`
	Configured bool              `json:"configured"`
}

// LegacyKVDisplay formats 30d historical kv_metrics baseline alongside live api_usage_daily.
type LegacyKVDisplay struct {
	ModelID          string  `json:"model_id"`
	Calls            int64   `json:"calls"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CachedTokens     int64   `json:"cached_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheHitPct      float64 `json:"cache_hit_pct"`
}

// SummaryPayload is the unified view rendered in Web Console `/usage` and `GET /api/usage/summary`.
type SummaryPayload struct {
	Days            int                 `json:"days"`
	FromDay         string              `json:"from_day"`
	ToDay           string              `json:"to_day"`
	USDCNYRate      float64             `json:"usd_cny_rate"`
	TodayEstUSD     float64             `json:"today_est_usd"`
	TodayEstCNY     float64             `json:"today_est_cny"`
	MonthEstUSD     float64             `json:"month_est_usd"`
	MonthEstCNY     float64             `json:"month_est_cny"`
	GeminiCalls     int64               `json:"gemini_calls"`
	GeminiPromptTok int64               `json:"gemini_prompt_tokens"`
	GeminiCachedTok int64               `json:"gemini_cached_tokens"`
	GeminiCachePct  float64             `json:"gemini_cache_pct"`
	Rows            []CostRow           `json:"rows"`
	MapsQuotas      []MapsQuotaBar      `json:"maps_quotas"`
	ZhipuConfigured bool                `json:"zhipu_configured"`
	Zhipu           *ZhipuQuotaSnapshot `json:"zhipu,omitempty"`
	BigQuery        *BigQuerySnapshot   `json:"bigquery,omitempty"`
	LegacyKV        []LegacyKVDisplay   `json:"legacy_kv,omitempty"`
	UpdatedAt       string              `json:"updated_at"`
}

func NewService(st *store.Store, cfg config.BillingConfig, modelsCfg config.ModelsConfig, loc *time.Location, logger *slog.Logger) *Service {
	s := &Service{
		store:        st,
		log:          cmp.Or(logger, slog.Default()),
		loc:          cmp.Or(loc, time.UTC),
		httpCli:      &http.Client{Timeout: 20 * time.Second},
		cfg:          cfg,
		modelsCfg:    modelsCfg,
		zhipuBase:    cmp.Or(strings.TrimRight(strings.TrimSpace(cfg.ZhipuMonitorURL), "/"), "https://open.bigmodel.cn"),
		oauthURL:     "https://oauth2.googleapis.com/token",
		bqBaseURL:    "https://bigquery.googleapis.com/bigquery/v2",
		pending:      make(map[usageKey]store.APIUsageRow),
		flushCh:      make(chan struct{}, 1),
		mapsCounters: make(map[string]int64),
		stopCh:       make(chan struct{}),
	}
	s.loadMapsMonthCounters(context.Background(), time.Now())
	return s
}

func (s *Service) Start() {
	if s == nil {
		return
	}
	s.wg.Add(1)
	go s.bgLoop()
}

func (s *Service) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	close(s.stopCh)
	s.mu.Unlock()
	s.wg.Wait()
	s.Flush(context.Background())
}

func (s *Service) UpdateConfig(cfg config.BillingConfig, modelsCfg config.ModelsConfig, loc *time.Location) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.cfg = cfg
	s.modelsCfg = modelsCfg
	s.loc = cmp.Or(loc, s.loc, time.UTC)
	if u := strings.TrimRight(strings.TrimSpace(cfg.ZhipuMonitorURL), "/"); u != "" {
		s.zhipuBase = u
	}
	s.mu.Unlock()
}

func (s *Service) bgLoop() {
	defer s.wg.Done()
	// Short initial delay so startup stays instant.
	initT := time.NewTimer(10 * time.Second)
	select {
	case <-initT.C:
		s.syncAllSafe(context.Background(), true, true)
	case <-s.stopCh:
		initT.Stop()
		return
	}
	flushTick := time.NewTicker(2 * time.Second)
	zhipuTick := time.NewTicker(15 * time.Minute)
	s.mu.RLock()
	bqMin := max(cmp.Or(s.cfg.BigQuery.SyncIntervalMinutes, 180), 15)
	s.mu.RUnlock()
	bqTick := time.NewTicker(time.Duration(bqMin) * time.Minute)
	pruneTick := time.NewTicker(12 * time.Hour)
	defer flushTick.Stop()
	defer zhipuTick.Stop()
	defer bqTick.Stop()
	defer pruneTick.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-flushTick.C:
			s.Flush(context.Background())
		case <-s.flushCh:
			s.Flush(context.Background())
		case <-zhipuTick.C:
			s.syncAllSafe(context.Background(), true, false)
		case <-bqTick.C:
			s.syncAllSafe(context.Background(), false, true)
		case <-pruneTick.C:
			if s.store != nil {
				cutoff := time.Now().In(s.loc).AddDate(0, 0, -400).Format("2006-01-02")
				_ = s.store.PruneAPIUsage(context.Background(), cutoff)
			}
		}
	}
}

func (s *Service) syncAllSafe(ctx context.Context, doZhipu, doBQ bool) {
	if doZhipu && s.zhipuAPIKey() != "" {
		if err := s.SyncZhipu(ctx); err != nil {
			s.log.Warn("billing zhipu sync failed", "err", err)
		}
	}
	if doBQ && s.isBigQueryConfigured() {
		if err := s.SyncBigQuery(ctx); err != nil {
			s.log.Warn("billing bigquery sync failed", "err", err)
		}
	}
}

// SyncNow forces an immediate refresh of Zhipu quota and (if enabled) Google BigQuery billing export.
func (s *Service) SyncNow(ctx context.Context) (string, error) {
	if s == nil {
		return "billing disabled", nil
	}
	var notes []string
	var errs []string
	if s.zhipuAPIKey() != "" {
		if err := s.SyncZhipu(ctx); err != nil {
			errs = append(errs, "智谱: "+err.Error())
		} else {
			notes = append(notes, "智谱额度已更新")
		}
	} else {
		notes = append(notes, "智谱未配置")
	}
	if s.isBigQueryConfigured() {
		if err := s.SyncBigQuery(ctx); err != nil {
			errs = append(errs, "BigQuery: "+err.Error())
		} else {
			notes = append(notes, "Google 官方账单已同步")
		}
	} else {
		notes = append(notes, "BigQuery 未启用")
	}
	msg := strings.Join(notes, " · ")
	if len(errs) > 0 {
		msg = strings.TrimSpace(msg + " | 失败: " + strings.Join(errs, "; "))
		return msg, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return msg, nil
}

// Record queues an infer.UsageEvent without blocking the caller.
func (s *Service) Record(ev infer.UsageEvent) {
	if s == nil || s.store == nil {
		return
	}
	ts := ev.CreatedAt
	if ts.IsZero() {
		ts = time.Now()
	}
	s.mu.RLock()
	loc := s.loc
	enabled := s.cfg.IsEnabled()
	s.mu.RUnlock()
	if !enabled {
		return
	}
	k := usageKey{
		dayKey:   ts.In(loc).Format("2006-01-02"),
		provider: cmp.Or(strings.ToLower(strings.TrimSpace(ev.Provider)), "other"),
		role:     cmp.Or(strings.ToLower(strings.TrimSpace(ev.Role)), "unknown"),
		modelID:  strings.TrimSpace(ev.ModelID),
		sku:      cmp.Or(strings.ToLower(strings.TrimSpace(ev.SKU)), "chat"),
	}
	s.bufMu.Lock()
	row := s.pending[k]
	row.DayKey, row.Provider, row.Role, row.ModelID, row.SKU = k.dayKey, k.provider, k.role, k.modelID, k.sku
	row.Calls++
	if ev.IsError {
		row.Errors++
	}
	row.PromptTokens += ev.PromptTokens
	row.CachedTokens += ev.CachedTokens
	row.CompletionTokens += ev.CompletionTokens
	row.LatencyMs += ev.LatencyMs
	s.pending[k] = row
	needFlush := len(s.pending) >= 32
	s.bufMu.Unlock()
	if needFlush {
		select {
		case s.flushCh <- struct{}{}:
		default:
		}
	}
}

// Flush writes all coalesced in-memory usage buckets to SQLite.
func (s *Service) Flush(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	s.bufMu.Lock()
	if len(s.pending) == 0 {
		s.bufMu.Unlock()
		return
	}
	batch := s.pending
	s.pending = make(map[usageKey]store.APIUsageRow)
	s.bufMu.Unlock()
	for _, r := range batch {
		if err := s.store.AddAPIUsage(ctx, r); err != nil {
			s.log.Warn("billing flush row failed", "provider", r.Provider, "sku", r.SKU, "err", err)
		}
	}
}

func (s *Service) loadMapsMonthCounters(ctx context.Context, now time.Time) {
	if s.store == nil {
		return
	}
	mk := now.In(s.loc).Format("2006-01")
	s.mapsMu.Lock()
	defer s.mapsMu.Unlock()
	s.mapsMonth = mk
	for _, pair := range [][2]string{{"amap", "place_text"}, {"amap", "route"}, {"google", "place_text"}, {"google", "route"}} {
		n, _ := s.store.GetMonthProviderSKUCalls(ctx, mk, pair[0], pair[1])
		s.mapsCounters[pair[0]+"/"+pair[1]] = n
	}
}

func (s *Service) mapsLimitFor(provider, sku string) int {
	s.mu.RLock()
	ml := s.cfg.MapsLimits
	s.mu.RUnlock()
	switch provider + "/" + sku {
	case "amap/place_text":
		return cmp.Or(ml.AMapSearchMonthly, 4800)
	case "amap/route":
		return cmp.Or(ml.AMapRouteMonthly, 140000)
	case "google/place_text":
		return cmp.Or(ml.GooglePlacesMonthly, 950)
	case "google/route":
		return cmp.Or(ml.GoogleRoutesMonthly, 9000)
	default:
		return 0
	}
}

// AllowMapsSKU checks the local monthly free-tier counter for AMap / Google Maps.
func (s *Service) AllowMapsSKU(provider, sku string) bool {
	if s == nil {
		return true
	}
	s.mu.RLock()
	enforce := s.cfg.MapsLimits.IsEnforceHardCap()
	s.mu.RUnlock()
	if !enforce {
		return true
	}
	lim := s.mapsLimitFor(provider, sku)
	if lim <= 0 {
		return true
	}
	mk := time.Now().In(s.loc).Format("2006-01")
	s.mapsMu.Lock()
	if s.mapsMonth != mk {
		s.mapsMonth = mk
		clear(s.mapsCounters)
	}
	used := s.mapsCounters[provider+"/"+sku]
	s.mapsMu.Unlock()
	return used < int64(lim)
}

// RecordMapsSKU records an AMap or Google Maps API call into both the fast monthly counter and SQLite ledger.
func (s *Service) RecordMapsSKU(provider, sku string, ok bool, latencyMs int64) {
	if s == nil {
		return
	}
	now := time.Now()
	mk := now.In(s.loc).Format("2006-01")
	s.mapsMu.Lock()
	if s.mapsMonth != mk {
		s.mapsMonth = mk
		clear(s.mapsCounters)
	}
	s.mapsCounters[provider+"/"+sku]++
	s.mapsMu.Unlock()
	s.Record(infer.UsageEvent{
		Provider: provider, Role: "maps", ModelID: provider + "_" + sku, SKU: sku,
		LatencyMs: latencyMs, IsError: !ok, CreatedAt: now,
	})
}

// Built-in reference unit prices (USD per 1M tokens or per call) — overridable in fatfish.yaml `billing.prices`.
func (s *Service) estimateRowCostUSD(r store.APIUsageRow) (usd float64) {
	s.mu.RLock()
	customPrices := s.cfg.Prices
	rate := cmp.Or(s.cfg.USDCNYRate, 7.20)
	s.mu.RUnlock()

	nonCached := max(r.PromptTokens-r.CachedTokens, 0)
	lowModel := strings.ToLower(r.ModelID)

	for _, p := range customPrices {
		if p.Model != "" && strings.EqualFold(strings.TrimSpace(p.Model), strings.TrimSpace(r.ModelID)) {
			total := (float64(nonCached)*p.InputPer1M+float64(r.CachedTokens)*p.CachedPer1M+float64(r.CompletionTokens)*p.OutputPer1M)/1e6 +
				float64(r.Calls)*p.PerCallUSD
			if strings.EqualFold(strings.TrimSpace(p.Currency), "CNY") && rate > 0 {
				return total / rate
			}
			return total
		}
	}
	if r.Provider == "local" || r.Provider == "amap" || r.Provider == "zhipu" {
		// Local GPU is free; AMap personal & Zhipu Coding Plan are subscription/free-tier tracked separately.
		return 0
	}
	if r.Provider == "deepseek" {
		billableCalls := max(r.Calls-r.Errors, 0)
		switch r.SKU {
		case "deepseek_search", "deepseek_fetch":
			// DeepSeek Search/Fetch REST APIs: $0.75 per 1,000 successful non-empty requests.
			return float64(billableCalls) * 0.00075
		}
		// Midpoint of DeepSeek off-peak/peak token rates (override via billing.prices for exact accounting).
		if strings.Contains(lowModel, "pro") {
			return (float64(nonCached)*0.99 + float64(r.CachedTokens)*0.033 + float64(r.CompletionTokens)*2.97) / 1e6
		}
		return (float64(nonCached)*0.225 + float64(r.CachedTokens)*0.0045 + float64(r.CompletionTokens)*0.90) / 1e6
	}
	if r.Provider == "google" {
		switch r.SKU {
		case "search_grounding":
			return (float64(nonCached)*0.10+float64(r.CompletionTokens)*0.40)/1e6 + float64(r.Calls)*0.014
		case "image_gen":
			return float64(r.Calls) * 0.039
		case "decision":
			return float64(r.PromptTokens) * 0.05 / 1e6
		case "place_text", "route":
			return 0 // free-tier tracked via MapsQuotaBar hard cap
		}
		// Generic Gemini chat reference rates (override via billing.prices for exact preview model pricing).
		switch {
		case strings.Contains(lowModel, "flash"):
			return (float64(nonCached)*0.15 + float64(r.CachedTokens)*0.0375 + float64(r.CompletionTokens)*0.60) / 1e6
		default:
			return (float64(nonCached)*1.25 + float64(r.CachedTokens)*0.3125 + float64(r.CompletionTokens)*10.0) / 1e6
		}
	}
	return 0
}

// Summary returns the consolidated dashboard/API snapshot over the requested trailing days (7 or 30).
func (s *Service) Summary(ctx context.Context, days int) (*SummaryPayload, error) {
	if s == nil {
		return &SummaryPayload{Days: 7}, nil
	}
	s.Flush(ctx)
	if days <= 0 || days > 90 {
		days = 7
	}
	s.mu.RLock()
	loc := s.loc
	rate := cmp.Or(s.cfg.USDCNYRate, 7.20)
	enforceCap := s.cfg.MapsLimits.IsEnforceHardCap()
	s.mu.RUnlock()

	now := time.Now().In(loc)
	today := now.Format("2006-01-02")
	monthStart := now.Format("2006-01") + "-01"
	fromDay := now.AddDate(0, 0, -(days - 1)).Format("2006-01-02")

	out := &SummaryPayload{
		Days:            days,
		FromDay:         fromDay,
		ToDay:           today,
		USDCNYRate:      rate,
		ZhipuConfigured: s.zhipuAPIKey() != "",
		UpdatedAt:       now.Format("2006-01-02 15:04:05"),
	}

	if rows, err := s.store.ListAPIUsageGrouped(ctx, fromDay, today); err == nil {
		for _, r := range rows {
			usd := s.estimateRowCostUSD(r)
			hitPct := 0.0
			if r.PromptTokens > 0 {
				hitPct = float64(r.CachedTokens) * 100.0 / float64(r.PromptTokens)
			}
			avgLat := int64(0)
			if r.Calls > 0 {
				avgLat = r.LatencyMs / r.Calls
			}
			out.Rows = append(out.Rows, CostRow{
				Provider: r.Provider, Role: r.Role, ModelID: r.ModelID, SKU: r.SKU,
				Calls: r.Calls, Errors: r.Errors,
				PromptTokens: r.PromptTokens, CachedTokens: r.CachedTokens, CompletionTokens: r.CompletionTokens,
				CacheHitPct: hitPct, AvgLatencyMs: avgLat, EstUSD: usd, EstCNY: usd * rate,
			})
			if r.Provider == "google" && r.SKU == "chat" {
				out.GeminiCalls += r.Calls
				out.GeminiPromptTok += r.PromptTokens
				out.GeminiCachedTok += r.CachedTokens
			}
		}
		if out.GeminiPromptTok > 0 {
			out.GeminiCachePct = float64(out.GeminiCachedTok) * 100.0 / float64(out.GeminiPromptTok)
		}
	}

	if todayRows, err := s.store.ListAPIUsageGrouped(ctx, today, today); err == nil {
		for _, r := range todayRows {
			out.TodayEstUSD += s.estimateRowCostUSD(r)
		}
		out.TodayEstCNY = out.TodayEstUSD * rate
	}
	if monthRows, err := s.store.ListAPIUsageGrouped(ctx, monthStart, today); err == nil {
		for _, r := range monthRows {
			out.MonthEstUSD += s.estimateRowCostUSD(r)
		}
		out.MonthEstCNY = out.MonthEstUSD * rate
	}

	mk := now.Format("2006-01")
	for _, spec := range []struct{ label, prov, sku string }{
		{"高德 POI 搜索", "amap", "place_text"},
		{"高德 路径规划", "amap", "route"},
		{"Google Places (Enterprise)", "google", "place_text"},
		{"Google Routes (Transit)", "google", "route"},
	} {
		used, _ := s.store.GetMonthProviderSKUCalls(ctx, mk, spec.prov, spec.sku)
		lim := int64(s.mapsLimitFor(spec.prov, spec.sku))
		pctVal := 0
		if lim > 0 {
			pctVal = min(int(used*100/lim), 100)
		}
		out.MapsQuotas = append(out.MapsQuotas, MapsQuotaBar{
			Label: spec.label, Provider: spec.prov, SKU: spec.sku,
			Used: used, Limit: lim, Pct: pctVal,
			Capped: enforceCap && lim > 0 && used >= lim, HardCap: enforceCap,
		})
	}

	if snap, err := s.store.GetBillingSnapshot(ctx, "zhipu_quota", "latest"); err == nil && snap != nil {
		var zq ZhipuQuotaSnapshot
		if snap.PayloadJSON != "" {
			_ = json.Unmarshal([]byte(snap.PayloadJSON), &zq)
		}
		zq.Error = snap.ErrorText
		zq.FetchedAt = time.UnixMilli(snap.FetchedAt).In(loc).Format("01-02 15:04")
		out.Zhipu = &zq
	}

	bqSnap := &BigQuerySnapshot{Month: mk, Configured: s.isBigQueryConfigured()}
	if snap, err := s.store.GetBillingSnapshot(ctx, "gcp_bigquery", mk); err == nil && snap != nil {
		if snap.PayloadJSON != "" {
			_ = json.Unmarshal([]byte(snap.PayloadJSON), bqSnap)
		}
		bqSnap.Configured = s.isBigQueryConfigured()
		bqSnap.Error = snap.ErrorText
		bqSnap.FetchedAt = time.UnixMilli(snap.FetchedAt).In(loc).Format("01-02 15:04")
	}
	out.BigQuery = bqSnap

	if leg, err := s.store.ListLegacyKVUsageSummary(ctx, time.Now().AddDate(0, 0, -30).UnixMilli()); err == nil {
		for _, r := range leg {
			hp := 0.0
			if r.PromptTokens > 0 {
				hp = float64(r.CachedTokens) * 100.0 / float64(r.PromptTokens)
			}
			out.LegacyKV = append(out.LegacyKV, LegacyKVDisplay{
				ModelID: r.ModelID, Calls: r.Calls,
				PromptTokens: r.PromptTokens, CachedTokens: r.CachedTokens,
				CompletionTokens: r.CompletionTokens, CacheHitPct: hp,
			})
		}
	}
	return out, nil
}
