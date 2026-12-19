package trading

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/iMMIQ/fatfish/internal/market"
	"github.com/iMMIQ/fatfish/internal/model"
)

// QuantClient talks over authenticated HTTP JSON to an optional external sandboxed quantitative
// signal, backtest, and coding-agent research service. Always degrades gracefully when unset or offline.
type QuantClient struct {
	baseURL       string
	token         string
	http          *http.Client
	cbMu          sync.Mutex
	failStreak    int
	openUntil     time.Time
	ovMu          sync.Mutex
	ovCache       *QuantOverviewResp
	ovCacheExpiry time.Time
}

type (
	QuantTargetSpec struct {
		Weight     float64  `json:"weight"`
		SLPct      float64  `json:"sl_pct"`
		TPPct      float64  `json:"tp_pct"`
		TrailPct   float64  `json:"trail_pct"`
		Strategies []string `json:"strategies"`
		Market     string   `json:"market"`
		LastClose  float64  `json:"last_close"`
	}
	QuantRiskOverlay struct {
		ProjectedVolPct float64 `json:"projected_vol_pct"`
		VolScale        float64 `json:"vol_scale"`
		GrossWeightPct  float64 `json:"gross_weight_pct"`
	}
	QuantSleeveSignal struct {
		Status      string                     `json:"status"`
		AllocWeight float64                    `json:"alloc_weight"`
		Rebalanced  bool                       `json:"rebalanced"`
		Error       string                     `json:"error,omitempty"`
		Targets     map[string]QuantTargetSpec `json:"targets"`
	}
	QuantSignalsResp struct {
		AsOfDate        string                       `json:"as_of_date"`
		CombinedTargets map[string]QuantTargetSpec   `json:"combined_targets"`
		RiskOverlay     QuantRiskOverlay             `json:"risk_overlay"`
		Sleeves         map[string]QuantSleeveSignal `json:"sleeves"`
	}
	QuantLiveStats struct {
		LiveDays      int     `json:"live_days"`
		LiveReturnPct float64 `json:"live_return_pct"`
		LiveSharpe    float64 `json:"live_sharpe"`
		LiveMaxDDPct  float64 `json:"live_max_dd_pct"`
		LiveAnnVolPct float64 `json:"live_ann_vol_pct"`
	}
	QuantCurvePoint struct {
		Date     string  `json:"date"`
		NavPct   float64 `json:"nav_pct"`
		BenchPct float64 `json:"bench_pct"`
	}
	QuantMetrics struct {
		Bars           int     `json:"bars"`
		StartDate      string  `json:"start_date"`
		EndDate        string  `json:"end_date"`
		TotalReturnPct float64 `json:"total_return_pct"`
		CagrPct        float64 `json:"cagr_pct"`
		AnnVolPct      float64 `json:"ann_vol_pct"`
		Sharpe         float64 `json:"sharpe"`
		Sortino        float64 `json:"sortino"`
		Calmar         float64 `json:"calmar"`
		MaxDrawdownPct float64 `json:"max_drawdown_pct"`
		TotalTrades    int     `json:"total_trades"`
		WinRatePct     float64 `json:"win_rate_pct"`
		ProfitFactor   float64 `json:"profit_factor"`
		AnnTurnoverPct float64 `json:"ann_turnover_pct"`
		FeeDragPct     float64 `json:"fee_drag_pct"`
		BenchReturnPct float64 `json:"bench_return_pct"`
	}
	QuantVerdict struct {
		TrainCutoffDate string            `json:"train_cutoff_date"`
		Passed          bool              `json:"passed"`
		FailReasons     []string          `json:"fail_reasons"`
		LookaheadOK     bool              `json:"lookahead_ok"`
		FullMetrics     QuantMetrics      `json:"full_metrics"`
		ISMetrics       QuantMetrics      `json:"is_metrics"`
		OOSMetrics      QuantMetrics      `json:"oos_metrics"`
		Stress2xMetrics QuantMetrics      `json:"stress_2x_metrics"`
		Curve           []QuantCurvePoint `json:"curve"`
	}
	QuantStrategyInfo struct {
		ID          string         `json:"id"`
		Name        string         `json:"name"`
		Family      string         `json:"family"`
		Status      string         `json:"status"` // active | shadow | retired
		AllocWeight float64        `json:"alloc_weight"`
		ParentID    string         `json:"parent_id"`
		Description string         `json:"description"`
		OOSSharpe   float64        `json:"oos_sharpe"`
		OOSCagr     float64        `json:"oos_cagr"`
		OOSMaxDD    float64        `json:"oos_max_dd"`
		ISSharpe    float64        `json:"is_sharpe"`
		FullSharpe  float64        `json:"full_sharpe"`
		FullCagr    float64        `json:"full_cagr"`
		FullMaxDD   float64        `json:"full_max_dd"`
		Live        QuantLiveStats `json:"live"`
		Verdict     QuantVerdict   `json:"verdict"`
		UpdatedAt   string         `json:"updated_at"`
	}
	QuantJobInfo struct {
		JobID          string `json:"job_id"`
		Trigger        string `json:"trigger"`
		Action         string `json:"action"`
		Model          string `json:"model"`
		Status         string `json:"status"`
		TargetSlug     string `json:"target_slug"`
		ConversationID string `json:"conversation_id"`
		Summary        string `json:"summary"`
		CreatedAt      string `json:"created_at"`
		FinishedAt     string `json:"finished_at"`
	}
	QuantHealthPlan struct {
		EvaluatedAt        string `json:"evaluated_at"`
		Action             string `json:"action"`
		RanAutonomousToday bool   `json:"ran_autonomous_today"`
		Regime             struct {
			Regime        string  `json:"regime"`
			MeanRet20Pct  float64 `json:"mean_ret20_pct"`
			MeanAnnVolPct float64 `json:"mean_ann_vol_pct"`
			MeanER20      float64 `json:"mean_er20"`
		} `json:"regime"`
	}
	QuantOverviewResp struct {
		Model          string              `json:"model"`
		JobRunning     bool                `json:"job_running"`
		Strategies     []QuantStrategyInfo `json:"strategies"`
		RecentJobs     []QuantJobInfo      `json:"recent_jobs"`
		LastHealthPlan QuantHealthPlan     `json:"last_health_plan"`
		LastSignals    QuantSignalsResp    `json:"last_signals"`
	}
)

func newQuantClient(baseURL, token string) *QuantClient {
	u := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if u == "" {
		return nil
	}
	return &QuantClient{
		baseURL: u,
		token:   strings.TrimSpace(token),
		// Rely on per-call context deadlines (e.g. 120s for TriggerQuantSync) instead of a hardcoded 45s client cap.
		http: &http.Client{},
	}
}

func (q *QuantClient) doJSON(ctx context.Context, method, path string, reqBody, dst any) error {
	if q == nil || q.baseURL == "" {
		return errors.New("quant engine not configured")
	}
	q.cbMu.Lock()
	if !q.openUntil.IsZero() && time.Now().Before(q.openUntil) {
		rem := time.Until(q.openUntil).Round(time.Second)
		q.cbMu.Unlock()
		return fmt.Errorf("quant engine circuit open (%s remaining)", rem)
	}
	q.cbMu.Unlock()
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, q.baseURL+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if q.token != "" {
		req.Header.Set("Authorization", "Bearer "+q.token)
	}
	resp, err := q.http.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			q.cbMu.Lock()
			q.failStreak++
			if q.failStreak >= 3 {
				q.openUntil = time.Now().Add(45 * time.Second)
			}
			q.cbMu.Unlock()
		}
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.StatusCode >= 500 {
			q.cbMu.Lock()
			q.failStreak++
			if q.failStreak >= 3 {
				q.openUntil = time.Now().Add(45 * time.Second)
			}
			q.cbMu.Unlock()
		}
		return fmt.Errorf("quant engine HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	q.cbMu.Lock()
	q.failStreak = 0
	q.openUntil = time.Time{}
	q.cbMu.Unlock()
	if dst != nil && len(data) > 0 {
		if err := json.Unmarshal(data, dst); err != nil {
			return fmt.Errorf("quant decode %s: %w", path, err)
		}
	}
	return nil
}

func (q *QuantClient) FetchSignals(ctx context.Context, navTokens, cashRatio, drawdown, targetAnnVol float64) (*QuantSignalsResp, error) {
	var out QuantSignalsResp
	err := q.doJSON(ctx, http.MethodPost, "/v1/signals", map[string]any{
		"nav_tokens":     navTokens,
		"cash_ratio":     cashRatio,
		"drawdown":       drawdown,
		"target_ann_vol": cmp.Or(targetAnnVol, 0.16),
	}, &out)
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (q *QuantClient) invalidateOverviewCache() {
	if q == nil {
		return
	}
	q.ovMu.Lock()
	q.ovCache = nil
	q.ovCacheExpiry = time.Time{}
	q.ovMu.Unlock()
}

func (q *QuantClient) FetchOverview(ctx context.Context) (*QuantOverviewResp, error) {
	if q != nil {
		q.ovMu.Lock()
		if q.ovCache != nil && time.Now().Before(q.ovCacheExpiry) {
			cached := *q.ovCache
			q.ovMu.Unlock()
			return &cached, nil
		}
		q.ovMu.Unlock()
	}
	var out QuantOverviewResp
	if err := q.doJSON(ctx, http.MethodGet, "/v1/overview", nil, &out); err != nil {
		return nil, err
	}
	if q != nil {
		cp := out
		q.ovMu.Lock()
		q.ovCache = &cp
		q.ovCacheExpiry = time.Now().Add(10 * time.Second)
		q.ovMu.Unlock()
	}
	return &out, nil
}

func (q *QuantClient) FetchStrategyReport(ctx context.Context, slug string) (*QuantStrategyInfo, error) {
	var out QuantStrategyInfo
	if err := q.doJSON(ctx, http.MethodGet, "/v1/strategies/"+url.PathEscape(strings.TrimSpace(slug))+"/report", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PushHealthTelemetry sends strictly numeric, zero-chat-text account metrics to the quant health monitor.
func (q *QuantClient) PushHealthTelemetry(ctx context.Context, telemetry map[string]float64) error {
	return q.doJSON(ctx, http.MethodPost, "/v1/health", map[string]any{"live_telemetry": telemetry}, nil)
}

func (q *QuantClient) TriggerSync(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	err := q.doJSON(ctx, http.MethodPost, "/v1/sync", map[string]any{}, &out)
	q.invalidateOverviewCache()
	return out, err
}

func (q *QuantClient) TriggerAgentJob(ctx context.Context, trigger, ownerGoal string, telemetry map[string]float64) (map[string]any, error) {
	var out map[string]any
	err := q.doJSON(ctx, http.MethodPost, "/v1/agent/jobs", map[string]any{
		"trigger":        cmp.Or(trigger, "manual"),
		"owner_goal":     strings.TrimSpace(ownerGoal),
		"live_telemetry": telemetry,
		"async":          true,
	}, &out)
	q.invalidateOverviewCache()
	return out, err
}

func (q *QuantClient) SetStrategyStatus(ctx context.Context, slug, status string) error {
	err := q.doJSON(ctx, http.MethodPost, "/v1/strategies/"+url.PathEscape(strings.TrimSpace(slug))+"/status", map[string]any{"status": status}, nil)
	q.invalidateOverviewCache()
	return err
}

// --- Service-Level Quant Integration Methods ---

func (s *Service) quantClient() *QuantClient {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.quant
}

func (s *Service) QuantConfigured() bool { return s.quantClient() != nil }

func (s *Service) QuantOverview(ctx context.Context) (*QuantOverviewResp, error) {
	qc := s.quantClient()
	if qc == nil {
		return nil, errors.New("量化策略引擎未启用")
	}
	qCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return qc.FetchOverview(qCtx)
}

func (s *Service) QuantStrategiesSummary(ctx context.Context) (string, error) {
	ov, err := s.QuantOverview(ctx)
	if err != nil {
		return "", err
	}
	return FormatQuantStrategiesSummary(ov), nil
}

// FormatQuantStrategiesSummary formats an already-fetched QuantOverviewResp without duplicate HTTP calls.
func FormatQuantStrategiesSummary(ov *QuantOverviewResp) string {
	if ov == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "多策略量化引擎总览（后台隔离自主研发模型：%s | 研发状态：%s）\n",
		cmp.Or(ov.Model, "coding-agent"), pickStr(ov.JobRunning, "研发任务运行中", "空闲待命"))
	if ov.LastHealthPlan.Regime.Regime != "" {
		fmt.Fprintf(&b, "当前市场体制识别: %s（20日均涨跌 %+.1f%% | 年化波动 %.1f%% | 效率系数ER %.2f）\n",
			ov.LastHealthPlan.Regime.Regime, ov.LastHealthPlan.Regime.MeanRet20Pct,
			ov.LastHealthPlan.Regime.MeanAnnVolPct, ov.LastHealthPlan.Regime.MeanER20)
	}
	b.WriteString("\n策略矩阵（均已通过无未来函数检验 + 盲测Lockbox + 2×成本压测 + 参数高原检验）:\n")
	for _, st := range ov.Strategies {
		tag := map[string]string{"active": "实盘", "shadow": "影子赛马", "retired": "已退役"}[st.Status]
		if tag == "" {
			tag = st.Status
		}
		fmt.Fprintf(&b, "- [%s] %s (%s · %s): 资金权重 %.1f%% | 全区间夏普 %.2f (年化 %+.1f%%, 最大回撤 %.1f%%) | 盲测OOS夏普 %.2f | 实盘跟踪 %d天 (%+.2f%%)\n",
			tag, st.Name, st.ID, st.Family, st.AllocWeight*100, st.FullSharpe, st.FullCagr, st.FullMaxDD,
			st.OOSSharpe, st.Live.LiveDays, st.Live.LiveReturnPct)
	}
	if len(ov.LastSignals.CombinedTargets) > 0 {
		b.WriteString("\n最新组合模型目标仓位（经协方差收缩 + 相关性惩罚 + 波动率目标缩放）:\n")
		type kv struct {
			sym string
			sp  QuantTargetSpec
		}
		var rows []kv
		for sym, sp := range ov.LastSignals.CombinedTargets {
			rows = append(rows, kv{sym, sp})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].sp.Weight > rows[j].sp.Weight })
		for _, r := range rows {
			fmt.Fprintf(&b, "- %s (%s): 目标 %.1f%% | 止损 %.1f%% | 信号源: %s\n",
				r.sym, MarketLabelZH(r.sp.Market), r.sp.Weight*100, r.sp.SLPct*100, strings.Join(r.sp.Strategies, "+"))
		}
	}
	return strings.TrimSpace(b.String())
}

func (s *Service) QuantBacktestSummary(ctx context.Context, slug string) (string, *QuantStrategyInfo, error) {
	qc := s.quantClient()
	if qc == nil {
		return "", nil, errors.New("量化策略引擎未启用")
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	slug = strings.TrimSpace(slug)
	if slug == "" {
		ov, err := qc.FetchOverview(qCtx)
		if err != nil {
			return "", nil, err
		}
		for _, st := range ov.Strategies {
			if st.Status == "active" {
				slug = st.ID
				break
			}
		}
		if slug == "" && len(ov.Strategies) > 0 {
			slug = ov.Strategies[0].ID
		}
	}
	if slug == "" {
		return "", nil, errors.New("当前还没有已验证的量化策略")
	}
	info, err := qc.FetchStrategyReport(qCtx, slug)
	if err != nil {
		return "", nil, err
	}
	fm := info.Verdict.FullMetrics
	om := info.Verdict.OOSMetrics
	s2 := info.Verdict.Stress2xMetrics
	var b strings.Builder
	fmt.Fprintf(&b, "量化策略回测战报：%s (%s · %s · 状态:%s)\n", info.Name, info.ID, info.Family, info.Status)
	if info.Description != "" {
		fmt.Fprintf(&b, "核心思路: %s\n", info.Description)
	}
	fmt.Fprintf(&b, "回测区间: %s ~ %s（盲测Lockbox起算日 %s）| 验尸门禁: %s | 零未来函数: %v\n",
		fm.StartDate, fm.EndDate, info.Verdict.TrainCutoffDate, pickStr(info.Verdict.Passed, "PASS", "FAIL"), info.Verdict.LookaheadOK)
	fmt.Fprintf(&b, "- 全区间(1×成本): 累计 %+.1f%% | 年化(CAGR) %+.1f%% | 夏普 %.2f | 索提诺 %.2f | 卡玛 %.2f | 最大回撤 %.1f%% | 胜率 %.1f%% | 盈亏比PF %.2f | 年换手 %.0f%%\n",
		fm.TotalReturnPct, fm.CagrPct, fm.Sharpe, fm.Sortino, fm.Calmar, fm.MaxDrawdownPct, fm.WinRatePct, fm.ProfitFactor, fm.AnnTurnoverPct)
	fmt.Fprintf(&b, "- 盲测Lockbox(OOS未见数据): 累计 %+.1f%% | 年化 %+.1f%% | 夏普 %.2f | 最大回撤 %.1f%%\n",
		om.TotalReturnPct, om.CagrPct, om.Sharpe, om.MaxDrawdownPct)
	fmt.Fprintf(&b, "- 2×滑点手续费压测: 年化 %+.1f%% | 夏普 %.2f\n", s2.CagrPct, s2.Sharpe)
	return strings.TrimSpace(b.String()), info, nil
}

func (s *Service) TriggerQuantSync(ctx context.Context) (string, error) {
	qc := s.quantClient()
	if qc == nil {
		return "", errors.New("quant engine not configured")
	}
	qCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	res, err := qc.TriggerSync(qCtx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("Synced %v symbols (%v..%v, train cutoff %v)",
		res["synced_symbols"], res["min_date"], res["max_date"], res["train_cutoff_date"]), nil
}

func (s *Service) TriggerQuantAgentJob(ctx context.Context, ownerGoal string) (string, error) {
	qc := s.quantClient()
	if qc == nil {
		return "", errors.New("quant engine not configured")
	}
	acct, err := s.EnsureAccount(ctx, time.Now())
	if err != nil || acct == nil {
		return "", cmp.Or(err, errors.New("trading account unavailable"))
	}
	positions, _ := s.store.ListTradingPositions(ctx)
	val := ComputeValuation(acct, positions)
	daysLive := 1.0
	if !acct.StartedAt.IsZero() {
		daysLive = max(1.0, time.Since(acct.StartedAt).Hours()/24.0)
	}
	telemetry := map[string]float64{
		"initial_tokens": acct.InitialTokens,
		"nav_tokens":     val.NavTokens,
		"cash_pct":       val.CashPct,
		"total_fees":     acct.TotalFees,
		"days_live":      daysLive,
	}
	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	res, err := qc.TriggerAgentJob(qCtx, "manual", ownerGoal, telemetry)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("Isolated agy research job dispatched (status=%v) — refresh in a few minutes to inspect verdict", cmp.Or(res["status"], "started")), nil
}

func (s *Service) SetQuantStrategyStatus(ctx context.Context, slug, status string) error {
	qc := s.quantClient()
	if qc == nil {
		return errors.New("quant engine not configured")
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return qc.SetStrategyStatus(qCtx, slug, status)
}

func formatQuantBriefSection(sig *QuantSignalsResp, positions []model.TradingPosition, navTokens, tokensPerCNY, quantWeightPct float64) string {
	if sig == nil || len(sig.CombinedTargets) == 0 {
		return ""
	}
	curWeights := make(map[string]float64, len(positions))
	for _, p := range positions {
		if navTokens > 0 {
			curWeights[p.Symbol] = PositionValueTokens(p, tokensPerCNY) / navTokens
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "\n【量化多策略模型目标仓位（隔离无网量化引擎 as_of=%s，量化资金预算 %.0f%%）】\n", sig.AsOfDate, quantWeightPct*100)
	fmt.Fprintf(&b, "- 组合风险叠加层: 预测年化波动 %.1f%% | 波动缩放系数 %.2fx | 模型建议总仓位 %.1f%%\n",
		sig.RiskOverlay.ProjectedVolPct, sig.RiskOverlay.VolScale, sig.RiskOverlay.GrossWeightPct)

	type row struct {
		sym string
		sp  QuantTargetSpec
	}
	var rows []row
	for sym, sp := range sig.CombinedTargets {
		rows = append(rows, row{sym, sp})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].sp.Weight > rows[j].sp.Weight })
	for _, r := range rows {
		scaledW := r.sp.Weight * quantWeightPct
		curW := curWeights[r.sym]
		diffPct := (scaledW - curW) * 100.0
		dir := "HOLD"
		if diffPct >= 2.0 {
			dir = fmt.Sprintf("BUY +%0.1f%%", diffPct)
		} else if diffPct <= -2.0 {
			dir = fmt.Sprintf("TRIM %.1f%%", diffPct)
		}
		fmt.Fprintf(&b, "- %s (%s): 模型目标 %.1f%% vs 当前 %.1f%% -> [%s] | 动态止损 %.1f%% | 信号来源: %s | 昨收 %s\n",
			r.sym, MarketLabelZH(r.sp.Market), scaledW*100, curW*100, dir, r.sp.SLPct*100,
			strings.Join(r.sp.Strategies, "+"), market.FormatNum(r.sp.LastClose))
	}
	// Highlight existing holdings that the quant ensemble wants to exit (target == 0)
	for _, p := range positions {
		if _, inModel := sig.CombinedTargets[p.Symbol]; !inModel {
			fmt.Fprintf(&b, "- %s (%s): 当前持仓 %.1f%%，量化模型目标为 0%%（若非高确信自主机动仓可考虑择机减仓/平仓）\n",
				p.Symbol, p.Name, curWeights[p.Symbol]*100)
		}
	}
	return b.String()
}
