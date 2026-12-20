package billing

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"github.com/iMMIQ/fatfish/internal/store"
)

func (s *Service) zhipuAPIKey() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.cfg.IsZhipuMonitorEnabled() {
		return ""
	}
	if k := strings.TrimSpace(s.cfg.ZhipuAPIKey); k != "" {
		return k
	}
	for _, ep := range []struct{ url, key string }{
		{s.modelsCfg.PrimaryFallback.BaseURL, s.modelsCfg.PrimaryFallback.APIKey},
		{s.modelsCfg.Fast.BaseURL, s.modelsCfg.Fast.APIKey},
		{s.modelsCfg.Primary.BaseURL, s.modelsCfg.Primary.APIKey},
		{s.modelsCfg.Translate.BaseURL, s.modelsCfg.Translate.APIKey},
	} {
		if strings.Contains(strings.ToLower(ep.url), "bigmodel.cn") && strings.TrimSpace(ep.key) != "" {
			return strings.TrimSpace(ep.key)
		}
	}
	return ""
}

func (s *Service) fetchZhipuJSON(ctx context.Context, path, apiKey string) ([]byte, error) {
	s.mu.RLock()
	base := s.zhipuBase
	cli := s.httpCli
	s.mu.RUnlock()
	u := base + path
	// Zhipu Coding Plan monitor endpoints accept bare key first; fall back to Bearer prefix on 401.
	var lastErr error
	for _, auth := range []string{apiKey, "Bearer " + apiKey} {
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		req, err := http.NewRequestWithContext(rctx, http.MethodGet, u, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		req.Header.Set("Authorization", auth)
		req.Header.Set("Accept", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			cancel()
			return nil, err
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		resp.Body.Close()
		cancel()
		if resp.StatusCode == http.StatusUnauthorized && auth == apiKey {
			lastErr = fmt.Errorf("zhipu monitor HTTP 401")
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("zhipu monitor HTTP %d", resp.StatusCode)
		}
		if !gjson.ValidBytes(body) {
			return nil, fmt.Errorf("zhipu monitor invalid json")
		}
		return body, nil
	}
	return nil, lastErr
}

// SyncZhipu polls Zhipu BigModel / Coding Plan quota limits and MCP tool usage stats.
func (s *Service) SyncZhipu(ctx context.Context) error {
	key := s.zhipuAPIKey()
	if key == "" {
		return nil
	}
	now := time.Now()
	raw, err := s.fetchZhipuJSON(ctx, "/api/monitor/usage/quota/limit", key)
	if err != nil {
		_ = s.store.SaveBillingSnapshot(ctx, store.BillingSnapshot{
			Provider: "zhipu_quota", PeriodKey: "latest", ErrorText: err.Error(), FetchedAt: now.UnixMilli(),
		})
		return err
	}
	snap := ZhipuQuotaSnapshot{
		FetchedAt: now.In(s.loc).Format("01-02 15:04"),
	}
	for _, lim := range gjson.GetBytes(raw, "data.limits").Array() {
		typ := strings.TrimSpace(lim.Get("type").String())
		unit := lim.Get("unit").Int()
		num := lim.Get("number").Int()
		label := typ
		switch {
		case strings.Contains(typ, "TOKENS"):
			if num > 0 && unit == 3 {
				label = fmt.Sprintf("%d小时 Token 窗口", num)
			} else if num > 0 && unit == 6 {
				label = fmt.Sprintf("%d天周 Token 窗口", num)
			} else {
				label = "Token 滚动窗口"
			}
		case strings.Contains(typ, "TIME_LIMIT"):
			label = "MCP / 工具 30天额度"
		}
		resetText := ""
		if ms := lim.Get("nextResetTime").Int(); ms > 0 {
			resetText = time.UnixMilli(ms).In(s.loc).Format("01-02 15:04")
		}
		snap.Limits = append(snap.Limits, ZhipuLimitItem{
			Label:         label,
			Type:          typ,
			Used:          lim.Get("currentValue").Float(),
			Limit:         lim.Get("usage").Float(),
			Remaining:     lim.Get("remaining").Float(),
			Percentage:    lim.Get("percentage").Float(),
			NextResetText: resetText,
		})
	}
	// Best-effort tool usage summary.
	if toolRaw, terr := s.fetchZhipuJSON(ctx, "/api/monitor/usage/tool-usage", key); terr == nil {
		if t := gjson.GetBytes(toolRaw, "data.totalUsage.totalNetworkSearchCount"); t.Exists() {
			snap.SearchHits = t.Int()
		}
		if t := gjson.GetBytes(toolRaw, "data.totalUsage.totalWebReadMcpCount"); t.Exists() {
			snap.ToolCalls = t.Int()
		}
		if snap.ToolCalls == 0 {
			snap.ToolCalls = gjson.GetBytes(toolRaw, "data.totalUsage.totalCount").Int()
		}
	}
	b, _ := json.Marshal(snap)
	return s.store.SaveBillingSnapshot(ctx, store.BillingSnapshot{
		Provider: "zhipu_quota", PeriodKey: "latest", PayloadJSON: string(b), FetchedAt: now.UnixMilli(),
	})
}

func _() { _ = cmp.Or("", "") }
