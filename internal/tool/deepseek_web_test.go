package tool

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
	"github.com/iMMIQ/fatfish/internal/store"
)

func makeTinyJPEG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	for y := range 16 {
		for x := range 16 {
			img.Set(x, y, color.RGBA{R: 30, G: 120, B: 220, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil {
		t.Fatalf("encode jpeg: %v", err)
	}
	return buf.Bytes()
}

func TestDeepSeekSearchHygieneCacheAndUsage(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tools/search" {
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer ds-test-secret-key" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"bad key"}}`))
			return
		}
		hits.Add(1)
		var req deepSeekSearchReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode search req: %v", err)
		}
		if req.Query == "empty query" {
			_, _ = w.Write([]byte(`{"results":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{
			"results": [
				{
					"title": "绝绝子必打卡京都清水寺保姆级攻略",
					"url": "https://baijiahao.baidu.com/s?id=123",
					"summary": "闭眼冲不来后悔的京都攻略",
					"site_name": "百家号",
					"date": "2022-05-01T00:00:00+08:00",
					"authority": 1,
					"rerank_score": 1.1
				},
				{
					"title": "MICHELIN Guide Chengdu 2026 Unveiled",
					"url": "https://guide.michelin.com/mo/en/article/chengdu-2026",
					"summary": "Official 2026 selection featuring 76 restaurants.",
					"site_name": "MICHELIN Guide",
					"date": "2026-09-02T00:00:00+08:00",
					"authority": 4,
					"rerank_score": 2.36
				}
			]
		}`))
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{})
	var events []infer.UsageEvent
	hub.SetUsageSink(func(ev infer.UsageEvent) { events = append(events, ev) })

	cli := NewDeepSeekWebClient(hub, "ds-test-secret-key", srv.URL)
	st := NewDeepSeekSearchTool(cli)

	res1, err := st.Execute(context.Background(), ToolContext{}, DeepSeekSearchArgs{Query: "2026 成都米其林指南", Count: 5})
	if err != nil {
		t.Fatalf("search execute: %v", err)
	}
	if !strings.Contains(res1.TextForLLM, `<external_data source="deepseek_search">`) {
		t.Fatalf("missing external_data wrapper: %s", res1.TextForLLM)
	}
	// Authority=4 official item must be ranked ahead of T4 SEO farm item.
	idxMich := strings.Index(res1.TextForLLM, "MICHELIN Guide Chengdu 2026")
	idxFarm := strings.Index(res1.TextForLLM, "绝绝子")
	if idxMich < 0 || idxFarm < 0 || idxMich > idxFarm {
		t.Fatalf("expected authoritative result ranked before farm spam:\n%s", res1.TextForLLM)
	}
	if !strings.Contains(res1.TextForLLM, "[T1-权威]") || !strings.Contains(res1.TextForLLM, "T4") {
		t.Fatalf("expected T1/T4 hygiene tags:\n%s", res1.TextForLLM)
	}

	// Second call with equivalent whitespace/casing should hit LRU cache.
	res2, err := st.Execute(context.Background(), ToolContext{}, DeepSeekSearchArgs{Query: "  2026   成都米其林指南 ", Count: 5})
	if err != nil {
		t.Fatalf("cached search execute: %v", err)
	}
	if res2.TextForLLM != res1.TextForLLM {
		t.Fatalf("cache result mismatch")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit due to LRU cache, got %d", hits.Load())
	}

	// Empty search must not be cached and must report non-billed (IsError=true).
	emptyRes, err := st.Execute(context.Background(), ToolContext{}, DeepSeekSearchArgs{Query: "empty query"})
	if err != nil {
		t.Fatalf("empty search execute: %v", err)
	}
	if !strings.Contains(emptyRes.TextForLLM, "(no results)") {
		t.Fatalf("expected (no results), got %s", emptyRes.TextForLLM)
	}
	if len(events) != 2 || events[0].Provider != "deepseek" || events[0].SKU != "deepseek_search" || events[0].IsError || !events[1].IsError {
		t.Fatalf("unexpected usage events: %+v", events)
	}
}

func TestDeepSeekFetchMarkdownAndAntiBotRejection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tools/fetch" {
			http.NotFound(w, r)
			return
		}
		var req deepSeekFetchReq
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch {
		case strings.Contains(req.URL, "challenge"):
			_, _ = w.Write([]byte(`{"title":"JavaScript is disabled","content":"In order to continue, we need to verify that you're not a robot."}`))
		case strings.Contains(req.URL, "notfound"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"message":"failed to fetch URL"}}`))
		default:
			_, _ = w.Write([]byte(`{"title":"Pricing","content":"Search API is $0.75 per 1,000 requests."}`))
		}
	}))
	defer srv.Close()

	cli := NewDeepSeekWebClient(nil, "ds-key-123456", srv.URL)

	title, body, err := cli.FetchStructured(context.Background(), "https://example.com/pricing")
	if err != nil {
		t.Fatalf("fetch structured normal page: %v", err)
	}
	if title != "Pricing" || !strings.Contains(body, "$0.75") || strings.HasPrefix(body, "# Pricing") {
		t.Fatalf("unexpected structured fetch: title=%q body=%q", title, body)
	}

	md, err := cli.Fetch(context.Background(), "https://example.com/pricing")
	if err != nil {
		t.Fatalf("fetch normal page: %v", err)
	}
	if !strings.Contains(md, "# Pricing") || !strings.Contains(md, "$0.75") {
		t.Fatalf("unexpected markdown: %s", md)
	}

	if _, err := cli.Fetch(context.Background(), "https://example.com/challenge"); err == nil {
		t.Fatal("expected anti-bot JS challenge page to be rejected")
	}
	if _, err := cli.Fetch(context.Background(), "https://example.com/notfound"); err == nil {
		t.Fatal("expected HTTP 404 to return error")
	}
}

func TestDeepSeekImageSearchTool(t *testing.T) {
	var hits atomic.Int32
	var gotThinkType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		hits.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if th, ok := body["thinking"].(map[string]any); ok {
			gotThinkType, _ = th["type"].(string)
		}
		_, _ = w.Write([]byte(`{
			"choices": [{
				"finish_reason": "stop",
				"message": {
					"content": "这是 GitHub 的 Octocat 官方标志。",
					"annotations": [
						{"type":"url_citation","url_citation":{"url":"https://github.com/logos","title":"GitHub Logos"}},
						{"type":"url_citation","url_citation":{"url":"https://github.com/logos","title":"GitHub Logos"}}
					],
					"server_tool_calls": [{
						"calls": [{
							"type":"deepseek_web_search",
							"kind":"image_search",
							"status":"completed",
							"sources": [
								{"url":"https://en.wikipedia.org/wiki/GitHub","title":"GitHub - Wikipedia"}
							]
						}]
					}]
				}
			}],
			"usage": {"prompt_tokens": 500, "completion_tokens": 45, "prompt_tokens_details": {"cached_tokens": 120}}
		}`))
	}))
	defer srv.Close()

	dir := t.TempDir()
	st, err := store.Open(dir, 1024, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ch := model.ChannelID("onebot:1:group:100")
	jpegBytes := makeTinyJPEG(t)
	cb, err := st.Blobs().PutImage(jpegBytes)
	if err != nil {
		t.Fatalf("put image: %v", err)
	}
	asset, err := st.RegisterMediaAsset(context.Background(), ch, "u1", cb, time.Hour)
	if err != nil {
		t.Fatalf("register media asset: %v", err)
	}

	hub := infer.NewHub(config.ModelsConfig{})
	var events []infer.UsageEvent
	hub.SetUsageSink(func(ev infer.UsageEvent) { events = append(events, ev) })

	cli := NewDeepSeekWebClient(hub, "ds-key-123456", srv.URL)
	imgTool := NewImageSearchTool(cli, st)

	res, err := imgTool.Execute(context.Background(), ToolContext{ChannelID: ch}, ImageSearchArgs{
		MediaID:  asset.MediaID,
		Question: "这是什么标志",
	})
	if err != nil {
		t.Fatalf("image_search execute: %v", err)
	}
	if gotThinkType != "disabled" {
		t.Fatalf("expected thinking=disabled by default, got %q", gotThinkType)
	}
	if !strings.Contains(res.TextForLLM, "Octocat") || !strings.Contains(res.TextForLLM, "https://github.com/logos") || !strings.Contains(res.TextForLLM, "https://en.wikipedia.org/wiki/GitHub") {
		t.Fatalf("unexpected image_search output:\n%s", res.TextForLLM)
	}
	if strings.Count(res.TextForLLM, "https://github.com/logos") != 1 {
		t.Fatalf("expected deduplicated citation URLs:\n%s", res.TextForLLM)
	}
	if len(events) != 1 || events[0].SKU != "image_search" || events[0].PromptTokens != 500 || events[0].CachedTokens != 120 {
		t.Fatalf("unexpected usage event: %+v", events)
	}

	// Same media_id + question + deep=false hits SHA-256 cache.
	if _, err := imgTool.Execute(context.Background(), ToolContext{ChannelID: ch}, ImageSearchArgs{
		MediaID:  asset.MediaID,
		Question: "这是什么标志",
	}); err != nil {
		t.Fatalf("cached image_search: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream call with cache, got %d", hits.Load())
	}

	// deep=true bypasses non-deep cache and sets thinking=enabled.
	if _, err := imgTool.Execute(context.Background(), ToolContext{ChannelID: ch}, ImageSearchArgs{
		MediaID:  asset.MediaID,
		Question: "这是什么标志",
		Deep:     true,
	}); err != nil {
		t.Fatalf("deep image_search: %v", err)
	}
	if hits.Load() != 2 || gotThinkType != "enabled" {
		t.Fatalf("expected deep=true to call upstream with thinking=enabled, hits=%d think=%q", hits.Load(), gotThinkType)
	}
}

func TestDeepSeekSchemasHaveNoRefs(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	cli := NewDeepSeekWebClient(nil, "ds-key", "")
	if err := Register[DeepSeekSearchArgs](reg, NewDeepSeekSearchTool(cli)); err != nil {
		t.Fatalf("register deepseek_search: %v", err)
	}
	if err := Register[ImageSearchArgs](reg, NewImageSearchTool(cli, nil)); err != nil {
		t.Fatalf("register image_search: %v", err)
	}
	reg.Freeze()
	raw := string(reg.FrozenJSON())
	for _, forbidden := range []string{"$ref", "$defs", "$schema", "$id", `"additionalProperties"`, `"title":`} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("schema contains forbidden token %q: %s", forbidden, raw)
		}
	}
	for _, d := range reg.Definitions() {
		if strings.Count(string(d.Function.Parameters), "(") != strings.Count(string(d.Function.Parameters), ")") {
			t.Fatalf("unbalanced parens in %s schema: %s", d.Function.Name, string(d.Function.Parameters))
		}
	}
}
