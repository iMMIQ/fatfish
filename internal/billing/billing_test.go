package billing

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/store"
)

func TestBillingUsageLedgerMapsHardCapZhipuAndBigQuery(t *testing.T) {
	st, err := store.Open(t.TempDir(), 1280, 10)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Mock Zhipu monitor server (verifies bare-key fallback -> Bearer works too).
	zhipuSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "quota/limit") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"limits": []map[string]any{
						{"type": "TOKENS_LIMIT", "unit": 3, "number": 5, "currentValue": 40, "usage": 100, "remaining": 60, "percentage": 40, "nextResetTime": time.Now().Add(2 * time.Hour).UnixMilli()},
						{"type": "TIME_LIMIT", "currentValue": 120, "usage": 1000, "remaining": 880, "percentage": 12},
					},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"totalUsage": map[string]any{"totalNetworkSearchCount": 55, "totalWebReadMcpCount": 12}},
		})
	}))
	defer zhipuSrv.Close()

	// Generate temporary RSA key for BigQuery OAuth JWT mock.
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen rsa key: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)})
	saPath := filepath.Join(t.TempDir(), "sa.json")
	saJSON, _ := json.Marshal(map[string]string{
		"client_email": "billing@example.iam.gserviceaccount.com",
		"private_key":  string(pemBytes),
		"project_id":   "demo-proj",
	})
	_ = os.WriteFile(saPath, saJSON, 0o600)

	bqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/token") {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "mock-tok", "expires_in": 3600})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rows": []map[string]any{
				{"f": []map[string]any{
					{"v": "Generative Language API"},
					{"v": "Gemini Input Tokens"},
					{"v": "USD"},
					{"v": "4.25"},
					{"v": "-1.00"},
				}},
			},
		})
	}))
	defer bqSrv.Close()

	enforce := true
	svc := NewService(st, config.BillingConfig{
		USDCNYRate:      7.20,
		ZhipuMonitorURL: zhipuSrv.URL,
		ZhipuAPIKey:     "zhipu-test-key",
		MapsLimits: config.MapsQuotaConfig{
			AMapSearchMonthly:   2,
			GooglePlacesMonthly: 950,
			GoogleRoutesMonthly: 9000,
			EnforceHardCap:      &enforce,
		},
		BigQuery: config.BigQueryBillingConfig{
			Enabled:         true,
			CredentialsFile: saPath,
			ProjectID:       "demo-proj",
			Table:           "demo-proj.billing.gcp_billing_export_v1_012345",
		},
	}, config.ModelsConfig{}, time.UTC, nil)
	svc.oauthURL = bqSrv.URL + "/token"
	svc.bqBaseURL = bqSrv.URL

	// 1. Record Gemini chat + search + image + decision usage.
	svc.Record(infer.UsageEvent{Provider: "google", Role: "primary", ModelID: "gemini-2.5-flash", SKU: "chat", PromptTokens: 1_000_000, CachedTokens: 500_000, CompletionTokens: 100_000, LatencyMs: 400})
	svc.Record(infer.UsageEvent{Provider: "google", Role: "google_search", ModelID: "gemini-2.5-flash", SKU: "search_grounding", PromptTokens: 1000, CompletionTokens: 200})
	svc.Record(infer.UsageEvent{Provider: "google", Role: "image", ModelID: "gemini-image", SKU: "image_gen"})
	svc.Record(infer.UsageEvent{Provider: "google", Role: "decision", ModelID: "gemini-decision-2", SKU: "decision", PromptTokens: 2000})

	// 2. Maps monthly hard cap blocks after 2 calls.
	if !svc.AllowMapsSKU("amap", "place_text") {
		t.Fatal("expected first call allowed")
	}
	svc.RecordMapsSKU("amap", "place_text", true, 50)
	svc.RecordMapsSKU("amap", "place_text", true, 60)
	if svc.AllowMapsSKU("amap", "place_text") {
		t.Fatal("expected hard cap triggered after 2 calls")
	}

	svc.Flush(context.Background())

	// 3. Sync Zhipu + BigQuery snapshots.
	msg, err := svc.SyncNow(context.Background())
	if err != nil {
		t.Fatalf("SyncNow failed: %v (%s)", err, msg)
	}

	// 4. Verify consolidated summary.
	sum, err := svc.Summary(context.Background(), 7)
	if err != nil {
		t.Fatalf("Summary failed: %v", err)
	}
	if sum.GeminiCalls != 1 || sum.GeminiCachePct != 50.0 {
		t.Fatalf("unexpected gemini stats: calls=%d cache=%.1f", sum.GeminiCalls, sum.GeminiCachePct)
	}
	if sum.TodayEstUSD <= 0.10 {
		t.Fatalf("expected positive estimated USD cost, got %v", sum.TodayEstUSD)
	}
	if sum.Zhipu == nil || len(sum.Zhipu.Limits) != 2 || sum.Zhipu.SearchHits != 55 {
		t.Fatalf("unexpected zhipu snapshot: %+v", sum.Zhipu)
	}
	if sum.BigQuery == nil || sum.BigQuery.NetCost != 3.25 || len(sum.BigQuery.TopSKUs) != 1 {
		t.Fatalf("unexpected bigquery snapshot: %+v", sum.BigQuery)
	}
	if !sum.MapsQuotas[0].Capped {
		t.Fatalf("expected amap place_text capped in summary: %+v", sum.MapsQuotas[0])
	}
}

func TestDeepSeekCostEstimation(t *testing.T) {
	svc := NewService(nil, config.BillingConfig{USDCNYRate: 7.2}, config.ModelsConfig{}, time.UTC, nil)
	searchUSD := svc.estimateRowCostUSD(store.APIUsageRow{
		Provider: "deepseek", Role: "deepseek_search", ModelID: "deepseek-search", SKU: "deepseek_search",
		Calls: 12, Errors: 2, // 10 billable calls => $0.0075
	})
	if searchUSD < 0.0074 || searchUSD > 0.0076 {
		t.Fatalf("unexpected deepseek_search cost: %v", searchUSD)
	}
	imgUSD := svc.estimateRowCostUSD(store.APIUsageRow{
		Provider: "deepseek", Role: "image_search", ModelID: "deepseek-flash", SKU: "image_search",
		Calls: 1, PromptTokens: 1_000_000, CachedTokens: 500_000, CompletionTokens: 100_000,
	})
	if imgUSD <= 0.15 || imgUSD >= 0.30 {
		t.Fatalf("unexpected deepseek image_search cost: %v", imgUSD)
	}
}
