package memory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/iMMIQ/fatfish/internal/config"
	"github.com/iMMIQ/fatfish/internal/infer"
	"github.com/iMMIQ/fatfish/internal/model"
)

func boolPtrMem(v bool) *bool { return &v }

func TestGateDistillExtractionFilteringAndRouting(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"answers":{
			"f_0":{"type":"choice","choice":"enduring_fact","probabilities":{"enduring_fact":0.91,"ephemeral_event":0.04,"sarcasm_or_joke":0.03,"nickname_echo":0.01,"sensitive_privacy_drop":0.01},"confidence":0.91},
			"f_1":{"type":"choice","choice":"ephemeral_event","probabilities":{"enduring_fact":0.05,"ephemeral_event":0.88,"sarcasm_or_joke":0.04,"nickname_echo":0.02,"sensitive_privacy_drop":0.01},"confidence":0.88},
			"f_2":{"type":"choice","choice":"sarcasm_or_joke","probabilities":{"enduring_fact":0.05,"ephemeral_event":0.05,"sarcasm_or_joke":0.85,"nickname_echo":0.03,"sensitive_privacy_drop":0.02},"confidence":0.85},
			"f_3":{"type":"choice","choice":"sensitive_privacy_drop","probabilities":{"enduring_fact":0.02,"ephemeral_event":0.03,"sarcasm_or_joke":0.05,"nickname_echo":0.05,"sensitive_privacy_drop":0.85},"confidence":0.85},
			"j_0":{"type":"noul","noul":0.20,"confidence":0.80},
			"j_1":{"type":"noul","noul":0.88,"confidence":0.88},
			"l_0":{"type":"noul","noul":0.15,"confidence":0.85},
			"l_1":{"type":"noul","noul":0.90,"confidence":0.90}
		}}`))
	}))
	defer srv.Close()

	hub := infer.NewHub(config.ModelsConfig{
		Decision: config.ModelEndpointConfig{
			Enabled: boolPtrMem(true),
			BaseURL: srv.URL + "/v1beta",
			APIKey:  "k",
			Model:   "gemini-decision-2",
		},
	})
	svc := NewService(nil, hub, 2048, nil)
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "20001")

	ext := EpisodeExtraction{
		CandidateFacts: []struct {
			MemberID string `json:"member_id"`
			Slot     string `json:"slot,omitempty"`
			Fact     string `json:"fact"`
			Serious  bool   `json:"serious"`
		}{
			{MemberID: "10002", Slot: "occupation", Fact: "从事后端开发", Serious: false},
			{MemberID: "10002", Slot: "preference", Fact: "下周去东京出差", Serious: true},
			{MemberID: "10002", Slot: "occupation", Fact: "华尔街管理百亿基金", Serious: false},
			{MemberID: "10002", Slot: "preference", Fact: "吃处方药调理睡眠", Serious: true},
		},
		CandidateJokes: []struct {
			MemberID string `json:"member_id"`
			Joke     string `json:"joke"`
		}{
			{MemberID: "10002", Joke: "低俗垃圾话"},
			{MemberID: "10002", Joke: "每天立flag早睡结果凌晨三点还在群里"},
		},
		CandidateLore: []struct {
			Term    string `json:"term"`
			Meaning string `json:"meaning"`
		}{
			{Term: "吃饭", Meaning: "日常进食"},
			{Term: "老鱼窝", Meaning: "群里指代周末固定线下聚餐的小馆"},
		},
	}

	validSenders := map[string]string{"10002": "Alice"}
	svc.gateDistillExtraction(context.Background(), ch, "u_10002: chat transcript", &ext, validSenders, map[string]string{"alice": "10002"}, map[string]bool{})

	if len(ext.CandidateFacts) != 1 || ext.CandidateFacts[0].Fact != "从事后端开发" || !ext.CandidateFacts[0].Serious {
		t.Fatalf("unexpected kept facts: %+v", ext.CandidateFacts)
	}
	if len(ext.RecentEvents) != 1 || ext.RecentEvents[0].Event != "下周去东京出差" {
		t.Fatalf("expected ephemeral fact routed to RecentEvents, got %+v", ext.RecentEvents)
	}
	if len(ext.CandidateJokes) != 1 || ext.CandidateJokes[0].Joke != "每天立flag早睡结果凌晨三点还在群里" {
		t.Fatalf("unexpected kept jokes: %+v", ext.CandidateJokes)
	}
	if len(ext.CandidateLore) != 1 || ext.CandidateLore[0].Term != "老鱼窝" {
		t.Fatalf("unexpected kept lore: %+v", ext.CandidateLore)
	}
}

func TestGateDistillExtractionPrimaryFirstAndFallbackToSystemOne(t *testing.T) {
	ch := model.MakeChannelID("onebot", "10001", model.ChannelGroup, "20001")
	validSenders := map[string]string{"10002": "Alice"}

	makeExt := func() EpisodeExtraction {
		return EpisodeExtraction{
			CandidateFacts: []struct {
				MemberID string `json:"member_id"`
				Slot     string `json:"slot,omitempty"`
				Fact     string `json:"fact"`
				Serious  bool   `json:"serious"`
			}{
				{MemberID: "10002", Slot: "occupation", Fact: "华尔街管理百亿基金", Serious: false},
			},
			CandidateJokes: []struct {
				MemberID string `json:"member_id"`
				Joke     string `json:"joke"`
			}{
				{MemberID: "10002", Joke: "今天吃了午饭"},
			},
		}
	}

	const filterResp = `{"answers":{
		"f_0":{"type":"choice","choice":"sarcasm_or_joke","probabilities":{"enduring_fact":0.04,"ephemeral_event":0.03,"sarcasm_or_joke":0.89,"nickname_echo":0.02,"sensitive_privacy_drop":0.02},"confidence":0.89},
		"j_0":{"type":"noul","noul":0.15,"confidence":0.85}
	}}`

	t.Run("primary decision preferred over healthy local fallback", func(t *testing.T) {
		var primaryCalls, fallbackCalls atomic.Int32
		primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			primaryCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(filterResp))
		}))
		defer primarySrv.Close()

		fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fallbackCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(filterResp))
		}))
		defer fallbackSrv.Close()

		hub := infer.NewHub(config.ModelsConfig{
			Decision: config.ModelEndpointConfig{
				Enabled: boolPtrMem(true),
				BaseURL: primarySrv.URL + "/v1beta",
				APIKey:  "k",
				Model:   "gemini-decision-2",
			},
			DecisionFallback: config.ModelEndpointConfig{
				Enabled:  boolPtrMem(true),
				Protocol: "systemone",
				BaseURL:  fallbackSrv.URL + "/v1",
				APIKey:   "local-k",
				Model:    "vllm-d3-mini",
			},
		})
		svc := NewService(nil, hub, 2048, nil)
		ext := makeExt()
		svc.gateDistillExtraction(context.Background(), ch, "u_10002: chat transcript", &ext, validSenders, map[string]string{"alice": "10002"}, map[string]bool{})

		if primaryCalls.Load() != 1 || fallbackCalls.Load() != 0 {
			t.Fatalf("expected primary=1 fallback=0, got primary=%d fallback=%d", primaryCalls.Load(), fallbackCalls.Load())
		}
		if len(ext.CandidateFacts) != 0 || len(ext.CandidateJokes) != 0 {
			t.Fatalf("expected candidates filtered by primary, got facts=%+v jokes=%+v", ext.CandidateFacts, ext.CandidateJokes)
		}
	})

	t.Run("fails over to local systemone when primary decision is unavailable", func(t *testing.T) {
		var primaryCalls, fallbackCalls atomic.Int32
		primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			primaryCalls.Add(1)
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		}))
		defer primarySrv.Close()

		fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fallbackCalls.Add(1)
			if r.URL.Path != "/v1/systemone" {
				http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(filterResp))
		}))
		defer fallbackSrv.Close()

		hub := infer.NewHub(config.ModelsConfig{
			Decision: config.ModelEndpointConfig{
				Enabled: boolPtrMem(true),
				BaseURL: primarySrv.URL + "/v1beta",
				APIKey:  "k",
				Model:   "gemini-decision-2",
			},
			DecisionFallback: config.ModelEndpointConfig{
				Enabled:  boolPtrMem(true),
				Protocol: "systemone",
				BaseURL:  fallbackSrv.URL + "/v1",
				APIKey:   "local-k",
				Model:    "vllm-d3-mini",
			},
		})
		svc := NewService(nil, hub, 2048, nil)
		ext := makeExt()
		svc.gateDistillExtraction(context.Background(), ch, "u_10002: chat transcript", &ext, validSenders, map[string]string{"alice": "10002"}, map[string]bool{})

		if primaryCalls.Load() != 1 || fallbackCalls.Load() != 1 {
			t.Fatalf("expected primary=1 fallback=1, got primary=%d fallback=%d", primaryCalls.Load(), fallbackCalls.Load())
		}
		if len(ext.CandidateFacts) != 0 || len(ext.CandidateJokes) != 0 {
			t.Fatalf("expected candidates filtered by fallback, got facts=%+v jokes=%+v", ext.CandidateFacts, ext.CandidateJokes)
		}
	})
}
