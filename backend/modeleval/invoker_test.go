package modeleval

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/storage"
)

func TestInvoker_ChatStreamThroughRealEngine(t *testing.T) {
	env := newTestEnv(t)
	inv := &Invoker{Handler: env.router, Usage: env.usage}
	res := inv.Invoke(context.Background(), InvokeRequest{
		GatewayKeyID: env.key.ID, Protocol: ProtocolChat, Model: "test-model",
		Prompt: PromptSpec{User: "1+20=?", MaxOutputTokens: 1024, Stream: true}, Effort: "high",
	})
	if res.Err != nil {
		t.Fatalf("invoke err: %v", res.Err)
	}
	if res.HTTPStatus != http.StatusOK {
		t.Fatalf("status = %d body=%s", res.HTTPStatus, res.Body)
	}
	if res.RequestID == "" {
		t.Fatal("missing request id header")
	}
	if res.Output.Text != "答案是 21。" {
		t.Fatalf("text = %q", res.Output.Text)
	}
	if !strings.Contains(res.Output.Reasoning, "21") {
		t.Fatalf("reasoning = %q", res.Output.Reasoning)
	}
	if res.ClientFirstTokenMS == nil {
		t.Fatal("client first token not measured")
	}
	if res.FinalUsage == nil || len(res.Attempts) == 0 {
		t.Fatal("usage log not found by request id")
	}
	if res.FinalUsage.RequestID != res.RequestID || res.FinalUsage.OutputTokens != 20 {
		t.Fatalf("usage = %+v", res.FinalUsage)
	}
	if res.FinalUsage.ReasoningEffort != "high" {
		t.Fatalf("usage effort echo = %q", res.FinalUsage.ReasoningEffort)
	}
	calls := env.upstream.snapshot()
	if len(calls) != 1 {
		t.Fatalf("upstream calls = %d", len(calls))
	}
	if !strings.HasPrefix(calls[0].UserAgent, "UpstreamOps-ModelEval/") {
		t.Fatalf("upstream UA = %q", calls[0].UserAgent)
	}
	if calls[0].Body["reasoning_effort"] != "high" {
		t.Fatalf("upstream body reasoning_effort = %v", calls[0].Body["reasoning_effort"])
	}
	if calls[0].Body["model"] != "test-model" {
		t.Fatalf("upstream model = %v", calls[0].Body["model"])
	}
}

func TestInvoker_ResponsesAndAnthropic(t *testing.T) {
	env := newTestEnv(t)
	inv := &Invoker{Handler: env.router, Usage: env.usage}
	for _, proto := range []string{ProtocolResponses, ProtocolAnthropic} {
		res := inv.Invoke(context.Background(), InvokeRequest{
			GatewayKeyID: env.key.ID, Protocol: proto, Model: "test-model",
			Prompt: PromptSpec{User: "1+20=?", MaxOutputTokens: 4096}, Effort: "low",
		})
		if res.Err != nil || res.HTTPStatus != http.StatusOK {
			t.Fatalf("%s: err=%v status=%d body=%s", proto, res.Err, res.HTTPStatus, res.Body)
		}
		if res.Output.Text != "答案是 21。" {
			t.Fatalf("%s text = %q", proto, res.Output.Text)
		}
		if res.FinalUsage == nil {
			t.Fatalf("%s: usage missing", proto)
		}
	}
	calls := env.upstream.snapshot()
	if len(calls) != 2 {
		t.Fatalf("calls = %d", len(calls))
	}
	if r, _ := calls[0].Body["reasoning"].(map[string]any); r == nil || r["effort"] != "low" {
		t.Fatalf("responses reasoning = %v", calls[0].Body["reasoning"])
	}
	th, _ := calls[1].Body["thinking"].(map[string]any)
	if th == nil || th["type"] != "enabled" {
		t.Fatalf("anthropic thinking = %v", calls[1].Body["thinking"])
	}
	if b, _ := th["budget_tokens"].(float64); b <= 0 || b >= 4096 {
		t.Fatalf("anthropic budget = %v", th["budget_tokens"])
	}
}

func TestInternalAuth_CannotBeForgedFromHTTP(t *testing.T) {
	env := newTestEnv(t)
	body := `{"model":"test-model","messages":[{"role":"user","content":"hi"}]}`
	forged := []map[string]string{
		nil,
		{"X-Internal-Gateway-Key": "1"},
		{"X-Upstream-Ops-Internal": "1", "X-Gateway-Key-Id": "1"},
		{"Authorization": "Bearer internal:1"},
	}
	for _, h := range forged {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range h {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		env.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("headers %v: status = %d, want 401", h, rec.Code)
		}
	}
	if n := len(env.upstream.snapshot()); n != 0 {
		t.Fatalf("forged requests reached upstream %d times", n)
	}

	// 真实密钥照常可用
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	rec := httptest.NewRecorder()
	env.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("real key status = %d body=%s", rec.Code, rec.Body.String())
	}

	// 进程内鉴权仍校验密钥状态
	must(t, env.db.Model(&storage.GatewayKey{}).Where("id = ?", env.key.ID).Update("status", storage.GatewayKeyStatusDisabled).Error)
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req = req.WithContext(gateway.WithInternalGatewayKey(req.Context(), env.key.ID))
	rec = httptest.NewRecorder()
	env.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("disabled key via internal auth: status = %d", rec.Code)
	}
	// 不存在的密钥 ID
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req = req.WithContext(gateway.WithInternalGatewayKey(req.Context(), 9999))
	rec = httptest.NewRecorder()
	env.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown key via internal auth: status = %d", rec.Code)
	}
}

// stubUsageLookup 模拟仅落库部分尝试或延迟落库的 UsageLookup。
type stubUsageLookup struct {
	mu   sync.Mutex
	rows []storage.GatewayUsageLog
}

func (s *stubUsageLookup) ListByRequestID(requestID string) ([]storage.GatewayUsageLog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]storage.GatewayUsageLog, 0, len(s.rows))
	for _, r := range s.rows {
		if r.RequestID == requestID {
			out = append(out, r)
		}
	}
	return out, nil
}

func (s *stubUsageLookup) set(rows ...storage.GatewayUsageLog) {
	s.mu.Lock()
	s.rows = append([]storage.GatewayUsageLog(nil), rows...)
	s.mu.Unlock()
}

func TestInvoker_NormalizeAttemptsDedupeAndOrder(t *testing.T) {
	raw := []storage.GatewayUsageLog{
		{Attempt: 2, StatusCode: 500, Success: false},
		{Attempt: 1, StatusCode: 503, Success: false},
		{Attempt: 2, StatusCode: 200, Success: true, OutputTokens: 33},
	}
	got, final := normalizeUsageAttempts(raw)
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2: %+v", len(got), got)
	}
	if got[0].Attempt != 1 || got[0].StatusCode != 503 {
		t.Fatalf("attempt 1 = %+v", got[0])
	}
	if got[1].Attempt != 2 || !got[1].Success || got[1].OutputTokens != 33 {
		t.Fatalf("attempt 2 = %+v", got[1])
	}
	if final == nil || final.Attempt != 2 || !final.Success || final.OutputTokens != 33 {
		t.Fatalf("final = %+v", final)
	}
}

func newWriteBehindFailoverEnv(t *testing.T) *testEnv {
	t.Helper()
	env := newTestEnv(t)
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"message":"primary overloaded","type":"server_error"}}`)
	}))
	t.Cleanup(failSrv.Close)

	cipher, err := crypto.NewCipher("modeleval-test-secret")
	must(t, err)
	upKey, err := cipher.Encrypt("sk-fail-upstream")
	must(t, err)
	failProvider := &storage.GatewayProvider{
		Name: "fail-primary", BaseURL: failSrv.URL, APIKeyCipher: upKey,
		UpstreamProtocol: "auto", AuthStyle: "both", Enabled: true, DefaultBillingRate: 1,
	}
	must(t, env.db.Create(failProvider).Error)
	must(t, env.db.Model(&storage.GatewayGroup{}).Where("id = ?", env.group.ID).Updates(map[string]any{
		"retry_enabled": true, "retry_count": 0, "failover_enabled": true, "failover_max": 2,
		"load_balance_mode": "ordered",
	}).Error)
	must(t, env.db.Model(&storage.GatewayRoute{}).Where("gateway_group_id = ?", env.group.ID).Update("position", 2).Error)
	failRoute := &storage.GatewayRoute{
		GatewayGroupID: env.group.ID, Position: 1, SourceKind: storage.GatewayRouteSourceProvider,
		GatewayProviderID: failProvider.ID, Weight: 2, RateConvertMode: "raw", RateConvertValue: 1,
		BillingRateMultiplier: 1, Enabled: true, UpstreamProtocol: "auto", Concurrency: 100,
	}
	must(t, env.db.Create(failRoute).Error)
	// 开启真实 write-behind（500ms 批量落库）；测试不 sleep 等待 flush，验证 collector 同步拿到全部尝试。
	env.svc.StartWriteBehind()
	t.Cleanup(env.svc.Stop)
	return env
}

func TestInvoker_WriteBehindFailoverCollectsAllAttempts(t *testing.T) {
	env := newWriteBehindFailoverEnv(t)

	// 即使 UsageLookup 故意返回残缺的失败 attempt 1，Invoker 也应优先使用同步 collector 拿到的完整结果。
	staleLookup := &stubUsageLookup{}
	inv := &Invoker{Handler: env.router, Usage: staleLookup, UsageWait: 200 * time.Millisecond}
	start := time.Now()
	res := inv.Invoke(context.Background(), InvokeRequest{
		GatewayKeyID: env.key.ID, Protocol: ProtocolChat, Model: "test-model",
		Prompt: PromptSpec{User: "1+20=?", MaxOutputTokens: 1024, Stream: false},
	})
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("Invoke should not wait for write-behind flush, elapsed=%s", elapsed)
	}
	if res.Err != nil || res.HTTPStatus != http.StatusOK {
		t.Fatalf("err=%v status=%d body=%s", res.Err, res.HTTPStatus, res.Body)
	}
	if len(res.Attempts) != 2 {
		t.Fatalf("attempts = %d, want 2: %+v", len(res.Attempts), res.Attempts)
	}
	if res.Attempts[0].Attempt != 1 || res.Attempts[0].Success || res.Attempts[0].StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("attempt 1 = %+v", res.Attempts[0])
	}
	if res.FinalUsage == nil || res.FinalUsage.Attempt != 2 || !res.FinalUsage.Success || res.FinalUsage.ActualCost <= 0 {
		t.Fatalf("final usage = %+v", res.FinalUsage)
	}

	// 端到端通过 Runner（开启 write-behind，全新环境确保首条路由未进入冷却）：
	// 断言模型测试拿到最终成功记录、完整 2 次 attempts 与费用，且不误判失败。
	env2 := newWriteBehindFailoverEnv(t)
	env2.runner.invoker.Usage = staleLookup
	c := env2.customCase(t, "wb-failover", 1024, false)
	run, err := env2.runner.Start(StartOptions{Spec: RunSpec{
		GatewayKeyID: env2.key.ID, Models: []string{"test-model"}, CaseIDs: []uint{c.ID}, Protocols: []string{ProtocolChat},
	}})
	must(t, err)
	final := env2.waitRun(t, run.ID)
	if final.Status != storage.ModelEvalRunSucceeded || final.Passed != 1 || final.ActualCost <= 0 {
		t.Fatalf("run = %+v", final)
	}
	results, err := env2.store.ListResults(run.ID)
	must(t, err)
	if len(results) != 1 || results[0].Status != storage.ModelEvalResultPass || results[0].AttemptCount != 2 ||
		results[0].ActualCost <= 0 || results[0].InputTokens != 100 || results[0].OutputTokens != 20 {
		t.Fatalf("result = %+v", results)
	}
}

func TestInvoker_CancelTimeoutAndFallbackUsage(t *testing.T) {
	t.Run("collector keeps success record even if ctx cancels after ServeHTTP writes usage", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-cancel-ok")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"21"}}]}`)
			// 网关在 ServeHTTP 内触发 collector，随后 ctx 取消
			cancel()
		})
		lookup := &stubUsageLookup{}
		lookup.set(
			storage.GatewayUsageLog{RequestID: "req-cancel-ok", Attempt: 1, Success: false, StatusCode: 503},
			storage.GatewayUsageLog{RequestID: "req-cancel-ok", Attempt: 2, Success: true, StatusCode: 200, OutputTokens: 20, ActualCost: 0.002},
		)
		inv := &Invoker{Handler: handler, Usage: lookup, UsageWait: 100 * time.Millisecond}
		res := inv.Invoke(ctx, InvokeRequest{
			GatewayKeyID: 1, Protocol: ProtocolChat, Model: "test-model",
			Prompt: PromptSpec{User: "1+20=?", MaxOutputTokens: 100},
		})
		if res.FinalUsage == nil || !res.FinalUsage.Success || res.FinalUsage.Attempt != 2 || len(res.Attempts) != 2 {
			t.Fatalf("fallback on canceled ctx lost success record: attempts=%+v final=%+v", res.Attempts, res.FinalUsage)
		}
	})

	t.Run("waitUsage fallback does not stop at first failed row", func(t *testing.T) {
		lookup := &stubUsageLookup{}
		lookup.set(storage.GatewayUsageLog{RequestID: "req-delayed-2", Attempt: 1, Success: false, StatusCode: 503})
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set(gateway.HeaderUpstreamOpsRequestID, "req-delayed-2")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"21"}}]}`)
			go func() {
				time.Sleep(40 * time.Millisecond)
				lookup.set(
					storage.GatewayUsageLog{RequestID: "req-delayed-2", Attempt: 1, Success: false, StatusCode: 503},
					storage.GatewayUsageLog{RequestID: "req-delayed-2", Attempt: 2, Success: true, StatusCode: 200, ActualCost: 0.003},
				)
			}()
		})
		inv := &Invoker{Handler: handler, Usage: lookup, UsageWait: 180 * time.Millisecond}
		res := inv.Invoke(context.Background(), InvokeRequest{
			GatewayKeyID: 1, Protocol: ProtocolChat, Model: "test-model",
			Prompt: PromptSpec{User: "1+20=?", MaxOutputTokens: 100},
		})
		if len(res.Attempts) != 2 || res.FinalUsage == nil || !res.FinalUsage.Success || res.FinalUsage.Attempt != 2 {
			t.Fatalf("fallback stopped too early: attempts=%+v final=%+v", res.Attempts, res.FinalUsage)
		}
	})

	t.Run("real gateway stream timeout still captures usage synchronously with write-behind", func(t *testing.T) {
		env := newTestEnv(t)
		env.svc.StartWriteBehind()
		t.Cleanup(env.svc.Stop)
		env.upstream.mu.Lock()
		env.upstream.delay = 2 * time.Second
		env.upstream.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		inv := &Invoker{Handler: env.router, Usage: nil}
		res := inv.Invoke(ctx, InvokeRequest{
			GatewayKeyID: env.key.ID, Protocol: ProtocolChat, Model: "test-model",
			Prompt: PromptSpec{User: "1+20=?", MaxOutputTokens: 100, Stream: true},
		})
		if res.Err != context.DeadlineExceeded {
			t.Fatalf("err = %v, want DeadlineExceeded", res.Err)
		}
		if len(res.Attempts) != 1 || res.FinalUsage == nil {
			t.Fatalf("collector should still capture timed-out attempt: attempts=%+v final=%+v", res.Attempts, res.FinalUsage)
		}
	})
}
