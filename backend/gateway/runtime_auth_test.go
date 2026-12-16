package gateway

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestRequestAPIKey(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name    string
		url     string
		headers map[string]string
		want    string
	}{
		{"bearer", "/v1/chat/completions", map[string]string{"Authorization": "Bearer sk-a"}, "sk-a"},
		{"bearer case-insensitive", "/v1/chat/completions", map[string]string{"Authorization": "bearer  sk-a "}, "sk-a"},
		{"x-api-key", "/v1/messages", map[string]string{"x-api-key": "sk-b"}, "sk-b"},
		{"x-goog-api-key", "/v1beta/models/gemini:generateContent", map[string]string{"x-goog-api-key": "sk-c"}, "sk-c"},
		{"gemini query key", "/v1beta/models/gemini:generateContent?key=sk-d", nil, "sk-d"},
		{"antigravity gemini query key", "/antigravity/v1beta/models/gemini:generateContent?key=sk-e", nil, "sk-e"},
		{"header wins over query", "/v1beta/models?key=sk-d", map[string]string{"x-goog-api-key": "sk-c"}, "sk-c"},
		{"query ignored outside v1beta", "/v1/chat/completions?key=sk-d", nil, ""},
		{"non-bearer authorization falls through", "/v1/messages", map[string]string{"Authorization": "Basic abc", "x-api-key": "sk-b"}, "sk-b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, tc.url, nil)
			for k, v := range tc.headers {
				c.Request.Header.Set(k, v)
			}
			if got := requestAPIKey(c); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuthenticateInternalGatewayKey(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "auth-test.db"),
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db handle: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	cipher, err := crypto.NewCipher("auth-test-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	groups := storage.NewGatewayGroups(db)
	keys := storage.NewGatewayKeys(db)
	svc := NewService(
		groups,
		keys,
		storage.NewGatewayRoutes(db),
		storage.NewGatewayUsageLogs(db),
		storage.NewModelPriceOverrides(db),
		storage.NewChannels(db),
		nil,
		cipher,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	group := &storage.GatewayGroup{Name: "g-auth", Status: storage.GatewayGroupStatusActive}
	if err := groups.Create(group); err != nil {
		t.Fatalf("create group: %v", err)
	}
	rawKey := "sk-internal-auth-test"
	keyCipher, _ := cipher.Encrypt(rawKey)
	key := &storage.GatewayKey{
		GroupID:         group.ID,
		Name:            "k-auth",
		KeyHash:         HashAPIKey(rawKey),
		KeyPrefix:       "sk-int",
		KeyCipher:       keyCipher,
		Status:          storage.GatewayKeyStatusActive,
		Quota:           10,
		QuotaUsed:       2,
		IPWhitelistJSON: `["203.0.113.10"]`,
	}
	if err := keys.Create(key); err != nil {
		t.Fatalf("create key: %v", err)
	}

	makeCtx := func(ctx context.Context, rawAuth string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
		req.RemoteAddr = "127.0.0.1:12345"
		if rawAuth != "" {
			req.Header.Set("Authorization", "Bearer "+rawAuth)
		}
		c.Request = req
		return c
	}

	// 外部请求：命中 IP 白名单限制
	if _, err := svc.Runtime.Authenticate(makeCtx(context.Background(), rawKey)); err == nil {
		t.Fatal("external auth should fail IP whitelist")
	}

	// 进程内鉴权：跳过 IP 白名单，且不需要明文密钥
	auth, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), ""))
	if err != nil {
		t.Fatalf("internal auth failed: %v", err)
	}
	if auth.Key.ID != key.ID || auth.Group.ID != group.ID {
		t.Fatalf("unexpected auth result: %+v", auth)
	}

	// 进程内鉴权：不存在的密钥
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), 99999), "")); err == nil {
		t.Fatal("unknown internal key should fail")
	}

	// 进程内鉴权：计入未落库 pendingKeyQuota 触发额度上限
	wb := newWriteBehind(svc.Usage, svc.Keys, svc.Log)
	wb.addQuota(key.ID, 8)
	svc.writer.Store(wb)
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), "")); err == nil || err.Error() != "api key quota exceeded" {
		t.Fatalf("expected quota exceeded with pending quota, got: %v", err)
	}
	svc.writer.Store(nil)

	// 进程内鉴权：停用的密钥（直查 DB 立即生效）
	if err := db.Model(&storage.GatewayKey{}).Where("id = ?", key.ID).Update("status", storage.GatewayKeyStatusDisabled).Error; err != nil {
		t.Fatalf("disable key: %v", err)
	}
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), "")); err == nil || err.Error() != "api key disabled" {
		t.Fatalf("expected api key disabled, got: %v", err)
	}

	// 恢复密钥，停用分组
	if err := db.Model(&storage.GatewayKey{}).Where("id = ?", key.ID).Update("status", storage.GatewayKeyStatusActive).Error; err != nil {
		t.Fatalf("enable key: %v", err)
	}
	group.Status = storage.GatewayGroupStatusDisabled
	if err := groups.Update(group); err != nil {
		t.Fatalf("disable group: %v", err)
	}
	if _, err := svc.Runtime.Authenticate(makeCtx(WithInternalGatewayKey(context.Background(), key.ID), "")); err == nil || err.Error() != "gateway group disabled" {
		t.Fatalf("expected gateway group disabled, got: %v", err)
	}
}

func TestWithUsageCollector_SyncPerAttemptWithWriteBehind(t *testing.T) {
	upFail := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"message":"busy","type":"server_error"}}`)
	})
	upOK := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":20}}`)
	})
	h := newE2E(t, func(g *storage.GatewayGroup) {
		g.RetryCount = 0
		g.FailoverEnabled = true
		g.FailoverMax = 2
	},
		e2eRouteSpec{Upstream: upFail, Protocol: "openai_chat", Weight: 2},
		e2eRouteSpec{Upstream: upOK, Protocol: "openai_chat", Weight: 1},
	)
	// 开启 write-behind：ServeHTTP 返回时数据库可能尚未落盘，但 collector 必须同步拿到全部 attempt。
	h.svc.StartWriteBehind()
	t.Cleanup(h.svc.stopWriteBehind)

	var (
		mu        sync.Mutex
		collected []storage.GatewayUsageLog
	)
	ctx := WithUsageCollector(context.Background(), func(item storage.GatewayUsageLog) {
		mu.Lock()
		collected = append(collected, item)
		mu.Unlock()
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+h.key)
	rec := httptest.NewRecorder()
	h.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	got := append([]storage.GatewayUsageLog(nil), collected...)
	mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("collected %d attempts, want 2: %+v", len(got), got)
	}
	if got[0].Attempt != 1 || got[0].Success || got[0].StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("attempt 1 = %+v", got[0])
	}
	if got[1].Attempt != 2 || !got[1].Success || got[1].StatusCode != http.StatusOK ||
		got[1].InputTokens != 100 || got[1].OutputTokens != 20 || got[1].TotalCost <= 0 {
		t.Fatalf("attempt 2 = %+v", got[1])
	}
	if got[0].RequestID == "" || got[0].RequestID != got[1].RequestID {
		t.Fatalf("request ids mismatch: %q vs %q", got[0].RequestID, got[1].RequestID)
	}

	// 不设 collector 的请求行为不变
	w2 := h.do(http.MethodPost, "/v1/chat/completions", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, nil)
	if w2.Code != http.StatusOK {
		t.Fatalf("without collector status=%d body=%s", w2.Code, w2.Body.String())
	}

	// 流式提交后异常中断也能触发 collector（Anthropic 收到 message_start+文本后无 message_stop 直接 EOF）
	upStreamBreak := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"usage\":{\"input_tokens\":40,\"output_tokens\":5}}}\n\n")
		_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"part\"}}\n\n")
	})
	h2 := newE2E(t, nil, e2eRouteSpec{Upstream: upStreamBreak, Protocol: "anthropic"})
	var streamLogs []storage.GatewayUsageLog
	sCtx := WithUsageCollector(context.Background(), func(item storage.GatewayUsageLog) {
		streamLogs = append(streamLogs, item)
	})
	sReq := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5","max_tokens":128,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(sCtx)
	sReq.Header.Set("Content-Type", "application/json")
	sReq.Header.Set("Authorization", "Bearer "+h2.key)
	sRec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	h2.engine.ServeHTTP(sRec, sReq)
	if len(streamLogs) != 1 || streamLogs[0].Success || !streamLogs[0].Stream || streamLogs[0].InputTokens != 40 || streamLogs[0].OutputTokens != 5 {
		t.Fatalf("stream collector = %+v", streamLogs)
	}
}

func TestInternalStreamHardCancelAndExternalDrain(t *testing.T) {
	t.Run("internal auth stream cancels upstream immediately on timeout", func(t *testing.T) {
		firstSent := make(chan struct{})
		upstreamCanceled := make(chan struct{})
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl := w.(http.Flusher)
			_, _ = io.WriteString(w, "data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
			fl.Flush()
			close(firstSent)
			select {
			case <-r.Context().Done():
				close(upstreamCanceled)
			case <-time.After(10 * time.Second):
			}
		})
		h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_chat"})
		keys, err := h.svc.Keys.ListByGroupID(h.group.ID)
		if err != nil || len(keys) == 0 {
			t.Fatalf("keys=%v err=%v", keys, err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var (
			mu   sync.Mutex
			logs []storage.GatewayUsageLog
		)
		ctx = WithInternalGatewayKey(ctx, keys[0].ID)
		ctx = WithUsageCollector(ctx, func(item storage.GatewayUsageLog) {
			mu.Lock()
			logs = append(logs, item)
			mu.Unlock()
		})

		done := make(chan struct{})
		start := time.Now()
		go func() {
			defer close(done)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
				strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
			h.engine.ServeHTTP(rec, req)
		}()

		<-firstSent
		time.Sleep(30 * time.Millisecond) // 确保已 commit
		cancel()

		select {
		case <-upstreamCanceled:
		case <-time.After(1 * time.Second):
			t.Fatal("internal request cancel did not propagate to upstream handler")
		}
		select {
		case <-done:
		case <-time.After(1 * time.Second):
			t.Fatal("ServeHTTP did not return promptly after internal context cancel")
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Fatalf("hard cancel took too long: %s", elapsed)
		}
		mu.Lock()
		n := len(logs)
		mu.Unlock()
		if n != 1 {
			t.Fatalf("expected 1 usage log on cancel, got %d", n)
		}
	})

	t.Run("external client disconnect after commit still drains upstream for billing", func(t *testing.T) {
		firstSent := make(chan struct{})
		allowFinish := make(chan struct{})
		upstreamCanceled := make(chan struct{})
		up := newMockUpstream(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl := w.(http.Flusher)
			_, _ = io.WriteString(w, "data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
			fl.Flush()
			close(firstSent)
			select {
			case <-r.Context().Done():
				close(upstreamCanceled)
				return
			case <-allowFinish:
			}
			_, _ = io.WriteString(w, "data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":88,\"completion_tokens\":12}}\n\ndata: [DONE]\n\n")
			fl.Flush()
		})
		h := newE2E(t, nil, e2eRouteSpec{Upstream: up, Protocol: "openai_chat"})

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
				strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+h.key)
			rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
			h.engine.ServeHTTP(rec, req)
		}()

		<-firstSent
		time.Sleep(30 * time.Millisecond)
		cancel()
		time.Sleep(80 * time.Millisecond)
		select {
		case <-upstreamCanceled:
			t.Fatal("external client disconnect must NOT cancel upstream after commit")
		default:
		}
		close(allowFinish)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("external drain did not complete")
		}
		u := latestUsage(t, h)
		if u.InputTokens != 88 || u.OutputTokens != 12 {
			t.Fatalf("drained usage = in:%d out:%d, want 88/12", u.InputTokens, u.OutputTokens)
		}
	})
}
