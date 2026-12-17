package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
	"trae2api-web/internal/upstream"
)

// netStall 模拟出口黑溺的传输层错误（被 http.Client 包装后 IsTransportError=true）。
var netStall = &url.Error{Op: "Post", URL: "https://fake.example/api/agent/v1/llm_utils_chat", Err: errors.New("net/http: timeout awaiting response headers")}

// ---- 缓存注入 / 清空 ----

func primeMenuCacheInfos(t *testing.T, infos ...upstream.ModelInfo) {
	t.Helper()
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = infos
	dynamicModelsCache.fetched = time.Now()
	dynamicModelsCache.Unlock()
}

func primeMenuCache(t *testing.T, ids ...string) {
	t.Helper()
	infos := make([]upstream.ModelInfo, 0, len(ids))
	for _, id := range ids {
		infos = append(infos, upstream.ModelInfo{ID: id, Rate: 1})
	}
	primeMenuCacheInfos(t, infos...)
}

func clearMenuCache(t *testing.T) {
	t.Helper()
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = nil
	dynamicModelsCache.fetched = time.Time{}
	dynamicModelsCache.Unlock()
}

// detailOK / detailBad get_detail_param 的假应答：合法清单 / 垃圾（解析失败）。
const detailOK = `{"config_info_list":[` +
	`{"config_name":"glm-5.2","is_custom_model":false,"is_invisible_to_user":false,` +
	`"display_config":{"display_name":"GLM 5.2","fee_model_level":3},` +
	`"display_contact_config":"{\"consumption_rate\":{\"enable\":true,\"data\":{\"rate\":0.5}}}",` +
	`"model_detail_list":[{"model_name":"glm-5.2"}]},` +
	`{"config_name":"m1","usage":"chat_completion","display_config":{"display_name":"M1"}}` +
	`]}`
const detailBad = `<html>gateway junk</html>`

// newCountingUpstream 覆盖所有上游请求的假客户端，NULL 返回 err 前先计数。
// 本测试只关心「哪些路径被调用、各调几次」，应答形态由 cb 决定。
func newCountingUpstream(t *testing.T, cb func(r *http.Request) (*http.Response, error)) (*upstream.Client, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	client := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return cb(r)
		})},
		AgentHost: "https://fake.example",
		UgHost:    "https://fake.example",
		OAuthHost: "https://fake.example",
		ClientID:  upstream.ClientID,
	}
	return client, &calls
}

func jsonResp(body string) *http.Response {
	return &http.Response{
		StatusCode: 200,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// TestMenuRefreshUpdatesCacheRefreshModelMenuUpdatesCache refreshModelMenu 成功路径：
// 解析 config_info_list → 缓存更新、倍率可见。
func TestMenuRefreshUpdatesCache(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	up, _ := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return jsonResp(detailOK), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	n, err := h.refreshModelMenu()
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v want 2/nil", n, err)
	}
	if got := len(cachedModelInfos()); got != 2 {
		t.Fatalf("cache=%d want 2", got)
	}
	if rate := h.modelRate("glm-5.2"); rate != 0.5 {
		t.Errorf("modelRate=%v want 0.5", rate)
	}
}

// TestMenuRefreshFailureKeepsStaleMenu 拉取失败不清缓存：旧菜单继续兜服务
// （/v1/models 与聊天裁决都还能看到旧 id）。
func TestMenuRefreshFailureKeepsStaleMenu(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	primeMenuCache(t, "glm-5.2")
	up, _ := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return jsonResp(detailBad), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	if _, err := h.refreshModelMenu(); err == nil {
		t.Fatal("garbage roster must error")
	}
	if got := cachedModelInfos(); len(got) != 1 || got[0].ID != "glm-5.2" {
		t.Fatalf("stale cache disturbed: %+v", got)
	}
	// /v1/models 走旧菜单（动态缓存），一步拉到 stale 条目。
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "glm-5.2") {
		t.Fatalf("stale serve broken: code=%d body=%s", rec.Code, rec.Body)
	}
}

// TestModelsEndpointRefreshesStaleCache /v1/models 缓存过期时同步刷新并返回新菜单。
func TestModelsEndpointRefreshesStaleCache(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	primeMenuCache(t, "old-model")
	dynamicModelsCache.Lock()
	dynamicModelsCache.fetched = time.Now().Add(-2 * modelMenuFreshFor)
	dynamicModelsCache.Unlock()
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return jsonResp(detailOK), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "glm-5.2") {
		t.Fatalf("stale refresh code=%d body=%s", rec.Code, rec.Body)
	}
	if got := len(cachedModelInfos()); got != 2 {
		t.Fatalf("cache after stale refresh=%d want 2", got)
	}
	if c := calls.Load(); c != 1 {
		t.Fatalf("stale refresh calls=%d want 1", c)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/models", nil))
	if c := calls.Load(); c != 1 {
		t.Fatalf("fresh cache should not refetch, calls=%d", c)
	}
}

// TestChatRoutesByModelFunction 聊天请求按模型所属 function 路由，并覆盖客户端伪造值。
func TestChatRoutesByModelFunction(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	primeMenuCacheInfos(t,
		upstream.ModelInfo{ID: "Kuka-T", Function: "solo_agent", SupportThinking: true, Rate: 1},
		upstream.ModelInfo{ID: "legacy-model", SupportThinking: true, Rate: 1},
	)
	var bodies []map[string]any
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == upstream.EpModels || r.URL.Path == upstream.EpModelsBatch {
			t.Errorf("chat path must not fetch model menu: %s", r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		bodies = append(bodies, body)
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(soloSSE)),
		}, nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	for _, tc := range []struct {
		model    string
		function string
	}{
		{"Kuka-T", "solo_agent"},
		{"legacy-model", upstream.Function},
	} {
		body := `{"model":"` + tc.model + `","function":"attacker-value","messages":[{"role":"user","content":"hi"}]}`
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
		if rec.Code != 200 {
			t.Fatalf("chat %s code=%d body=%s", tc.model, rec.Code, rec.Body)
		}
		got := bodies[len(bodies)-1]
		if got["function"] != tc.function {
			t.Fatalf("chat %s function=%v want %s", tc.model, got["function"], tc.function)
		}
		if got["model"] != tc.model || got["config_name"] != tc.model {
			t.Fatalf("chat %s model fields wrong: %v / %v", tc.model, got["model"], got["config_name"])
		}
	}
	if c := calls.Load(); c != 2 {
		t.Fatalf("chat upstream calls=%d want 2 (no menu fetch)", c)
	}
}

// TestChatZeroFetchOnHotPath 聊天热路径零菜单 IO（1.5.8 事故根源回归锁）：
// 缓存为空 → 聊天一律走静态兜底表；整个 chat 请求只允许 1 笔上游调用（chat 本体），
// 绝不出现 get_detail_param。
func TestChatZeroFetchOnHotPath(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, upstream.EpModels) {
			return nil, errors.New("menu fetch must NEVER be called from the chat path")
		}
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(soloSSE)),
		}, nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.3-flash","messages":[]}`))
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("alias chat (cache empty) code=%d body=%s", rec.Code, rec.Body)
	}
	if c := calls.Load(); c != 1 {
		t.Fatalf("upstream calls=%d want exactly 1 (chat only)", c)
	}
}

// TestModelsRefresherCanceledNoFetch ctx 取消 → 立即退出，全程零上游调用。
func TestModelsRefresherCanceledNoFetch(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return jsonResp(detailOK), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		h.RunModelsRefresher(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunModelsRefresher did not exit on canceled ctx")
	}
	if c := calls.Load(); c != 0 {
		t.Fatalf("canceled refresher must not fetch, got %d calls", c)
	}
}

// TestModelsRefresherInitialFetch 启动后立即拉取菜单，不等随机偏移。
func TestModelsRefresherInitialFetch(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return jsonResp(detailOK), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		h.RunModelsRefresher(ctx)
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(cachedModelInfos()) != 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunModelsRefresher did not stop after cancel")
	}
	if got := len(cachedModelInfos()); got != 2 {
		t.Fatalf("startup refresh fetched %d models, want 2", got)
	}
	if c := calls.Load(); c != 1 {
		t.Fatalf("startup refresh calls=%d want 1", c)
	}
}

// TestAdminModelsRefreshEndpoint 面板手动刷新：成功 200+count；失败 502+原菜单生效
// 语义信封；同一时刻重复点击 → 202 busy。
func TestAdminModelsRefreshEndpoint(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	buf := detailOK
	up, _ := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return jsonResp(buf), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
		APIKey:   "test-key",
	})
	call := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/admin/api/models/refresh", strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer test-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	r1 := call()
	if r1.Code != 200 {
		t.Fatalf("refresh code=%d body=%s want 200 ok", r1.Code, r1.Body)
	}
	// 手动刷新占坑（模拟 in-flight）后另一点击 → 202 busy。
	flight, owner := modelsRefreshGate.start()
	if !owner {
		t.Fatal("precondition: refresh gate should be free")
	}
	r2 := call()
	if r2.Code != 202 {
		t.Fatalf("busy refresh code=%d want 202", r2.Code)
	}
	modelsRefreshGate.finish(flight, 0, nil)
	// 失败（垃圾清单）→ 502 且错误信封说明原菜单继续生效。
	buf = detailBad
	r3 := call()
	if r3.Code != 502 {
		t.Fatalf("failed refresh code=%d body=%s want 502", r3.Code, r3.Body)
	}
	var e map[string]any
	if err := json.Unmarshal(r3.Body.Bytes(), &e); err != nil || e["status"] != "error" {
		t.Fatalf("envelope=%s err=%v", r3.Body, err)
	}
	// 失败不清缓存： 成功后缓存 2 条；失败保留 = count 仍为 2（stale menu preserved）。
	if got := e["count"].(float64); got != 2 {
		t.Fatalf("count after failed refresh=%v want 2 (stale menu preserved)", got)
	}
}

// TestModelsAndAdminRatesConsistent 上游动态过滤后，/v1/models 与
// /admin/api/rates 同源一致，且不含自定义/内部/非聊天模型。
func TestModelsAndAdminRatesConsistent(t *testing.T) {
	clearMenuCache(t)
	defer clearMenuCache(t)
	const batchBody = `{"function_configs":[
		{"function":"solo_agent","config_info_list":[
			{"config_name":"glm-5.4","usage":"chat_completion","display_config":{"display_name":"GLM-5.4"},"display_contact_config":"{\"consumption_rate\":{\"enable\":true,\"data\":{\"rate\":0.8}}}"},
			{"config_name":"custom_model_tokenpony_glm_5_3","usage":"custom_model","custom_models":["tokenpony//glm-5.3"],"display_config":{"display_name":""}},
			{"config_name":"summary","usage":"summary","display_config":{"display_name":""}},
			{"config_name":"hidden-chat","usage":"chat_completion","is_invisible_to_user":true,"display_config":{"display_name":"Hidden"}}
		]},
		{"function":"builder","config_info_list":[
			{"config_name":"qwen-3.7-plus","usage":"chat_completion","display_config":{"display_name":"Qwen 3.7 Plus"}}
		]}
	]}`
	up, _ := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != upstream.EpModelsBatch {
			return nil, errors.New("unexpected legacy fetch: " + r.URL.Path)
		}
		return jsonResp(batchBody), nil
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
		APIKey:   "test-key",
	})
	if n, err := h.refreshModelMenu(); err != nil || n != 2 {
		t.Fatalf("refresh n=%d err=%v want 2/nil", n, err)
	}

	var modelsResp struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	req := httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("/v1/models code=%d body=%s", rec.Code, rec.Body)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &modelsResp); err != nil {
		t.Fatalf("models decode: %v body=%s", err, rec.Body)
	}
	modelIDs := map[string]bool{}
	for _, m := range modelsResp.Data {
		modelIDs[m.ID] = true
	}

	var ratesResp struct {
		Models []struct {
			ID string `json:"id"`
		} `json:"models"`
	}
	req = httptest.NewRequest("GET", "/admin/api/rates", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("/admin/api/rates code=%d body=%s", rec.Code, rec.Body)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ratesResp); err != nil {
		t.Fatalf("rates decode: %v body=%s", err, rec.Body)
	}
	rateIDs := map[string]bool{}
	for _, m := range ratesResp.Models {
		rateIDs[m.ID] = true
	}

	if len(modelIDs) != 2 || len(rateIDs) != 2 {
		t.Fatalf("models=%v rates=%v want exactly 2 official chat models", modelIDs, rateIDs)
	}
	for id := range modelIDs {
		if !rateIDs[id] {
			t.Errorf("model %s missing from /admin/api/rates: %v", id, rateIDs)
		}
	}
	for id := range rateIDs {
		if !modelIDs[id] {
			t.Errorf("rate %s missing from /v1/models: %v", id, modelIDs)
		}
	}
	for _, id := range []string{"glm-5.4", "qwen-3.7-plus"} {
		if !modelIDs[id] {
			t.Errorf("official model %s missing: %v", id, modelIDs)
		}
	}
}

// TestHangGuardUnitRamp 观察窗纯逻辑：单笔不熔断，两笔熔断，成功清零。
func TestHangGuardUnitRamp(t *testing.T) {
	h := NewHandler(Config{Pool: pool.New(""), Upstream: upstream.New()})
	if h.hangBlocked("glm-5.2") {
		t.Fatal("clean start must not be blocked")
	}
	h.noteModelHang("glm-5.2")
	if h.hangBlocked("glm-5.2") {
		t.Fatal("single stall must not trip (threshold=2)")
	}
	h.noteModelHang("glm-5.2")
	if !h.hangBlocked("glm-5.2") {
		t.Fatal("second stall within window must trip hold")
	}
	h.noteModelOK("glm-5.2")
	if h.hangBlocked("glm-5.2") {
		t.Fatal("success must clear hold")
	}
	// 其他模型不受牵连。
	h.noteModelHang("glm-5.2")
	h.noteModelHang("glm-5.2")
	if h.hangBlocked("glm-5.3-flash") {
		t.Fatal("hang scope must be per-model")
	}
}

// TestHangGuardFastFailsEntry 熔断保持期内的请求：入口秒回 503 专用信封，
// 上游一笔不出。
func TestHangGuardFastFailsEntry(t *testing.T) {
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		t.Error("upstream called despite hang hold")
		return nil, errors.New("should not happen")
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	h.hangMu.Lock()
	h.hangUntil["glm-5.2"] = time.Now().Add(time.Minute)
	h.hangMu.Unlock()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec.Code != 503 {
		t.Fatalf("code=%d want fast-fail 503", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "model_temporarily_down") {
		t.Fatalf("body=%s want model_temporarily_down envelope", rec.Body)
	}
	if c := calls.Load(); c != 0 {
		t.Fatalf("upstream calls=%d want 0 during hold", c)
	}
}

// TestHangGuardNotesOnTransportError transport 故障分支确实给观察窗记账
// （接线锁）：出口坏账号单号池 + 两笔请求 → hits=1/请求。
func TestHangGuardNotesOnTransportError(t *testing.T) {
	up, calls := newCountingUpstream(t, func(r *http.Request) (*http.Response, error) {
		return nil, netStall
	})
	h := NewHandler(Config{
		Pool:              testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999}),
		Upstream:          up,
		TransportCooldown: time.Millisecond,
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[]}`)))
	if rec.Code != 200 {
		t.Fatalf("SSE header already committed, code=%d", rec.Code)
	}
	// 终态必须是**可识别的错误帧**。
	// 2026-12-11：不再断言特定文案——终态前缀已按真实原因变化
	// （header_timeout/transport_error 时账号并未 cooling/disabled，
	//  旧的「all accounts unavailable」说法会误导排障）。
	// 这里只断言「有一个 error 对象帧 + 客户端可见的错误文本」。
	if !strings.Contains(rec.Body.String(), `"error"`) ||
		!strings.Contains(rec.Body.String(), "[上游错误]") {
		t.Fatalf("want in-stream terminal error frame: %s", rec.Body)
	}
	h.hangMu.Lock()
	hits := len(h.hangHits["glm-5.2"])
	h.hangMu.Unlock()
	if hits != 1 {
		t.Fatalf("one stalled request (1 account, deduped) must record exactly 1 hit, got %d", hits)
	}
	if c := calls.Load(); c < 1 {
		t.Fatalf("transport branch requires >=1 upstream attempt, got %d", c)
	}
}
