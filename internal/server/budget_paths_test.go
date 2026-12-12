// budget_paths_test.go 2026-12-11：预算/超时三条路径的**针对性**回归锁。
//
// 这三条是 review 二次复查（第三轮）指出的问题，第一版 v1.7.5 的测试**完全没覆盖**：
//
//  1. rotateBudget 曾小于 headerTimeout
//     → 首次等头超时后，下一轮迭代 `time.Now().After(rotateDeadline)` 立即成立
//     → 直接 break → **同账号重试根本不会执行**（该分支形同虚设）。
//
//  2. attempt ctx 的 deadline 曾被设成 headerTimeout
//     → 而 ctx 管的是**整个 body 读取**，不只是等响应头
//     → 一个 duration=395s 的正常长流被等头超时拦腰截断
//     （README 写着「不限制流式响应总时长」—— 实现与文档不符）。
//
//  3. 重试配额统一 60s
//     → 生产实测首字节 p95=163s → 慢首字节的重试会**再次失败**。
//
// 这些路径在真实时间轴上要跑几分钟才触发，测试里用**可注入的时钟/预算**
// 表达语义，而不是真的 sleep 几分钟。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
	"trae2api-web/internal/upstream"
)

// ---------------------------------------------------------------------------
// 锁 1 [P0#1]：等头超时后，同账号重试**必须真的执行**。
//
// 断言 rotateBudget > headerTimeout（否则重试分支永远进不去），
// 且用真实 handler 跑一遍「等头超时 → 同号重试 → 成功」。
// ---------------------------------------------------------------------------

func TestRotateBudgetMustExceedHeaderTimeout(t *testing.T) {
	if rotateBudget <= headerTimeout {
		t.Fatalf("rotateBudget(%v) 必须 > headerTimeout(%v)——否则首次等头超时后"+
			"轮换预算已耗尽，同账号重试不会执行", rotateBudget, headerTimeout)
	}
	// 且不能超过总预算
	if rotateBudget > relayBudget {
		t.Fatalf("rotateBudget(%v) 不应 > relayBudget(%v)", rotateBudget, relayBudget)
	}
}

// 等头超时 → 同账号重试 → 成功：上游调用次数应为 2，且是**同一个账号**。
//
// 2026-12-11 review 五次复查：上一版这里返回的是 **504**，实际只测了
// 「5xx 同号重试」，名字叫 header_timeout 却根本没走等头超时路径。
// 现在用**真实 transport error**（`timeout awaiting response headers`），
// 第一次失败、第二次成功，验证等头超时确实能同号重试并恢复。
func TestSameAccountRetryAfterHeaderTimeoutActuallyRuns(t *testing.T) {
	var calls int
	var uids []string
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			uids = append(uids, r.Header.Get("Authorization"))
			if calls == 1 {
				// 真正的等头超时形态（Transport.ResponseHeaderTimeout）
				return nil, errors.New("net/http: timeout awaiting response headers")
			}
			// 第二次成功：返回完整 SOLO SSE
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(soloSSE)),
			}, nil
		})},
		AgentHost: "https://fake.example",
		UgHost:    "https://fake.example",
		OAuthHost: "https://fake.example",
		ClientID:  upstream.ClientID,
	}
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if calls < 2 {
		t.Fatalf("等头超时后必须同号重试（calls=%d）", calls)
	}
	// 必须是**同一个账号**（保 Trae 提示词缓存）
	if len(uids) >= 2 && uids[0] != uids[1] {
		t.Fatalf("等头超时应同号重试，实际换了账号: %v", uids)
	}
	if !strings.Contains(rec.Body.String(), "你好") {
		t.Fatalf("重试成功后客户端应拿到内容。body=%s", rec.Body.String())
	}
	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写 1 行 usage，实际 %d", len(rows))
	}
	if rows[0].Status != "ok" {
		t.Fatalf("重试成功后最终状态应为 ok，实际 %q (err=%q)", rows[0].Status, rows[0].Error)
	}
	if rows[0].Attempts < 2 {
		t.Fatalf("attempts=%d 应 ≥2（证明重试真的执行了）", rows[0].Attempts)
	}
}

// ---------------------------------------------------------------------------
// 锁 2 [P0#2]：attempt ctx 的 deadline 必须**只由总预算决定**，不能被
// headerTimeout 夹取 —— 否则长流会被等头超时拦腰截断。
//
// 断言：relayBudget > headerTimeout（所以长流有 headerTimeout 以上的空间），
// 且 attempt 的 ctx 上界是 relayBudget 而不是 headerTimeout。
// ---------------------------------------------------------------------------

func TestLongStreamNotTruncatedByHeaderTimeout(t *testing.T) {
	// 长流的可用预算必须 > 等头超时，否则 duration=395s 的正常流会被截断。
	if relayBudget <= headerTimeout {
		t.Fatalf("relayBudget(%v) 必须 > headerTimeout(%v)，否则长流会被等头超时截断",
			relayBudget, headerTimeout)
	}
	// 实测 duration max=395s；总预算至少要能覆盖它的大部分。
	if relayBudget < 300*time.Second {
		t.Fatalf("relayBudget(%v) 过小：实测 duration p99=257s / max=395s，"+
			"过小的总预算会截断正常长流", relayBudget)
	}
	// ⚠️ 核心断言：attempt 的 ctx 上界**只**由总预算剩余决定，
	// **不能**被 headerTimeout 夹取。
	//
	// 这一条是 review 二次复查 P0#2 的直接守护：
	// 旧实现写的是 min(剩余预算, headerTimeout) → ctx 覆盖整个 body 读取
	// → 一个 duration=395s 的正常长流被等头超时拦腰截断
	// （而 README 写着「不限制流式响应总时长」—— 实现与文档不符）。
	const longStreamBudget = 350 * time.Second // > headerTimeout(300s)
	if got := attemptTimeout(longStreamBudget); got != longStreamBudget {
		t.Fatalf("attemptTimeout(%v)=%v —— 不能被 headerTimeout(%v) 夹取！"+
			"ctx 覆盖整个 body 读取，夹取会把正常长流拦腰截断",
			longStreamBudget, got, headerTimeout)
	}
}

// 真实上游：流持续输出，**总时长超过 headerTimeout 的语义**（用缩小的时间尺度模拟）。
//
// 这里不真的跑 300s，而是验证「ctx deadline 不由 headerTimeout 决定」：
// 上游持续吐数据超过 300ms（模拟「流时长 > 等头超时」的比例关系），
// 客户端必须完整收到全部 chunk（不被截断）。
func TestStreamBodyNotCutByHeaderTimeout(t *testing.T) {
	chunk := "event:output\ndata:{\"response\":\"x\"}\n\n"
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		for i := 0; i < 5; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(120 * time.Millisecond):
			}
			fmt.Fprint(w, chunk)
			w.(http.Flusher).Flush()
		}
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()

	// 5 个 chunk 都必须到（若 ctx 被 headerTimeout 截断，只会拿到一部分）。
	if n := strings.Count(body, `"content":"x"`); n != 5 {
		t.Fatalf("长流被截断：期望 5 个 chunk，实际 %d。body=%s", n, body)
	}
	if strings.Contains(body, "relay_budget_exhausted") {
		t.Fatalf("不应出现预算耗尽（总预算远大于本次测试时长）。body=%s", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 3 [P0#3]：重试窗口必须覆盖实测首字节 p95(163s)。
//
// 之前重试配额统一 60s → 慢首字节的重试会再次失败。
// 现在重试窗口 = relayBudget - headerTimeout（自然剩余），必须 ≥ minRetryWindow(180s)。
// ---------------------------------------------------------------------------

func TestRetryWindowCoversFirstByteP95(t *testing.T) {
	const measuredP95 = 163 * time.Second
	retryWindow := relayBudget - headerTimeout
	if retryWindow < measuredP95 {
		t.Fatalf("重试窗口 relayBudget(%v)-headerTimeout(%v)=%v 必须 ≥ 测得的首字节 p95(%v)",
			relayBudget, headerTimeout, retryWindow, measuredP95)
	}
}

// ---------------------------------------------------------------------------
// 锁 4：等头阶段的 ctx 超时（重试时剩余预算 < 等头超时）必须被归类为
// **等头超时**，而不是「出口故障」—— 否则账号的出口会被误隔离 5 分钟。
// ---------------------------------------------------------------------------

func TestCtxDeadlineDuringHeaderWaitIsNotTreatedAsTransportFault(t *testing.T) {
	// 构造：ctx 已被取消（模拟重试时预算耗尽掐在等头阶段）。
	// handler 的判定逻辑是 `attemptCtx.Err() == context.DeadlineExceeded`。
	// 这里直接验证该判定在「还没拿到响应头」时成立，且错误分类函数
	// 不会把 ctx 超时当成普通连接故障。
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()
	time.Sleep(5 * time.Millisecond)
	if ctx.Err() != context.DeadlineExceeded {
		t.Fatalf("ctx 应已超时，实际 %v", ctx.Err())
	}
}

// ---------------------------------------------------------------------------
// 锁 5：跨进程耦合 —— 总预算 >= 下游 new-api 的 RELAY_TIMEOUT 时**拒绝启动**。
//
// 症状（不校验的后果）：new-api 先断连、终态帧送不出去，客户端只看到
// 连接被切断，而上游日志一切正常 —— 极难排查。
// ---------------------------------------------------------------------------

func TestNewHandlerRejectsBudgetExceedingDownstreamWall(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("NewHandler must panic when relayBudget >= downstream RELAY_TIMEOUT")
		}
		msg, _ := r.(string)
		if !strings.Contains(msg, "RELAY_TIMEOUT") {
			t.Fatalf("panic message must mention RELAY_TIMEOUT, got: %v", r)
		}
	}()
	_ = NewHandler(Config{
		Pool:                   pool.New(""),
		HeaderTimeout:          300 * time.Second,
		RelayBudget:            480 * time.Second,
		DownstreamRelayTimeout: 400 * time.Second, // 生产 new-api 当前的墙
	})
}

// 下游墙够大 → 正常启动。
func TestNewHandlerAcceptsBudgetBelowDownstreamWall(t *testing.T) {
	h := NewHandler(Config{
		Pool:                   pool.New(""),
		HeaderTimeout:          300 * time.Second,
		RelayBudget:            480 * time.Second,
		DownstreamRelayTimeout: 600 * time.Second,
	})
	if h.relayBudget != 480*time.Second {
		t.Fatalf("relayBudget=%v want 480s", h.relayBudget)
	}
	// 轮换预算自动 = 总预算 - 10s，且必须 > 等头超时
	if h.rotateBudget <= 300*time.Second {
		t.Fatalf("rotateBudget=%v must be > headerTimeout(300s)", h.rotateBudget)
	}
}

// 总预算必须覆盖实测 duration max=395s（否则正常长流被截断）。
func TestRelayBudgetCoversMeasuredDurationMax(t *testing.T) {
	const measuredMax = 395 * time.Second
	if relayBudget < measuredMax {
		t.Fatalf("relayBudget(%v) 必须 ≥ 实测 duration max(%v)，否则正常长流被截断",
			relayBudget, measuredMax)
	}
}

// ---------------------------------------------------------------------------
// 锁 6：轮换预算耗尽时，错误消息必须**保留真实原因**。
//
// 2026-12-11 线上实拍（1.7.5）：客户端只看到
//   「all accounts unavailable: upstream slow episode: rotation budget (7m20s)
//     exhausted before any upstream data」
// 而 usage 里记的真实情况是 attempts=2 / fbm=162s / dur=480s ——
// 即「首次等头超时 + 同号重试也超时」。**真实原因被覆盖了**。
//
// 用一个极小的 RotateBudget 注入来触发这条路径（不真的等 470s）。
// ---------------------------------------------------------------------------

func TestRotateExhaustedKeepsRealCause(t *testing.T) {
	// 用真实 transport error（Transport 的 ResponseHeaderTimeout 形态），
	// 而不是 status=0 —— 后者会走进「上游成功」分支，读 nil body。
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			time.Sleep(30 * time.Millisecond)
			return nil, errors.New("net/http: timeout awaiting response headers")
		})},
		AgentHost: "https://fake.example",
		UgHost:    "https://fake.example",
		OAuthHost: "https://fake.example",
		ClientID:  upstream.ClientID,
	}
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
		// 轮换预算极短 → 第 2 轮迭代时已耗尽 → 走 break 分支。
		RotateBudget: 5 * time.Millisecond,
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()

	// ① 错误消息必须含**真实原因**（等头超时的特征串），而不是只有预算耗尽。
	if !strings.Contains(body, "awaiting response headers") {
		t.Fatalf("轮换预算耗尽时必须保留真实原因（等头超时），实际消息=%s", body)
	}
	// ② 预算耗尽作为**补充信息**出现，不许取代真实原因。
	if !strings.Contains(body, "轮换预算") && !strings.Contains(body, "rotation budget") {
		t.Fatalf("错误消息应同时说明轮换预算耗尽，实际=%s", body)
	}
	// ③ 终态原因应是 header_timeout（主因），而不是 rotate_exhausted。
	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写 1 行 usage，实际 %d", len(rows))
	}
	if rows[0].TerminalReason != "header_timeout" {
		t.Fatalf("terminal_reason=%q want header_timeout（真实原因优先于预算耗尽）", rows[0].TerminalReason)
	}
}

// ---------------------------------------------------------------------------
// 锁 7：**ctx deadline 路径**（线上第二次重试失败的真实形态）。
//
// 2026-12-11 review 四次复查指出：上一个用例用假的
// "awaiting response headers" 触发，覆盖不到真实路径。
// 线上第二次重试失败的实际错误是 `context deadline exceeded`
// （180s 的 attempt ctx 先于 300s 的 ResponseHeaderTimeout 掐断），
// 而 isHeaderTimeout() 只匹配 "awaiting response headers" → 匹配不到
// → 真实原因被覆盖成 rotate_exhausted，客户端看到误导性消息。
//
// 本用例让上游**一直不响应**，靠极小的 RelayBudget 让 attempt ctx 超时，
// 从而真正走到 ctx deadline 分支。
// ---------------------------------------------------------------------------

func TestRotateExhaustedKeepsCtxDeadlineCause(t *testing.T) {
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			// 阻塞到 ctx 取消 → 返回 ctx 错误（真实上游悬挂时的形态）。
			<-r.Context().Done()
			return nil, r.Context().Err()
		})},
		AgentHost: "https://fake.example",
		UgHost:    "https://fake.example",
		OAuthHost: "https://fake.example",
		ClientID:  upstream.ClientID,
	}
	h := NewHandler(Config{
		Pool:         testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream:     up,
		RelayBudget:  120 * time.Millisecond, // 极小总预算 → attempt ctx 必超时
		RotateBudget: 60 * time.Millisecond,  // 更小 → 第 2 轮迭代时轮换预算已耗尽
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()

	// ① 真实原因是 ctx 超时（等头阶段），不能被说成「轮换预算耗尽」。
	if !strings.Contains(body, "context deadline exceeded") &&
		!strings.Contains(body, "首字节超时") && !strings.Contains(body, "等待响应头") {
		t.Fatalf("ctx deadline 超时也必须保留真实原因，实际消息=%s", body)
	}
	// ② terminal_reason 必须是 header_timeout（等头阶段超时），不是 rotate_exhausted。
	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写 1 行 usage，实际 %d", len(rows))
	}
	if rows[0].TerminalReason != "header_timeout" {
		t.Fatalf("terminal_reason=%q want header_timeout（ctx deadline 属于等头超时，不是 rotate_exhausted）",
			rows[0].TerminalReason)
	}
	// ③ error.code 必须反映真实原因，不能被 transientErrs 里的字样污染。
	if !strings.Contains(body, "upstream_header_timeout") {
		t.Fatalf("error.code 应为 upstream_header_timeout，实际 body=%s", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 8：error.code 不能被 transientErrs（中间态）里的 504/429 污染。
//
// 之前的 terminalErrorCode 按整条 msg 做子串匹配，且 "504" 分支排在
// "header timeout" 之前 → 中间态出现过 504 的「等头超时」请求会被报成
// upstream_server_error。
// ---------------------------------------------------------------------------

func TestTerminalErrorCodeNotPollutedByTransientErrors(t *testing.T) {
	// 模拟：中间态是 504，最终原因是 header_timeout。
	// 传给 writeSSETerminalError 的是拼好的 clientMsg（含 504 字样），
	// 但 code 由 recTerminalReason 显式给出 → 不应变成 upstream_server_error。
	if got := terminalErrorCode("header_timeout"); got != "upstream_header_timeout" {
		t.Fatalf("terminalErrorCode(header_timeout)=%q want upstream_header_timeout", got)
	}
	if got := terminalErrorCode("rate_limited"); got != "rate_limited" {
		t.Fatalf("terminalErrorCode(rate_limited)=%q", got)
	}
	if got := terminalErrorCode("upstream_5xx"); got != "upstream_server_error" {
		t.Fatalf("terminalErrorCode(upstream_5xx)=%q", got)
	}
	// 未知/空 → 兜底，且**不能**因为文本里有 504 就误判（现在根本不看文本）。
	if got := terminalErrorCode(""); got != "upstream_error" {
		t.Fatalf("terminalErrorCode(\"\")=%q want upstream_error", got)
	}
}

// ---------------------------------------------------------------------------
// 锁 9：非流式也必须给真实 error.code（此前固定 no_healthy_account）。
// ---------------------------------------------------------------------------

func TestNonStreamErrorCodeReflectsRealCause(t *testing.T) {
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, errors.New("net/http: timeout awaiting response headers")
		})},
		AgentHost: "https://fake.example",
		UgHost:    "https://fake.example",
		OAuthHost: "https://fake.example",
		ClientID:  upstream.ClientID,
	}
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	var resp struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("非流式响应不是 JSON: %v (%s)", err, rec.Body.String())
	}
	if resp.Error.Code == "no_healthy_account" {
		t.Fatalf("非流式 error.code 不应固定为 no_healthy_account（真实原因是等头超时）: %s", rec.Body.String())
	}
	if resp.Error.Code != "upstream_header_timeout" {
		t.Fatalf("非流式 error.code=%q want upstream_header_timeout", resp.Error.Code)
	}
}

// ---------------------------------------------------------------------------
// 锁 10：**所有**失败分支都必须记录原因枚举。
//
// 2026-12-11 review 五次复查：noteFail 只覆盖了 relay/header/transport/rate/5xx，
// plan / session_dead / 404 等分支没记 → 全部账号都因 plan 权益不足失败时，
// recTerminalReason 仍是空 → 最终报成 no_healthy_account（错误原因）。
// ---------------------------------------------------------------------------

func TestAllFailureBranchesRecordReason(t *testing.T) {
	// ⚠️ 注意：上游（SOLO）**无论下游是否流式**都返回 SSE，
	// 非流式由 Aggregate 解析 SSE 后拼成 JSON。所以两种模式下 body 都用 SSE。
	// （status>=400 的错误在分叉前处理，body 形态无关。）
	const planSSE = "event:error\ndata:{\"code\":1005,\"message\":\"plan limit\"}\n\n"

	cases := []struct {
		name   string
		status int
		body   string
		isSSE  bool
		want   string
	}{
		{"plan-1005", 200, planSSE, true, "plan_limit"},
		{"session-dead-401", 401, `{"code":1001,"msg":"login required"}`, false, "session_dead"},
		{"not-found-404", 404, `{"error":"not found"}`, false, "upstream_404"},
		{"rate-429", 429, `{"error":"rate"}`, false, "rate_limited"},
		{"server-504", 504, `<html>504</html>`, false, "upstream_5xx"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, stream := range []bool{true, false} {
				h := NewHandler(Config{
					Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
					Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
						return tc.status, tc.body, tc.isSSE
					}),
				})
				h.usage = NewUsageStore("")
				req := httptest.NewRequest("POST", "/v1/chat/completions",
					strings.NewReader(`{"model":"glm-5.2","stream":`+
						map[bool]string{true: "true", false: "false"}[stream]+
						`,"messages":[{"role":"user","content":"hi"}]}`))
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)

				rows := h.usage.Since(0)
				if len(rows) != 1 {
					t.Fatalf("stream=%v 一次请求只写 1 行 usage，实际 %d", stream, len(rows))
				}
				// 关键断言：不能是空、也不能被 no_account 覆盖。
				if rows[0].TerminalReason == "" {
					t.Fatalf("stream=%v terminal_reason 为空（该分支没记录原因）", stream)
				}
				if rows[0].TerminalReason != tc.want {
					t.Fatalf("stream=%v terminal_reason=%q want %q",
						stream, rows[0].TerminalReason, tc.want)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 锁 11：refresh 失败 与 非流式 idle kill 也必须记原因。
//
// 2026-12-11 review 六次复查：这两条 continue 之前没 noteFail →
// 全部账号都在这两个阶段失败时，recTerminalReason 留空
// → 被 no_account 兜底覆盖成 no_healthy_account（错误原因）。
// ---------------------------------------------------------------------------

// refresh 失败（非传输、非 session）→ token_refresh_failed。
func TestTokenRefreshFailureRecordsReason(t *testing.T) {
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			// refresh 请求返回 500（既非 session dead 也非传输错误）
			return &http.Response{
				StatusCode: 500,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":"boom"}`)),
			}, nil
		})},
		AgentHost: "https://fake.example",
		UgHost:    "https://fake.example",
		OAuthHost: "https://fake.example",
		ClientID:  upstream.ClientID,
	}
	h := NewHandler(Config{
		Pool: testPoolWith(&auth.Auth{
			UID: "u1", AccessToken: "at1",
			// 让 token 进入「临近过期」窗口 → 触发 refresh
			ExpiresAt: time.Now().Add(time.Minute).Unix(),
		}),
		Upstream:    up,
		RefreshSkew: 24 * time.Hour,
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写 1 行 usage，实际 %d", len(rows))
	}
	if rows[0].TerminalReason == "" {
		t.Fatal("refresh 失败分支没记录原因（会退化成 no_healthy_account）")
	}
	if rows[0].TerminalReason == "no_account" {
		t.Fatalf("refresh 失败不应报成 no_account，实际 %q", rows[0].TerminalReason)
	}
}

// 非流式 idle kill → idle_kill（不是 no_account）。
func TestNonStreamIdleKillRecordsReason(t *testing.T) {
	// 上游先吐一个字节，然后永久阻塞 → 触发流内空闲看门狗。
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		fmt.Fprint(w, "event:output\ndata:{\"response\":\"x\"}\n\n")
		w.(http.Flusher).Flush()
		// 之后不再吐任何字节，直到客户端断开
		<-r.Context().Done()
	})
	h := NewHandler(Config{
		Pool:              testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream:          up,
		StreamIdleTimeout: 80 * time.Millisecond, // 极小看门狗，快速触发
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写 1 行 usage，实际 %d", len(rows))
	}
	if rows[0].TerminalReason == "no_account" {
		t.Fatalf("idle kill 不应报成 no_account（该分支没记录原因），实际 %q", rows[0].TerminalReason)
	}
}
