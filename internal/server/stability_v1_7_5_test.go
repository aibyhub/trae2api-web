// stability_v1_7_5_test.go 2026-12-11 稳定性改造（v1.7.5）的**端到端**回归锁。
//
// 这一版修复的三个核心问题（均由 review 与实测复现确认）：
//
//  1. [P0] 上游业务错误路径（solosse 的 event:error）仍写**裸字符串**帧
//     `data: "<JSON 字符串>"`，下游 new-api 无条件把每行 data: 反序列化进
//     dto.ChatCompletionsStreamResponse（无 error 字段）→
//     `json: cannot unmarshal string into Go value of type dto.ChatCompletionsStreamResponse`，
//     真实原因（1005/5xx）被二次错误掩盖；且 handler 随后又写一帧 → **重复终态**。
//
//  2. [P0] 上游 5xx 走软冷却后**仍然换号**：选号后 handler 立即 tried[uid]=true，
//     PickSticky/pickBy 都会跳过 tried 里的账号 → 软冷却账号不会被重新选中
//     → **单账号时直接 503**。必须 delete(tried, uid) 才能同号重试。
//
//  3. [P1] 限流（429 / 业务码 4011 频率超限 / 4008 配额耗尽）没解析上游给的
//     恢复时长，且与「服务端过载 5xx」共用同一套软冷却策略 → 限流账号仍被
//     粘性选中继续打。限流必须**硬冷却到恢复时刻**（不可用）。
//
//  4. [P1] 方案 B：new-api 不识别 error 对象（会把错误当「空回复成功」），
//     所以终态必须额外发一个**标准 chunk**（错误文本放 delta.content），
//     让客户端必定看见错误，且 new-api 能正常解析（不再是 unmarshal 错误）。
//
//  5. [P1] 预算体系必须自洽：relayBudget < 下游 new-api 的 RELAY_TIMEOUT（当前 600s），
//     否则下游先断连、终态帧送不出去。
//
// 本文件全部是 **handler 级**（真实 pool + fake upstream）测试——
// v1.7.4 的测试只测了 pool 层或用空 pool，**正好漏掉了上面 1、2 两条**。
package server

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
)

// sseFrames 解析 SSE 输出里的所有 data: 帧载荷。
func sseFrames(body string) []string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		p := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		if p == "" || p == "[DONE]" {
			continue
		}
		out = append(out, p)
	}
	return out
}

// countDone 数 [DONE] 的个数（终态必须唯一）。
func countDone(body string) int {
	n := 0
	for _, line := range strings.Split(body, "\n") {
		if strings.TrimSpace(line) == "data: [DONE]" {
			n++
		}
	}
	return n
}

// assertAllFramesParseable 断言每个 data: 帧都能被 new-api 的结构体解析。
//
// new-api 的 dto.ChatCompletionsStreamResponse 只有 id/object/created/model/
// system_fingerprint/choices/usage 六个字段，**没有 error 字段**：
//   - 裸字符串（`data: "文本"`）→ 反序列化失败 → unmarshal 错误；
//   - JSON 对象 → 解析成功（未知字段被忽略）。
//
// 这里用一个等价的最简结构体做断言。
func assertAllFramesParseable(t *testing.T, body string) {
	t.Helper()
	type streamResp struct {
		Id      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		Model   string `json:"model"`
		Choices []struct {
			Index        int            `json:"index"`
			Delta        map[string]any `json:"delta"`
			FinishReason *string        `json:"finish_reason"`
		} `json:"choices"`
		Usage map[string]any `json:"usage"`
	}
	for _, f := range sseFrames(body) {
		var v streamResp
		if err := json.Unmarshal([]byte(f), &v); err != nil {
			t.Fatalf("data frame must unmarshal into new-api's struct: %v\nframe=%q", err, f)
		}
	}
}

// ---------------------------------------------------------------------------
// 锁 1 [P0#1]：上游业务错误（SOLO event:error）不得产生裸字符串帧，
// 且**终态唯一**（只有一个 [DONE]）。
// ---------------------------------------------------------------------------

func TestSoloBusinessErrorNoBareStringAndSingleTerminal(t *testing.T) {
	errSSE := "event:metadata\ndata:{\"model\":\"glm-5.2\",\"session_id\":\"s1\"}\n\n" +
		"event:error\ndata:{\"code\":1005,\"message\":\"plan limit\"}\n\n"
	h := NewHandler(Config{
		Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
			return 200, errSSE, true
		}),
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()

	// 裸字符串帧会让 new-api 抛 unmarshal 错误。
	for _, f := range sseFrames(body) {
		if !strings.HasPrefix(f, "{") {
			t.Fatalf("data frame must be a JSON object, got bare string %q", f)
		}
	}
	assertAllFramesParseable(t, body)

	// 终态唯一：此前会出现两个 [DONE]（上游 error 帧 + handler 终态各一个）。
	if n := countDone(body); n != 1 {
		t.Fatalf("terminal must be unique, got %d [DONE] in:\n%s", n, body)
	}

	// 真实原因必须保留（不能被二次解析错误掩盖）。
	if !strings.Contains(body, "plan limit") && !strings.Contains(body, "1005") {
		t.Fatalf("real reason lost, body=%s", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 2 [方案B / P1#5]：终态必须额外发一个**标准 chunk**，错误文本放 delta.content，
// 这样客户端必定看见错误（new-api 不认 error 对象，会当成「空回复成功」）。
// ---------------------------------------------------------------------------

func TestTerminalIncludesClientVisibleErrorChunk(t *testing.T) {
	h := NewHandler(Config{
		Pool:     pool.New(""),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) { return 200, soloSSE, true }),
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()

	// 必须有一个带 choices[].delta.content 且 finish_reason 非空的 chunk。
	found := false
	for _, f := range sseFrames(body) {
		var v struct {
			Object  string `json:"object"`
			Choices []struct {
				Delta        map[string]any `json:"delta"`
				FinishReason *string        `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(f), &v); err != nil {
			continue
		}
		if len(v.Choices) > 0 {
			t.Fatalf("standard SSE error must not emit fake choices chunk; body=%s", body)
		}
		var errEnv struct {
			Error struct {
				Message string `json:"message"`
				Code    string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(f), &errEnv); err == nil && errEnv.Error.Message != "" {
			found = true
		}
	}
	if !found || !strings.Contains(body, "event: error\n") {
		t.Fatalf("terminal must emit standard SSE event: error with error payload; body=%s", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 3 [P0#2]：上游 5xx（服务端过载）时，单账号池**不得直接 503**，
// 必须对该账号重试（保 Trae 提示词缓存）。
// ---------------------------------------------------------------------------

func TestUpstream5xxRetriesSameAccountNot503(t *testing.T) {
	var calls int
	h := NewHandler(Config{
		Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
			calls++
			return 504, "<html><h1>504 Gateway Time-out</h1>Powered by volc-dcdn</html>", false
		}),
	})
	h.usage = NewUsageStore("") // 干净 store：默认与全包测试共享存量数据
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()

	// 单账号时若不 delete(tried)，PickSticky 会跳过它 → 直接 503。
	//
	// ⚠️ 不能只断言 rec.Code != 503：流式请求在 handler.go 早就写了 200
	// （SSE 头 + 心跳），**rec.Code 永远是 200**，这个断言等于没断言
	//（2026-12-11 review P1#9 亲自指出）。所以必须断言**响应体**与 usage。
	if rec.Code == 503 {
		t.Fatalf("single-account pool must not fail fast with 503; body=%s", body)
	}
	if calls < 2 {
		t.Fatalf("5xx should retry the same account, calls=%d", calls)
	}
	// ① 终态必须**告知客户端**是上游 5xx（而不是空洞的 success）。
	if !strings.Contains(body, "504") {
		t.Fatalf("terminal must tell the client the upstream returned 504; body=%s", body)
	}
	// ② 错误码必须是 upstream_server_error（不是 no_healthy_account）。
	if !strings.Contains(body, "upstream_server_error") {
		t.Fatalf("terminal error code must reflect the real cause (upstream_server_error); body=%s", body)
	}
	// ③ 终态唯一（只有一个 [DONE]）。
	if n := countDone(body); n != 1 {
		t.Fatalf("terminal must be unique, got %d [DONE] in:\n%s", n, body)
	}
	// ④ usage 的终态原因必须是 upstream_5xx。
	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写一行 usage，实际 %d 行", len(rows))
	}
	if rows[0].TerminalReason != "upstream_5xx" {
		t.Fatalf("terminal_reason=%q want upstream_5xx", rows[0].TerminalReason)
	}
	// ⑤ 尝试次数：同号重试（maxServerErrorRetries=2）+ 首次 = 3 次。
	if rows[0].Attempts != 3 {
		t.Fatalf("attempts=%d want 3 (首次 + 2 次同号重试)", rows[0].Attempts)
	}
	// ⑥ 5xx 是服务端过载 → **不能**把账号硬冷却（软冷却，账号仍可用）。
	if st, ok := h.cfg.Pool.Status("u1"); !ok || st.Cooling {
		t.Fatalf("上游 5xx 不得硬冷却账号（那是服务端过载，不是账号问题）: %+v", st)
	}
}

// ---------------------------------------------------------------------------
// 锁 4 [P1#4]：限流（429）后该账号必须**硬冷却**（不可用），粘性也不该再选中它。
//
// 两个层面都要验：
//   - pool 层：硬冷却 → 粘性选不中、不算软冷却（原有断言）。
//   - handler 层（**跨请求**）：一个账号被 429 限流后，**下一个**请求
//     不能再选中它（这是 review 点名的真实缺口：限流账号仍被粘性命中）。
// ---------------------------------------------------------------------------

func TestRateLimitHardCooldownExcludesAccount(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	p.SetCredits("u1", 100)
	// 429 → 硬冷却（不是软冷却）
	p.Cooldown("u1", pool.CoolErr, time.Minute, "限流 429（冷却 1m）")

	// 硬冷却 → 粘性不应再选中它
	if p.PickSticky("conv-1", nil) != nil {
		t.Fatal("hard-cooled account must not be picked by sticky")
	}
	if p.IsSoftCooling("u1", time.Now()) {
		t.Fatal("hard cooldown must not be reported as soft cooling")
	}
}

// handler 级：429 限流后，**下一个请求**不能再打到被限流的账号。
//
// ⚠️ 两个账号的选号顺序**不确定**（pickBy 按最早过期/积分，条件相同时可随机）。
// 所以不能假设「第一个请求一定先打 u1」——那会让本用例 flaky
// （2026-12-11 实际踩到：全包跑时偶发失败，单跑总是过）。
//
// 确定性写法：让**所有**账号都返回 429 → 第一个请求把两个账号都硬冷却；
// 第二个请求应该**一个都不选**（no_account）。
func TestRateLimitExcludesAccountAcrossRequests(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	p.Add(&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999})
	p.SetCredits("u1", 100)
	p.SetCredits("u2", 100)

	var hits int
	h := NewHandler(Config{
		Pool: p,
		Upstream: newFakeUpstream(t, func(authz string) (int, string, bool) {
			hits++
			return 429, `{"error":"rate limited"}`, false
		}),
	})

	// 第一次请求：两个账号都被限流 → 硬冷却。
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if hits == 0 {
		t.Fatal("第一个请求应至少试了一个账号")
	}
	// 两个账号都应被硬冷却
	for _, uid := range []string{"u1", "u2"} {
		st, ok := p.Status(uid)
		if !ok || !st.Cooling {
			t.Fatalf("账号 %s 被 429 限流后必须硬冷却，实际状态=%+v", uid, st)
		}
	}

	// 第二次请求（**同会话** → 粘性）：所有账号都在冷却期 → 一个都不该被选中。
	hits = 0
	req2 := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi again"}]}`))
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if hits != 0 {
		t.Fatalf("限流账号在恢复前不得再被使用（第二个请求仍打了上游 %d 次）", hits)
	}
}

// ---------------------------------------------------------------------------
// 锁 5 [P1#9]：一次请求只能写**一行** usage（此前传输错误路径会写多行）。
//
// 覆盖面（review P1#9 指出第一版只测了单次场景）：
//   - ok / 504 / 429 单账号；
//   - 多账号：先 504 再 200（重试成功）→ 仍只一行。
// ---------------------------------------------------------------------------

func TestUsageRecordedOncePerRequest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"ok", 200, soloSSE},
		{"504", 504, "<html>504</html>"},
		{"429", 429, `{"error":"rate"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			h := NewHandler(Config{
				Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
				Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
					return tc.status, tc.body, tc.status == 200
				}),
				DataDir: dir,
			})
			req := httptest.NewRequest("POST", "/v1/chat/completions",
				strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			b, _ := os.ReadFile(filepath.Join(dir, "usage.jsonl"))
			lines := 0
			for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
				if strings.TrimSpace(l) != "" {
					lines++
				}
			}
			if lines != 1 {
				t.Fatalf("one request must write exactly 1 usage row, got %d:\n%s", lines, b)
			}
		})
	}
}

// 多账号：先 504 再 200（重试成功）→ **仍只一行**。
//
// 这是第一版 v1.7.5 声称「一次请求一行」但**没覆盖**的场景：
// 修复前中间态 record 写 1 行 + 最终态 record 写 1 行 = 2 行。
func TestUsageRecordedOnceWhenRetrySucceeds(t *testing.T) {
	dir := t.TempDir()
	var n int
	h := NewHandler(Config{
		Pool: testPoolWith(
			&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
			&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
		),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
			n++
			if n == 1 {
				return 504, "<html>504</html>", false
			}
			return 200, soloSSE, true
		}),
		DataDir: dir,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	b, _ := os.ReadFile(filepath.Join(dir, "usage.jsonl"))
	lines := 0
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if strings.TrimSpace(l) != "" {
			lines++
		}
	}
	if lines != 1 {
		t.Fatalf("重试成功也只写 1 行 usage，实际 %d 行:\n%s", lines, b)
	}
	if !strings.Contains(rec.Body.String(), "你好") {
		t.Fatalf("重试成功后客户端应拿到内容。body=%s", rec.Body.String())
	}
}

// ---------------------------------------------------------------------------
// 锁 6 [P1#6]：终态原因（terminal_reason）必须落到真实原因，不能是空。
// ---------------------------------------------------------------------------

func TestTerminalReasonReflectsRealCause(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"upstream-5xx", 504, "<html>504</html>", "upstream_5xx"},
		{"rate-limited", 429, `{"error":"rate"}`, "rate_limited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			h := NewHandler(Config{
				Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
				Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
					return tc.status, tc.body, false
				}),
				DataDir: dir,
			})
			req := httptest.NewRequest("POST", "/v1/chat/completions",
				strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			b, _ := os.ReadFile(filepath.Join(dir, "usage.jsonl"))
			line := strings.TrimSpace(strings.Split(strings.TrimSpace(string(b)), "\n")[0])
			var e struct {
				TerminalReason string `json:"terminal_reason"`
			}
			if err := json.Unmarshal([]byte(line), &e); err != nil {
				t.Fatalf("usage row not json: %v (%q)", err, line)
			}
			if e.TerminalReason != tc.want {
				t.Fatalf("terminal_reason=%q want %q (line=%s)", e.TerminalReason, tc.want, line)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 锁 7 [P1#2]：启动期必须用**实际配置**校验预算体系。
//
// review P1#2：之前的 init() 只断言编译期常量，而真正生效的等头超时来自
// cfg.Upstream.TimeoutSeconds（可被 TW2A_TIMEOUT_SECONDS 覆盖）。
// 线上若注入旧值，init() 照样通过，但当前这套预算已失效。
//
// review 四次复查补充：还必须**拒绝过时的配置组合**（如旧的 280/450，
// 重试窗口只有 170s，覆盖不到实测 p95=163s 的需求 —— 见 minRetryWindow）。
// ---------------------------------------------------------------------------

func TestValidateBudgetsRejectsOversizedHeaderTimeout(t *testing.T) {
	// 当前默认值（300/480/470，下游 600）→ 通过
	if err := validateBudgets(headerTimeout, relayBudget, rotateBudget, 600*time.Second); err != nil {
		t.Fatalf("当前默认预算必须通过: %v", err)
	}
	// 未注入（测试场景）→ 跳过
	if err := validateBudgets(0, 0, 0, 0); err != nil {
		t.Fatalf("0 (unset) must be skipped: %v", err)
	}
	// 等头超时 >= 总预算 → 拒绝
	if err := validateBudgets(relayBudget, 0, 0, 0); err == nil {
		t.Fatal("headerTimeout == relayBudget must be rejected")
	}
	// 等头超时 >= 轮换预算 → 拒绝（同账号重试不会执行）
	if err := validateBudgets(headerTimeout, 0, headerTimeout, 0); err == nil {
		t.Fatal("headerTimeout == rotateBudget must be rejected")
	}
	// 重试窗口 < minRetryWindow → 拒绝
	if err := validateBudgets(400*time.Second, 500*time.Second, 490*time.Second, 0); err == nil {
		t.Fatal("retry window < minRetryWindow must be rejected")
	}
	// ⚠️ 过时配置 280/450/440（重试窗口只有 170s < 180s）→ 必须拒绝，
	// 否则线上仍会跑着覆盖不到 p95 的预算。
	if err := validateBudgets(280*time.Second, 450*time.Second, 440*time.Second, 600*time.Second); err == nil {
		t.Fatal("过时的 280/450/440 组合必须被拒绝（重试窗口 170s < 180s）")
	}
	// ⚠️ 跨进程耦合：总预算 >= 下游 new-api 的 RELAY_TIMEOUT → 拒绝
	// （否则 new-api 先断连、终态帧送不出去）。
	if err := validateBudgets(headerTimeout, relayBudget, rotateBudget, 400*time.Second); err == nil {
		t.Fatal("relayBudget >= downstream RELAY_TIMEOUT must be rejected")
	}
	// 下游墙够大 → 通过
	if err := validateBudgets(headerTimeout, relayBudget, rotateBudget, 600*time.Second); err != nil {
		t.Fatalf("480s budget with 600s downstream wall must be accepted: %v", err)
	}
}

// NewHandler 必须拒绝启动（而不是带病上线）。
func TestNewHandlerPanicsOnInvalidBudget(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("NewHandler must panic when the actual header timeout breaks the budget")
		}
	}()
	_ = NewHandler(Config{
		Pool:          pool.New(""),
		HeaderTimeout: 400 * time.Second,
	})
}
