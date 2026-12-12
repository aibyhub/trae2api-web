// stability_v1_7_5_pool_test.go 2026-12-11 稳定性改造（v1.7.5）的 pool 层回归锁。
//
// 背景（2026-12-11 线上排查）：new-api 报
//
//	json: cannot unmarshal string into Go value of type dto.ChatCompletionsStreamResponse
//
// 根因链：上游 volc-dcdn 504 HTML 错误页 / 首字节超时 → trae2api 终态帧发的是
// **裸字符串** data: "..." → new-api 无条件把每行 data: 反序列化进
// dto.ChatCompletionsStreamResponse（该结构体无 error 字段）→ 二次解析错误
// 把真实原因（上游过载 / 预填超时）彻底掩盖。
//
// 同时发现并修掉的两个结构性问题：
//  1. 上游 5xx（服务端过载）被当成账号错误惩罚 → 账号冷却 → 粘性断链
//     → 换号 → Trae 提示词缓存全冷 → 预填更慢 → 更容易再 504 的正反馈；
//  2. 单次首字节超时（300s）== 轮换总预算（300s）→ 第一跳烧光预算，
//     MaxRotate=3 形同虚设。
//
// 本文件锁住这些行为，防止回归。
package server

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
	"trae2api-web/internal/upstream"
)

// ---------------------------------------------------------------------------
// 锁 1：终态帧必须是单帧 OpenAI 错误对象，不能是裸字符串。
//
// 下游 new-api rc.49 的流扫描器对每行 data: 无条件 json.Unmarshal 到
// dto.ChatCompletionsStreamResponse（只有 id/object/created/model/
// system_fingerprint/choices/usage，无 error 字段）：
//   - data: "文本"  → 反序列化目标 struct、实参 string → unmarshal 报错；
//   - data: {"error":{...}} → 忽略未知字段 → 解析成功，错误原样透传客户端。
// 所以这里逐帧断言「必须是 JSON 对象」。
// ---------------------------------------------------------------------------

func TestTerminalFrameIsJSONObjectOnly(t *testing.T) {
	h := NewHandler(Config{
		Pool:     pool.New(""),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) { return 200, soloSSE, true }),
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	body := rec.Body.String()
	var dataFrames []string
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		if payload == "" || payload == "[DONE]" {
			continue
		}
		dataFrames = append(dataFrames, payload)
	}
	if len(dataFrames) == 0 {
		t.Fatalf("no data frame at all: %q", body)
	}
	for _, f := range dataFrames {
		// 关键回归锁：裸字符串会让 new-api 抛 unmarshal 错误。
		if !strings.HasPrefix(f, "{") {
			t.Fatalf("data frame must be a JSON object, got %q (breaks new-api unmarshal)", f)
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(f), &obj); err != nil {
			t.Fatalf("data frame must be valid JSON: %v (%q)", err, f)
		}
	}
	// 终态错误帧应含 error 对象。
	found := false
	for _, f := range dataFrames {
		var obj map[string]any
		_ = json.Unmarshal([]byte(f), &obj)
		if _, ok := obj["error"]; ok {
			found = true
		}
	}
	if !found {
		t.Fatalf("want an error object frame, got %v", dataFrames)
	}
	// 不得再发 event: error 行（new-api 扫描器丢弃非 data: 前缀的行）。
	if strings.Contains(body, "event: error") {
		t.Fatalf("must not emit 'event: error' line: %q", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 2：终态错误对象必须能被 OpenAI 兼容 SDK 识别，且携带真实原因。
// 真实原因（上游 504 / 首字节超时）不能被吞掉——这是本次改造的核心诉求：
// 「如果上游超时，那就超时。不要把错误搞错了。」
// ---------------------------------------------------------------------------

func TestTerminalErrorCarriesRealReason(t *testing.T) {
	h := NewHandler(Config{
		Pool:     pool.New(""),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) { return 200, soloSSE, true }),
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	body := rec.Body.String()
	// 空账号池 → 真实原因就是「无可用账号」，所以这里的
	// 「all accounts unavailable (cooling/disabled)」文案是**准确**的。
	//
	// 注意（2026-12-11 六次复查）：文案前缀现在**按真实原因变化**——
	// header_timeout / transport_error 时不会再写 cooling/disabled（那会误导）。
	// 本用例专门锁「无账号」这个分支。
	if !strings.Contains(body, "all accounts unavailable") {
		t.Fatalf("empty pool should report all accounts unavailable, got %q", body)
	}
	if !strings.Contains(body, `"code":"no_healthy_account"`) {
		t.Fatalf("empty pool error code should be no_healthy_account, got %q", body)
	}
	if !strings.Contains(body, `"type":"api_error"`) {
		t.Fatalf("want api_error type, got %q", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 3：轮换预算必须大于单次首字节超时，否则轮换形同虚设。
//
// 旧版：rotateBudget == HeaderTimeout(300s) == TimeoutSeconds(300s)
//      → 第一跳等满 300s 后 `time.Now().After(rotateDeadline)` 成立 → 直接 break。
// 现版：rotateBudget(470s) > headerTimeout(300s)，且 ≤ 总预算(480s)，保证同号重试能真正执行。
// ---------------------------------------------------------------------------

func TestRotateBudgetExceedsSingleHeaderTimeout(t *testing.T) {
	// 2026-12-11：预算体系重新设计后，本断言的口径变了。
	//
	// 旧断言：rotateBudget > 5min（因为旧版单次首字节超时是 300s，
	// 而 rotateBudget 也是 300s → 第一跳烧光预算，轮换形同虚设）。
	//
	// 现版（v1.7.5，review 二次/三次复查后）的要求是**四者互相约束**：
	//   ① headerTimeout(300s) < relayBudget(480s)
	//      ← 等头超时必须在总预算内
	//   ② rotateBudget(470s) > headerTimeout(300s)
	//      ← **关键**：否则首次等头超时后，下一轮迭代的
	//        `time.Now().After(rotateDeadline)` 立即成立 → 直接 break
	//        → 同账号重试根本不会执行（review 二次复查 P0#1）
	//   ③ relayBudget < 下游 new-api 的 RELAY_TIMEOUT（必须**严格小于**）
	//      ← 否则 new-api 先断连、终态帧送不出去。
	//      ⚠️ 这条**不再硬编码 400s**：下游墙是可配的（new-api 那边要同步调大），
	//      由 validateBudgets 用**实际配置**在启动期校验。
	//   ④ relayBudget - headerTimeout >= minRetryWindow(180s)
	//      ← 重试窗口要覆盖实测首字节 p95=163s（review 二次复查 P0#3）
	//   ⑤ rotateBudget ≤ relayBudget
	//
	// 这些由 init() 的 panic 断言在启动期保证，且由 validateBudgets 用
	// **实际配置值**再校验一次（防 TW2A_TIMEOUT_SECONDS 注入）。
	if headerTimeout >= relayBudget {
		t.Fatalf("headerTimeout(%v) must be < relayBudget(%v)", headerTimeout, relayBudget)
	}
	if rotateBudget <= headerTimeout {
		t.Fatalf("rotateBudget(%v) must be > headerTimeout(%v)——否则首次等头超时后"+
			"轮换预算已耗尽，同账号重试不会执行", rotateBudget, headerTimeout)
	}
	if rotateBudget > relayBudget {
		t.Fatalf("rotateBudget(%v) must be <= relayBudget(%v)", rotateBudget, relayBudget)
	}
	// 重试窗口必须 ≥ minRetryWindow（覆盖实测首字节 p95=163s），否则慢首字节的重试会再次失败。
	if relayBudget-headerTimeout < minRetryWindow {
		t.Fatalf("retry window relayBudget(%v)-headerTimeout(%v)=%v must be >= %v (measured p95 first-byte = 163s)",
			relayBudget, headerTimeout, relayBudget-headerTimeout, minRetryWindow)
	}
	// 总预算必须覆盖实测 duration max=395s（否则正常长流被截断）。
	if relayBudget < 395*time.Second {
		t.Fatalf("relayBudget(%v) must cover the measured duration max=395s", relayBudget)
	}
}

// ---------------------------------------------------------------------------
// 锁 4：上游 5xx（服务端过载）不得惩罚账号。
//
// 旧版走 NoteError：连续 3 次 → 账号硬冷却 10min → healthy() 判否 →
// 粘性断链 → 换号 → Trae 提示词缓存冷 → 预填更慢 → 更容易再 5xx。
// 现版走 NoteUpstreamOverload：只软冷却（降优先级），粘性仍在。
// ---------------------------------------------------------------------------

func TestUpstream5xxDoesNotHardCooldownAccount(t *testing.T) {
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at", ExpiresAt: 9999999999})
	// 模拟上游连续 3 次 5xx。
	for i := 0; i < 3; i++ {
		p.NoteUpstreamOverload("u1", time.Minute, "upstream 504")
	}
	// 账号不应被硬冷却（硬冷却会排除粘性）。
	if !p.IsStickyEligible("u1", time.Now()) {
		t.Fatal("upstream 5xx must not hard-cooldown the account (would break session stickiness)")
	}
	// 但应记为软冷却（普通选号时降优先级）。
	if !p.IsSoftCooling("u1", time.Now()) {
		t.Fatal("upstream 5xx should mark a soft cooldown")
	}
	// 成功后软冷却应解除。
	p.NoteSuccess("u1")
	if p.IsSoftCooling("u1", time.Now()) {
		t.Fatal("soft cooldown must clear on success")
	}
}

// ---------------------------------------------------------------------------
// 锁 5：首字节超时应同账号重试（保 Trae 提示词缓存），而不是直接换号。
// ---------------------------------------------------------------------------

func TestHeaderTimeoutRetriesSameAccount(t *testing.T) {
	// 该行为在 handler 内以日志+重试次数实现；此处锁住「同号重试次数上限」常量，
	// 避免有人调大到无上限（客户端会被挂在原地）。
	if maxStickyRetries != 1 {
		t.Fatalf("maxStickyRetries=%d, want 1 (one retry covers transient CDN queueing; more hangs the client)", maxStickyRetries)
	}
}

// ---------------------------------------------------------------------------
// 锁 6：上游 5xx 的错误分类必须落到 ErrServer（而不是被当成账号类错误）。
// 火山 CDN 的 504 HTML 错误页不含 1005/401/429/404 特征。
// ---------------------------------------------------------------------------

func TestClassifyUpstream504IsServerError(t *testing.T) {
	html := `<!DOCTYPE HTML PUBLIC "-//IETF//DTD HTML 2.0//EN">
<html><head><title>504 Gateway Time-out</title></head>
<body><h1>504 Gateway Time-out</h1><hr/>Powered by volc-dcdn</body></html>`
	if got := upstream.Classify(504, html); got != upstream.ErrServer {
		t.Fatalf("504 HTML must classify as ErrServer, got %v", got)
	}
	// 真实会话失效仍须落到 ErrSessionDead（不能被 5xx 分支误伤）。
	if got := upstream.Classify(401, "token invalid"); got != upstream.ErrSessionDead {
		t.Fatalf("401 must stay ErrSessionDead, got %v", got)
	}
}
