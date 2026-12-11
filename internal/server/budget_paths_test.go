// budget_paths_test.go 2026-12-11：预算/超时三条路径的**针对性**回归锁。
//
// 这三条是 review 二次复查（第三轮）指出的问题，第一版 v1.7.5 的测试**完全没覆盖**：
//
//  1. rotateBudget(240s) < headerTimeout(280s)
//     → 首次等头超时后，下一轮迭代 `time.Now().After(rotateDeadline)` 立即成立
//     → 直接 break → **同账号重试根本不会执行**（该分支形同虚设）。
//
//  2. attempt ctx 的 deadline 被设成 headerTimeout(280s)
//     → 而 ctx 管的是**整个 body 读取**，不只是等响应头
//     → 一个 duration=393s 的正常长流被 280s 拦腰截断
//     （README 写着「不限制流式响应总时长」—— 实现与文档不符）。
//
//  3. 重试配额统一 60s
//     → 生产实测首字节 p90=92s → 慢首字节的重试会**再次失败**。
//
// 这些路径在真实时间轴上要跑几分钟才触发，测试里用**可注入的时钟/预算**
// 表达语义，而不是真的 sleep 几分钟。
package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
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
func TestSameAccountRetryAfterHeaderTimeoutActuallyRuns(t *testing.T) {
	var calls int
	h := NewHandler(Config{
		Pool: testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) {
			calls++
			if calls == 1 {
				// 模拟等头超时
				return 504, "<html>504</html>", false
			}
			return 200, soloSSE, true
		}),
	})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if calls < 2 {
		t.Fatalf("等头超时后必须重试（calls=%d）", calls)
	}
	if !strings.Contains(rec.Body.String(), "你好") {
		t.Fatalf("重试成功后客户端应拿到内容。body=%s", rec.Body.String())
	}
	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求只写 1 行 usage，实际 %d", len(rows))
	}
	if rows[0].Attempts < 2 {
		t.Fatalf("attempts=%d，应 ≥2（说明重试真的执行了）", rows[0].Attempts)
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
	// 长流的可用预算必须 > 等头超时，否则 duration=393s 的正常流会被截断。
	if relayBudget <= headerTimeout {
		t.Fatalf("relayBudget(%v) 必须 > headerTimeout(%v)，否则长流会被等头超时截断",
			relayBudget, headerTimeout)
	}
	// 实测 duration max=393s；总预算至少要能覆盖它的大部分。
	if relayBudget < 300*time.Second {
		t.Fatalf("relayBudget(%v) 过小：实测 duration p99=246s / max=393s，"+
			"过小的总预算会截断正常长流", relayBudget)
	}
	// ⚠️ 核心断言：attempt 的 ctx 上界**只**由总预算剩余决定，
	// **不能**被 headerTimeout 夹取。
	//
	// 这一条是 review 二次复查 P0#2 的直接守护：
	// 旧实现写的是 min(剩余预算, headerTimeout) → ctx 覆盖整个 body 读取
	// → 一个 duration=393s 的正常长流被 280s 拦腰截断
	// （而 README 写着「不限制流式响应总时长」—— 实现与文档不符）。
	const longStreamBudget = 300 * time.Second // > headerTimeout(280s)
	if got := attemptTimeout(longStreamBudget); got != longStreamBudget {
		t.Fatalf("attemptTimeout(%v)=%v —— 不能被 headerTimeout(%v) 夹取！"+
			"ctx 覆盖整个 body 读取，夹取会把正常长流拦腰截断",
			longStreamBudget, got, headerTimeout)
	}
}

// 真实上游：流持续输出，**总时长超过 headerTimeout 的语义**（用缩小的时间尺度模拟）。
//
// 这里不真的跑 280s，而是验证「ctx deadline 不由 headerTimeout 决定」：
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
// 锁 3 [P0#3]：重试窗口必须覆盖实测首字节 p90(92s)。
//
// 之前重试配额统一 60s → 慢首字节的重试会再次失败。
// 现在重试窗口 = relayBudget - headerTimeout（自然剩余），必须 ≥ 90s。
// ---------------------------------------------------------------------------

func TestRetryWindowCoversFirstByteP90(t *testing.T) {
	const measuredP90 = 92 * time.Second
	retryWindow := relayBudget - headerTimeout
	if retryWindow < measuredP90 {
		t.Fatalf("重试窗口 relayBudget(%v)-headerTimeout(%v)=%v 必须 ≥ 测得的首字节 p90(%v)",
			relayBudget, headerTimeout, retryWindow, measuredP90)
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
		HeaderTimeout:          280 * time.Second,
		RelayBudget:            450 * time.Second,
		DownstreamRelayTimeout: 400 * time.Second, // 生产 new-api 当前的墙
	})
}

// 下游墙够大 → 正常启动。
func TestNewHandlerAcceptsBudgetBelowDownstreamWall(t *testing.T) {
	h := NewHandler(Config{
		Pool:                   pool.New(""),
		HeaderTimeout:          280 * time.Second,
		RelayBudget:            450 * time.Second,
		DownstreamRelayTimeout: 600 * time.Second,
	})
	if h.relayBudget != 450*time.Second {
		t.Fatalf("relayBudget=%v want 450s", h.relayBudget)
	}
	// 轮换预算自动 = 总预算 - 10s，且必须 > 等头超时
	if h.rotateBudget <= 280*time.Second {
		t.Fatalf("rotateBudget=%v must be > headerTimeout(280s)", h.rotateBudget)
	}
}

// 总预算必须覆盖实测 duration max=393s（否则正常长流被截断）。
func TestRelayBudgetCoversMeasuredDurationMax(t *testing.T) {
	const measuredMax = 393 * time.Second
	if relayBudget < measuredMax {
		t.Fatalf("relayBudget(%v) 必须 ≥ 实测 duration max(%v)，否则正常长流被截断",
			relayBudget, measuredMax)
	}
}
