// real_upstream_test.go 2026-12-11：**真实上游**（真 httptest.Server）回归锁。
//
// 为什么必须有这层（2026-12-11 review P0#2 的直接产物）：
//
// v1.7.5 第一版的新测试全部用 handler_test.go 的 fake RoundTripper，
// 而 fake **不模拟「request ctx 取消 → body 读取失败」这条传导**。
// 于是下面这个**生产必现**的 bug 在测试里全绿：
//
//	internal/server/handler.go:890
//	rc, status, ... := ChatStreamWithRateLimit(attemptCtx, ...)  // 返回 resp.Body
//	cancelAttempt()                                                // ← 立刻取消 ctx
//
// Go 的 request context 控制**整个 body 生命周期**，不是只管建连和响应头。
// 提前 cancel → 真实上游流在首块缓冲后报 `context canceled`，
// 客户端拿到的是「上游流中断」而不是模型回答。
//
// 用真实 httptest.Server（真 TCP + 真 http.Transport）才能暴露它。
// 本文件的所有测试都用真实上游。
package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/pool"
	"trae2api-web/internal/upstream"
)

// realUpstream 起一个**真实** HTTP server，返回指向它的 upstream.Client。
//
// 行为由 fn 决定：每次请求调用一次，可写响应头、延迟、分块吐 SOLO SSE。
func realUpstream(t *testing.T, fn func(w http.ResponseWriter, r *http.Request, n int)) *upstream.Client {
	t.Helper()
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		fn(w, r, n)
	}))
	t.Cleanup(srv.Close)
	return &upstream.Client{
		HTTP:      &http.Client{},
		AgentHost: srv.URL,
		UgHost:    srv.URL,
		OAuthHost: srv.URL,
		ClientID:  upstream.ClientID,
	}
}

// soloChunk 是一个 SOLO SSE 的 output 事件（上游真实协议形态）。
const soloChunk = "event:output\ndata:{\"response\":\"hi\"}\n\n"

// ---------------------------------------------------------------------------
// 锁 1 [P0#1]：handler 不得在拿到响应体后立刻取消 attempt ctx。
//
// 回归症状（修复前）：上游返回了 3 个 chunk，客户端收到
// 「上游流中断: context canceled」，一个 token 都没有。
// ---------------------------------------------------------------------------

func TestRealUpstreamBodyNotKilledByAttemptCancel(t *testing.T) {
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		for i := 0; i < 3; i++ {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(300 * time.Millisecond):
			}
			fmt.Fprint(w, soloChunk)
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

	if !strings.Contains(body, "hi") {
		t.Fatalf("上游返回了内容，客户端却没收到 —— attempt ctx 提前取消打断了 body 读取。body=%s", body)
	}
	if strings.Contains(body, "context canceled") {
		t.Fatalf("客户端不应看到 context canceled。body=%s", body)
	}
	// 3 个 chunk 都应透传
	if n := strings.Count(body, `"content":"hi"`); n != 3 {
		t.Fatalf("want 3 content chunks, got %d: %s", n, body)
	}
}

// ---------------------------------------------------------------------------
// 锁 2 [P0#1 衍生]：非流式路径同样不能在读 body 前取消 ctx。
// ---------------------------------------------------------------------------

func TestRealUpstreamNonStreamBodyNotKilled(t *testing.T) {
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		time.Sleep(200 * time.Millisecond)
		fmt.Fprint(w, "event:output\ndata:{\"response\":\"hello-nonstream\"}\n\n")
		fmt.Fprint(w, "event:done\ndata:{\"finish_reason\":\"stop\"}\n\n")
		w.(http.Flusher).Flush()
	})
	h := NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if !strings.Contains(body, "hello-nonstream") {
		t.Fatalf("非流式响应丢了内容 —— attempt ctx 提前取消。body=%s", body)
	}
}

// ---------------------------------------------------------------------------
// 锁 3 [P1#4]：传输错误后重试成功 → **一次请求仍然只写一行 usage**。
//
// 这正是第一版 v1.7.5 声称「一次请求一行」但**没覆盖**的场景
// （review P1#4：原测试只测 ok/504/429 三种单次场景）。
// 修复前：中间态写 1 行 + 最终态写 1 行 = 2 行。
//
// 注意用**两个账号**：单账号池在传输错误后会把该出口隔离（无号可用 → 失败），
// 那是**预期行为**，测不到「重试成功」这条路径。
// ---------------------------------------------------------------------------

func TestRealUpstreamTransportErrorThenSuccessWritesOneUsageRow(t *testing.T) {
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		if n == 1 {
			// 第一次：直接断开连接（传输错误）
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					conn.Close()
					return
				}
			}
			return
		}
		// 第二次：正常返回
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fmt.Fprint(w, soloChunk)
		fmt.Fprint(w, "event:done\ndata:{\"finish_reason\":\"stop\"}\n\n")
		w.(http.Flusher).Flush()
	})
	dir := t.TempDir()
	h := NewHandler(Config{
		Pool: testPoolWith(
			&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
			&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
		),
		Upstream: up,
		DataDir:  dir,
	})
	h.usage = NewUsageStore("") // 换干净 store：NewHandler 默认与全包测试共享存量数据
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求必须只写 1 行 usage，实际 %d 行", len(rows))
	}
	if !strings.Contains(rec.Body.String(), "hi") {
		t.Fatalf("重试成功后客户端应拿到内容。body=%s", rec.Body.String())
	}
	// 最终这一行应是 ok，且**带上**中间态的瞬时故障分类词（可观测性不丢）。
	if rows[0].Status != "ok" {
		t.Fatalf("最终状态应为 ok，实际 %q (error=%q)", rows[0].Status, rows[0].Error)
	}
	if !strings.Contains(rows[0].Error, "出口/网络故障") {
		t.Fatalf("瞬时故障信息应合并进最终那一行（面板 errs 透视依赖），实际 error=%q", rows[0].Error)
	}
}

// ---------------------------------------------------------------------------
// 锁 3b [P1#4]：传输错误后**所有账号都失败** → 同样只写一行。
// ---------------------------------------------------------------------------

func TestRealUpstreamAllTransportErrorsWriteOneUsageRow(t *testing.T) {
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				conn.Close()
				return
			}
		}
	})
	h := NewHandler(Config{
		Pool: testPoolWith(
			&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
			&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
		),
		Upstream: up,
	})
	h.usage = NewUsageStore("") // 换干净 store：NewHandler 默认与全包测试共享存量数据
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	rows := h.usage.Since(0)
	if len(rows) != 1 {
		t.Fatalf("一次请求必须只写 1 行 usage，实际 %d 行", len(rows))
	}
	if rows[0].Status != "error" {
		t.Fatalf("最终状态应为 error，实际 %q", rows[0].Status)
	}
	if !strings.Contains(rows[0].Error, "出口/网络故障") {
		t.Fatalf("error 行应保留「出口/网络故障」分类词（面板 errs 透视依赖），实际 error=%q", rows[0].Error)
	}
}

// ---------------------------------------------------------------------------
// 锁 4 [P0#3]：流内业务错误 4011（频率超限）必须让账号**硬冷却**。
//
// 4011 是 **HTTP 200 + event:error**（SOLO 的真实形态），
// 走不到 handler 的 `status >= 400` 分支。
// 修复前：只走 NoteError（连续 3 次才冷却）→ 限流账号继续被粘性选中打。
// ---------------------------------------------------------------------------

func TestRealUpstreamBizRateLimitHardCooldownsAccount(t *testing.T) {
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fmt.Fprint(w, "event:error\ndata:{\"code\":4011,\"message\":\"请求频率超限\"}\n\n")
		w.(http.Flusher).Flush()
	})
	p := pool.New("")
	p.Add(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	p.SetCredits("u1", 100)
	h := NewHandler(Config{Pool: p, Upstream: up, AgentV3Mode: "off"})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	st, ok := p.Status("u1")
	if !ok {
		t.Fatal("账号状态丢失")
	}
	if !st.Cooling {
		t.Fatalf("4011 限流后账号必须被硬冷却（恢复前不可用），实际状态=%+v", st)
	}
	if p.IsSoftCooling("u1", time.Now()) {
		t.Fatalf("4011 是硬冷却，不应被标成软冷却。状态=%+v", st)
	}
	// 粘性也不该再选中它
	if p.PickSticky("conv-4011", nil) != nil {
		t.Fatal("硬冷却账号不得被粘性选中")
	}
}

// 流内 4011 若在写出任何正文 chunk 前到达且有健康备号：换号重试，
// 客户端只看到成功流（无错误终态帧、只有一个 [DONE]）。
func TestRealUpstreamPreOutputRateLimitFailsOver(t *testing.T) {
	var seen []string
	up := realUpstream(t, func(w http.ResponseWriter, r *http.Request, n int) {
		seen = append(seen, r.Header.Get("X-Uid"))
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		if n == 1 {
			fmt.Fprint(w, "event:error\ndata:{\"code\":4011,\"message\":\"rate limited\"}\n\n")
		} else {
			fmt.Fprint(w, soloChunk)
			fmt.Fprint(w, "event:done\ndata:{\"finish_reason\":\"stop\"}\n\n")
		}
		w.(http.Flusher).Flush()
	})
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up, AgentV3Mode: "off"})
	h.usage = NewUsageStore("")
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, `"content":"hi"`) {
		t.Fatalf("换号后客户端应收到正文，body=%s", body)
	}
	if strings.Contains(body, "上游错误") || strings.Contains(body, "solo error code=4011") {
		t.Fatalf("被抑制的首次 4011 不应泄漏给客户端，body=%s", body)
	}
	if n := strings.Count(body, "data: [DONE]"); n != 1 {
		t.Fatalf("want exactly one [DONE], got %d: %s", n, body)
	}
	if len(seen) != 2 || seen[0] == seen[1] {
		t.Fatalf("应换到另一个账号重试，seen=%v", seen)
	}
	st1, _ := p.Status(seen[0])
	if !st1.Cooling {
		t.Fatalf("首次 4011 账号应被硬冷却，状态=%+v", st1)
	}
	st2, _ := p.Status(seen[1])
	if st2.Cooling {
		t.Fatalf("成功账号不应被冷却，状态=%+v", st2)
	}
	rows := h.usage.Since(0)
	if len(rows) != 1 || rows[0].Status != "ok" || rows[0].Attempts != 2 {
		t.Fatalf("应只落 1 行成功 usage 且 attempts=2，rows=%+v", rows)
	}
}
