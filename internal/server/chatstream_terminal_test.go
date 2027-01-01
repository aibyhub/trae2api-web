// chatstream_terminal_test.go 流式守护行为锁：
//  1. stream 请求一律先落 SSE 头 + 首个 ": ping" 心跳注释（防上游慢首字节期间客户端悬挂）；
//  2. 全部账号不可用（或轮换预算耗尽）时终态＝**单帧 OpenAI 错误对象** + [DONE]，
//     不再发 503 JSON（头已提交）。
//
// 协议变更（2026-12-11）：终态曾同时发 `event: error` + **裸字符串帧**
// `data: "错误文本"`。下游 new-api rc.49 的流扫描器对每行 data: 帧无条件
// json.Unmarshal 到 dto.ChatCompletionsStreamResponse（该结构体**无 error 字段**），
// 裸字符串导致 `json: cannot unmarshal string into Go value of type
// dto.ChatCompletionsStreamResponse` —— 真实故障原因被二次解析错误彻底掩盖。
// 现在只发一帧 `data: {"error":{...}}`（json 解析成功，错误原样透传给客户端）。
package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"trae2api-web/internal/pool"
)

func TestChatStreamEarlySSEAndTerminalError(t *testing.T) {
	h := NewHandler(Config{
		Pool:     pool.New(""),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) { return 200, soloSSE, true }),
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Errorf("ct=%q", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, ": ping\n\n") {
		t.Errorf("missing initial heartbeat comment: %q", body)
	}
	// 终态必须是**一帧** OpenAI 错误对象（json 对象，不能是裸字符串）。
	if !strings.Contains(body, `"code":"no_healthy_account"`) {
		t.Errorf("missing openai-style error object: %q", body)
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Errorf("missing [DONE]: %q", body)
	}
	// 回归锁：不得再出现裸字符串 data 帧（下游 new-api 会因此抛 unmarshal 错误）。
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		if payload == "" || payload == "[DONE]" {
			continue
		}
		if !strings.HasPrefix(payload, "{") {
			t.Errorf("terminal frame must be a JSON object, got bare string %q (breaks new-api unmarshal)", payload)
		}
	}
	// 标准 SSE 错误终态：必须带 event: error 行 + error JSON 对象。
	if !strings.Contains(body, "event: error\n") {
		t.Errorf("want standard event: error line: %q", body)
	}
}

// 非流式请求不得提前提交头：终态仍是 503 JSON（向后兼容老客户端）。
func TestChatNonStreamKeeps503JSON(t *testing.T) {
	h := NewHandler(Config{
		Pool:     pool.New(""),
		Upstream: newFakeUpstream(t, func(string) (int, string, bool) { return 200, soloSSE, true }),
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "event: error") {
		t.Errorf("non-stream must stay JSON: %q", rec.Body)
	}
}
