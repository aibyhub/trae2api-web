// heartbeat.go 流式请求护线三件套：
//   - heartbeatWriter：轮换等待 + SSE 推流两阶段共享出口，互斥保证心跳与 chunk 不交错；
//   - runHeartbeat：上游静默期逐秒级发 SSE 注释（ ": ping" ），注释行不进事件流，
//     OpenAI 兼容 SDK 一律忽略；防客户端/中间代理读超时，
//     让「上游首字节慢」时客户端保持在线直到终态；
//   - writeSSETerminalError：轮换预算耗尽时的流内终态（event:error + OpenAI
//     错误对象 + [DONE]，一次 Write 保证原子性）。
package server

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"trae2api-web/internal/upstream"
)

// heartbeatWriter 带互斥的 ResponseWriter/Flusher 包装；Header 透传（SSE 头已提交），
// 不声明 WriteHeader（终态状态不可再改，调用方也不该再走 JSON 通道）。
type heartbeatWriter struct {
	mu sync.Mutex
	w  http.ResponseWriter
	fl http.Flusher
}

func (s *heartbeatWriter) Header() http.Header { return s.w.Header() }

func (s *heartbeatWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (s *heartbeatWriter) Flush() {
	s.mu.Lock()
	if s.fl != nil {
		s.fl.Flush()
	}
	s.mu.Unlock()
}

// WriteHeader 补齐 http.ResponseWriter 接口：接口达成用（流场景下头部已提交
// 或由 streamOpts 自写，此刻再写无副作用——net/http 对已提交头忽略二次 WriteHeader）。
func (s *heartbeatWriter) WriteHeader(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.w.WriteHeader(status)
}

// runHeartbeat 每 heartbeatInterval 发一条注释心跳，直到 done 关闭或写失败
// （客户端断开）。与 chunk/终态报错经由同一 mutex 出口，互不交错。
func runHeartbeat(w http.ResponseWriter, done <-chan struct{}) {
	fl, ok := w.(http.Flusher)
	if !ok {
		return
	}
	t := time.NewTicker(heartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-t.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			fl.Flush()
		}
	}
}

// terminalErrorCode 从终态消息推导一个**反映真实原因**的错误码（字符串）。
// 2026-12-11：之前固定写死 "no_healthy_account"，导致 header_timeout /
// upstream_5xx / rate_limited 等全部被标成「无账号可用」，客户端与面板都
// 分辨不出真实故障类型。
func terminalErrorCode(msg string) string {
	l := strings.ToLower(msg)
	switch {
	case strings.Contains(l, "限流") || strings.Contains(l, "rate limit") || strings.Contains(l, "429"):
		return "rate_limited"
	case strings.Contains(l, "504") || strings.Contains(l, "502") || strings.Contains(l, "503") ||
		strings.Contains(l, "5xx") || strings.Contains(l, "server error"):
		return "upstream_server_error"
	case strings.Contains(l, "首字节超时") || strings.Contains(l, "header timeout") ||
		strings.Contains(l, "awaiting response headers"):
		return "upstream_header_timeout"
	case strings.Contains(l, "预算") || strings.Contains(l, "budget"):
		return "relay_budget_exhausted"
	case strings.Contains(l, "冻结") || strings.Contains(l, "看门狗"):
		return "upstream_stream_idle"
	case strings.Contains(l, "客户端断开"):
		return "client_gone"
	case strings.Contains(l, "no healthy account") || strings.Contains(l, "all accounts unavailable"):
		return "no_healthy_account"
	default:
		return "upstream_error"
	}
}

// writeSSETerminalError SSE 头已提交后的终态报错。
//
// 协议约束（2026-12-11 对齐 new-api rc.49/rc.52 实测）：
// 下游 new-api 的流扫描器对每一行 data: 帧都无条件 json.Unmarshal 到
// dto.ChatCompletionsStreamResponse（该结构体只有 id/object/created/model/
// system_fingerprint/choices/usage 六个字段，**没有 error 字段**）。于是：
//   - data: "错误字符串"  → 反序列化目标是 struct 而实参是 string
//     → `json: cannot unmarshal string into Go value of type
//     dto.ChatCompletionsStreamResponse`；真实原因（上游 504 / 首字节超时）
//     被这个二次错误彻底掩盖。
//   - data: {"error":{...}} → 结构体无 error 字段，json 忽略未知字段 →
//     **解析成功**，但 new-api **不会识别它是错误**：它只看 choices，
//     没有 choices 就不记任何东西；随后收到 [DONE] 就把 end_reason 设为 done
//     → IsNormalEnd() 为真 → **记为正常结束**（客户端看到「空回复成功」，
//     甚至可能被 ResponseText2Usage 按 prompt 估算 usage 而误计费）。
//
// 因为 new-api 不改（不升级、不改码），只能由本层规避。终态发**两帧**：
//
//	帧1（关键）：一个**标准 chat.completion.chunk**，错误信息放在
//	    delta.content 里、finish_reason 置 "stop"。
//	    → new-api 能正常解析（不再是 unmarshal 错误）；
//	    → new-api 看到 finish_reason 非空 → MarkCompleted，状态自洽；
//	    → 客户端**必定看到错误文字**，不会误判成「空回复成功」。
//	帧2：保留 OpenAI error 对象，给懂行的客户端、以及未来 new-api 若支持了能用上。
//	末帧：data: [DONE]
//
// 单次 Write 保证与心跳不交错。
func writeSSETerminalError(w io.Writer, msg, model string) {
	// 复用 upstream 包的实现（同一套格式，避免两处漂移）。
	// code 按真实原因推导（header_timeout / upstream_5xx / rate_limited …），
	// 不再固定写死 no_healthy_account（2026-12-11 review P1#6c）。
	_ = upstream.WriteSSETerminal(w, nil, msg, model, terminalErrorCode(msg))
}
