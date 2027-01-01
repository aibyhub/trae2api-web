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

// terminalErrorCode 由**终态原因枚举**推导 error.code。
//
// 2026-12-11 review 四次复查：之前按 msg 做子串匹配，有两个问题：
//  1. 顺序敏感（"504" 分支在 "header timeout" 之前）；
//  2. msg 前面会拼上 transientErrs（中间态），里面可能含 "504"/"429" 字样，
//     于是一笔「等头超时」的请求会被报成 upstream_server_error。
//
// 现在改为由 recTerminalReason（真实原因枚举）直接映射，不再解析文本。
func terminalErrorCode(reason string) string {
	switch reason {
	case "rate_limited":
		return "rate_limited"
	case "plan_limit":
		return "plan_limit"
	case "session_dead":
		return "session_dead"
	case "upstream_404":
		return "upstream_not_found"
	case "upstream_5xx":
		return "upstream_server_error"
	case "header_timeout":
		return "upstream_header_timeout"
	case "transport_error":
		return "upstream_transport_error"
	case "rotate_exhausted":
		return "rotation_budget_exhausted"
	case "relay_budget_exhausted":
		return "relay_budget_exhausted"
	case "idle_kill":
		return "upstream_stream_idle"
	case "stream_error":
		return "upstream_stream_error"
	case "token_refresh_failed":
		return "token_refresh_failed"
	case "upstream_business_error":
		return "upstream_business_error"
	case "client_gone":
		return "client_gone"
	case "no_account":
		return "no_healthy_account"
	default:
		return "upstream_error"
	}
}

// writeSSETerminalError SSE 头已提交后的标准错误终态：
//
//	event: error
//	data: {"error":{"message":"...","type":"api_error","code":"..."}}
//
//	data: [DONE]
//
// 不再把错误文本伪装成带 finish_reason:"stop" 的普通助手 chunk；
// 单次 Write 保证与心跳不交错，code 由调用方按真实原因显式传入。
func writeSSETerminalError(w io.Writer, msg, model, code string) {
	_ = upstream.WriteSSETerminal(w, nil, msg, model, code)
}
