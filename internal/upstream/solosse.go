// solosse.go SOLO 自定义 SSE 解析 → OpenAI SSE（流式转换 + 非流式聚合）。
//
// SOLO 事件序列（SPEC §4.6，实测）：
//
//	id:1
//	event:metadata
//	data:{"model":"","session_id":"...","prompt_completion_id":0,...}
//
//	id:2
//	event:timing_cost
//	data:{"name":"llm_raw_chat_v2",...}
//
//	event:output                          ← ×N，核心内容
//	data:{"response":"<content 增量>",
//	      "reasoning_content":"<思考链增量>",
//	      "tool_calls":<null 或工具调用>}
//
//	event:extra_info                       ← 含 reasoning_content 完整版
//	event:token_usage
//	data:{"prompt_tokens":21,"completion_tokens":142,"total_tokens":163,"reasoning_tokens":135}
//
//	event:done
//	data:{"finish_reason":"stop"}
package upstream

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// SOLOEvent 单条 SOLO SSE 事件（归一化）。
type SOLOEvent struct {
	Event        string          // metadata | timing_cost | output | extra_info | token_usage | done | error
	Response     string          // output: content 增量
	Reasoning    string          // output: 思考链增量
	ToolCalls    json.RawMessage // output: 工具调用（null 或对象/数组）
	Usage        map[string]any  // token_usage
	FinishReason string          // done
	ErrorCode    int64           // error
	ErrorMessage string          // error
}

// SOLOStreamError 上游 SSE 流内的业务错误（event:error）。非流式聚合时返回，
// 调用方可据此分类冷却账号并轮转。
type SOLOStreamError struct {
	Code int64
	Msg  string
	// TerminalWritten = 上游错误帧的终态已由本层写入（error 对象 + [DONE]）。
	// 调用方据此**不再重复写**终态，否则下游会收到两个 [DONE] 和两帧错误
	// （2026-12-11 实测：solos 上游 error 事件 + handler 终态 → 重复）。
	TerminalWritten bool
	// RateLimit 限流信息（仅 4011/4008 时非零）：从 HTTP 响应头 Retry-After
	// 与 body 解析出的恢复时长 / 每日重置时刻。
	//
	// 为什么需要它：流内 event:error 是 **HTTP 200**（不是 4xx），
	// 走不到 handler 里 `status >= 400` 的限流分支；若不把它带到 handler，
	// 4011（频率超限）/4008（配额耗尽）就只会走 NoteError（连续 3 次才冷却），
	// 限流账号仍会被粘性选中继续打（2026-12-11 review P0#3）。
	RateLimit RateLimitInfo
}

func (e *SOLOStreamError) Error() string {
	return fmt.Sprintf("solo error code=%d msg=%s", e.Code, e.Msg)
}

// Kind 将 SSE 流内错误分类。
//
// 2026-12-11（review P0#3）：之前只认 1005 → ErrPlanLimit，其余一律 ErrClient，
// 导致 **4011（频率超限）/4008（配额耗尽）** 这两类限流在 HTTP 200 的流内错误里
// 无法被识别为限流 → 账号不会被硬冷却。
//   - 4011 → ErrSoftRate（按上游给的时长冷却）
//   - 4008 → ErrQuotaExhausted（等每日重置）
func (e *SOLOStreamError) Kind() ErrKind {
	switch e.Code {
	case 1005:
		return ErrPlanLimit
	case 4011:
		return ErrSoftRate
	case 4008:
		return ErrQuotaExhausted
	}
	return ErrClient
}

// ParseSOLOLine 解析一条事件（eventName 为 event 行值，dataLine 为 data 行值）。
func ParseSOLOLine(eventName, dataLine string) (*SOLOEvent, error) {
	ev := &SOLOEvent{Event: strings.TrimSpace(eventName)}
	if dataLine == "" {
		return ev, nil
	}
	var raw map[string]any
	if err := json.Unmarshal([]byte(dataLine), &raw); err != nil {
		return nil, err
	}
	switch ev.Event {
	case "output":
		if v, ok := raw["response"].(string); ok {
			ev.Response = v
		}
		if v, ok := raw["reasoning_content"].(string); ok {
			ev.Reasoning = v
		}
		if tc, ok := raw["tool_calls"]; ok {
			ev.ToolCalls, _ = json.Marshal(tc)
		}
	case "token_usage":
		ev.Usage = raw
	case "done":
		if v, ok := raw["finish_reason"].(string); ok {
			ev.FinishReason = v
		}
	case "error":
		if v, ok := raw["code"].(float64); ok {
			ev.ErrorCode = int64(v)
		}
		if v, ok := raw["message"].(string); ok {
			ev.ErrorMessage = v
		}
	}
	return ev, nil
}

// sseState 维护一行 SSE 的 event/data 跨行累积。
type sseState struct {
	event string
	data  strings.Builder
}

// reset 清空状态（事件边界触发）。
func (s *sseState) reset() {
	s.event = ""
	s.data.Reset()
}

// scanLine 处理一行；返回该行触发的事件（事件边界时解析并返回）。
func scanLine(st *sseState, line string) *SOLOEvent {
	switch {
	case line == "":
		if st.event == "" {
			st.reset()
			return nil
		}
		ev, err := ParseSOLOLine(st.event, st.data.String())
		st.reset()
		if err != nil {
			return nil
		}
		return ev
	case strings.HasPrefix(line, "event:"):
		st.event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
	case strings.HasPrefix(line, "data:"):
		// SSE 规范：同一事件的多行 data 以 LF 连接后再解析。
		// 旧实现直接首尾拼接会破坏多行 payload 的 JSON（2026-10-25 修正，
		// 单行事件——当前上游的唯一实测形态——行为不变）。
		if st.data.Len() > 0 {
			st.data.WriteByte('\n')
		}
		st.data.WriteString(strings.TrimPrefix(line, "data:"))
	}
	// 其余（":" 注释行等）无动作忽略——不放空 case 避开 staticcheck SA4017 误报
	return nil
}

// Aggregate 读取完整 SOLO SSE，聚合 response + reasoning + tool_calls + usage，
// 产出单个 OpenAI chat.completion（非流式）。
func Aggregate(r io.Reader, model string) (map[string]any, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	var (
		id           string
		content      strings.Builder
		reasoning    strings.Builder
		finishReason = "stop"
		usage        map[string]any
		toolCalls    = map[int]map[string]any{}
		toolOrder    []int
		upstreamErr  error
	)
	st := &sseState{}
	for {
		line, err := br.ReadString('\n')
		if err != nil && err != io.EOF {
			return nil, err
		}
		if ev := scanLine(st, strings.TrimRight(line, "\r\n")); ev != nil {
			switch ev.Event {
			case "metadata":
				if id == "" && ev.Usage != nil {
					// metadata 无 id 可用，保留为空，末尾补 chatcmpl。
				}
			case "output":
				content.WriteString(ev.Response)
				reasoning.WriteString(ev.Reasoning)
				mergeToolCallJSON(toolCalls, &toolOrder, ev.ToolCalls)
			case "token_usage":
				usage = ev.Usage
			case "done":
				if ev.FinishReason != "" {
					finishReason = ev.FinishReason
				}
			case "error":
				upstreamErr = &SOLOStreamError{Code: ev.ErrorCode, Msg: ev.ErrorMessage}
			}
		}
		if err == io.EOF {
			break
		}
	}
	if upstreamErr != nil {
		return nil, upstreamErr
	}
	if id == "" {
		id = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}
	message := map[string]any{
		"role":    "assistant",
		"content": content.String(),
	}
	if reasoning.Len() > 0 {
		message["reasoning_content"] = reasoning.String()
	}
	if len(toolOrder) > 0 {
		sortInts(toolOrder)
		calls := make([]map[string]any, 0, len(toolOrder))
		for _, idx := range toolOrder {
			calls = append(calls, toolCalls[idx])
		}
		message["tool_calls"] = calls
	}
	resp := map[string]any{
		"id":      id,
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []any{
			map[string]any{
				"index":         0,
				"message":       message,
				"finish_reason": finishReason,
			},
		},
	}
	if usage != nil {
		resp["usage"] = NormalizeUsage(usage)
	}
	return resp, nil
}

// mergeToolCallJSON 把 SOLO output.tool_calls（json.RawMessage，可能 null/对象/数组）
// 合并进 toolCalls（按 index）。
func mergeToolCallJSON(toolCalls map[int]map[string]any, toolOrder *[]int, raw json.RawMessage) {
	if len(raw) == 0 || string(raw) == "null" {
		return
	}
	var arr []map[string]any
	if err := json.Unmarshal(raw, &arr); err != nil {
		var one map[string]any
		if json.Unmarshal(raw, &one) != nil {
			return
		}
		arr = []map[string]any{one}
	}
	for _, call := range arr {
		if call == nil {
			continue
		}
		idx := 0
		if v, ok := call["index"].(float64); ok {
			idx = int(v)
		}
		merged, seen := toolCalls[idx]
		if !seen {
			merged = map[string]any{"index": idx}
			toolCalls[idx] = merged
			*toolOrder = append(*toolOrder, idx)
		}
		mergeToolCallDelta(merged, call)
	}
}

// mergeToolCallDelta 把流式 tool_call 片段合并到累计对象：
// id/type/function.name 直覆盖，function.arguments 拼接。
// 上游 SOLO 用 `function_call` 字段（实测），OpenAI 标准用 `function`；两者都兼容。
func mergeToolCallDelta(merged, delta map[string]any) {
	if v, ok := delta["id"].(string); ok && v != "" {
		merged["id"] = v
	}
	if v, ok := delta["type"].(string); ok && v != "" {
		merged["type"] = v
	}
	df, _ := delta["function"].(map[string]any)
	if df == nil {
		df, _ = delta["function_call"].(map[string]any) // SOLO 专属字段名
	}
	if df == nil {
		return
	}
	// 清理 SOLO 专属字段,只保留标准 OpenAI function 结构(name/arguments)
	delete(df, "namespace")
	delete(df, "partial_arguments")
	mf, _ := merged["function"].(map[string]any)
	if mf == nil {
		mf = map[string]any{}
		merged["function"] = mf
	}
	if v, ok := df["name"].(string); ok && v != "" {
		mf["name"] = v
	}
	if v, ok := df["arguments"].(string); ok && v != "" {
		if prev, _ := mf["arguments"].(string); prev != "" {
			mf["arguments"] = prev + v
		} else {
			mf["arguments"] = v
		}
	}
}

// sortInts 升序排序（避免引 sort 包只为三行）。
func sortInts(a []int) {
	for i := 0; i < len(a)-1; i++ {
		for j := i + 1; j < len(a); j++ {
			if a[j] < a[i] {
				a[i], a[j] = a[j], a[i]
			}
		}
	}
}

// Stream 流式转换：SOLO SSE → OpenAI SSE chunk，每 chunk flush，保证至少一个 [DONE]。
// 调用方必须先设置过 status 200；本函数自设 SSE headers。
func Stream(w http.ResponseWriter, r io.Reader) error {
	return streamOpts(w, r, "", nil, nil, nil, nil)
}

// StreamWithError 同 Stream，额外在遇到上游 event:error 时回调 onErr（非 nil），
// 供调用方冷却账号/记录日志；错误信息同时注入 SSE 事件流。
func StreamWithError(w http.ResponseWriter, r io.Reader, onErr func(*SOLOStreamError)) error {
	return streamOpts(w, r, "", onErr, nil, nil, nil)
}

// StreamWithHooks 全量钩子版本：onErr（流内业务错误）、onUsage（token_usage
// 事件）、onDelta（output 正文增量）——供调用明细存档正文与 tokens。
func StreamWithHooks(w http.ResponseWriter, r io.Reader, model string, onErr func(*SOLOStreamError), onUsage func(map[string]any), onDelta func(map[string]any)) error {
	return streamOpts(w, r, model, onErr, onUsage, onDelta, nil)
}

// StreamWithHooksRetry 同 StreamWithHooks；额外提供 retryBeforeOutput：
// 当上游 event:error 到达且尚未向 w 写出任何 chunk 时，若 retryBeforeOutput(se)
// 返回 true，则不写终态帧、直接返回 se（TerminalWritten=false），供调用方换号重试；
// 否则与 StreamWithHooks 一样写终态帧并返回 nil。一旦已经写出过 chunk（如 output），
// 不再调用 retryBeforeOutput，保持原有终态行为。
func StreamWithHooksRetry(w http.ResponseWriter, r io.Reader, model string, onErr func(*SOLOStreamError), onUsage func(map[string]any), onDelta func(map[string]any), retryBeforeOutput func(*SOLOStreamError) bool) error {
	return streamOpts(w, r, model, onErr, onUsage, onDelta, retryBeforeOutput)
}

// streamOpts Stream 的可选参数版本。
func streamOpts(w http.ResponseWriter, r io.Reader, model string, onErr func(*SOLOStreamError), onUsage func(map[string]any), onDelta func(map[string]any), retryBeforeOutput func(*SOLOStreamError) bool) error {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	fl, _ := w.(http.Flusher)

	br := bufio.NewReaderSize(r, 64*1024)
	id := fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	var pendingUsage map[string]any
	var wroteOutput bool
	st := &sseState{}
	writeChunk := func(delta map[string]any, finish string) error {
		wroteOutput = true
		chunk := map[string]any{
			"id":      id,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []any{
				map[string]any{
					"index": 0,
					"delta": delta,
				},
			},
		}
		choice := chunk["choices"].([]any)[0].(map[string]any)
		if finish != "" {
			choice["finish_reason"] = finish
		}
		if pendingUsage != nil {
			chunk["usage"] = NormalizeUsage(pendingUsage)
			pendingUsage = nil
		}
		raw, _ := json.Marshal(chunk)
		if _, err := io.WriteString(w, "data: "+string(raw)+"\n\n"); err != nil {
			return err
		}
		if fl != nil {
			fl.Flush()
		}
		return nil
	}
	writeDONE := func() error {
		if _, err := io.WriteString(w, "data: [DONE]\n\n"); err != nil {
			return err
		}
		if fl != nil {
			fl.Flush()
		}
		return nil
	}

	for {
		line, err := br.ReadString('\n')
		if err != nil && err != io.EOF {
			return err
		}
		if ev := scanLine(st, strings.TrimRight(line, "\r\n")); ev != nil {
			switch ev.Event {
			case "output":
				delta := map[string]any{}
				if ev.Response != "" {
					delta["content"] = ev.Response
				}
				if ev.Reasoning != "" {
					delta["reasoning_content"] = ev.Reasoning
				}
				if len(ev.ToolCalls) > 0 && string(ev.ToolCalls) != "null" {
					var tc []map[string]any
					if err := json.Unmarshal(ev.ToolCalls, &tc); err == nil {
						// SOLO 上游 tool_call 条目用 `function_call` 字段 → 转成 OpenAI 的 `function`
						for _, call := range tc {
							if fc, ok := call["function_call"].(map[string]any); ok {
								call["function"] = fc
								delete(call, "function_call")
							}
							// 清理 SOLO 专属字段,只保留标准 OpenAI function 结构(name/arguments)
							if fn, ok := call["function"].(map[string]any); ok {
								delete(fn, "namespace")
								delete(fn, "partial_arguments")
							}
						}
						delta["tool_calls"] = tc
					}
				}
				if len(delta) > 0 {
					if onDelta != nil {
						onDelta(delta)
					}
					if err := writeChunk(delta, ""); err != nil {
						return err
					}
				}
			case "token_usage":
				pendingUsage = ev.Usage
				if onUsage != nil {
					onUsage(ev.Usage)
				}
			case "done":
				// done 即终态：写完终块+[DONE]立即返回，不再等上游 EOF。
				// 若继续读，下游（new-api）收到 [DONE] 断连 → r.Context() 取消 →
				// 挂着的上游读返回 context canceled → 被记成假错误「上游流中断:
				// context canceled」（2026-11-02 实测 3/56，与上游 EOF 赛跑）。
				// 事件序保证 usage 恒在 done 前（SPEC §4.6），早退不丢计费。
				if err := writeChunk(map[string]any{}, ev.FinishReason); err != nil {
					return err
				}
				if err := writeDONE(); err != nil {
					return err
				}
				return nil
			case "error":
				// 业务错误同样终态：回调 + error 事件 + [DONE] 后立即返回
				//（返回 nil 保住 onErr 设的 streamErrMsg，避免被「上游流中断」覆盖）。
				se := &SOLOStreamError{Code: ev.ErrorCode, Msg: ev.ErrorMessage}
				if onErr != nil {
					onErr(se)
				}
				if !wroteOutput && retryBeforeOutput != nil && retryBeforeOutput(se) {
					return se
				}
				msg := fmt.Sprintf("solo error code=%d msg=%s", ev.ErrorCode, ev.ErrorMessage)
				// 终态帧格式与 handler 层完全一致（方案 B）：
				//   帧1 标准 chunk（错误文本放 delta.content + finish_reason=stop）
				//       → new-api 能正常解析、客户端必定看见错误；
				//   帧2 OpenAI error 对象；
				//   末帧 [DONE]。
				// 之前这里写的是裸字符串帧 + event: error 行 → 下游 unmarshal 失败。
				// 抽成公共函数避免两处实现漂移。
				if err := WriteSSETerminal(w, fl, msg, model, fmt.Sprintf("%d", ev.ErrorCode)); err != nil {
					return err
				}
				// 标记终态已写：调用方不得再写一帧错误 + [DONE]（否则下游收到重复终态）。
				se.TerminalWritten = true
				return nil
			}
		}
		if err == io.EOF {
			break
		}
	}
	// 幂等兜底：上游无 done/error 即中断（循环仅在 EOF 到达此处）仍写 [DONE]。
	return writeDONE()
}
