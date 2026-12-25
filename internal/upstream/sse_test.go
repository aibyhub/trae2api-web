package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPrepareBodyForcesStreamAndFunction(t *testing.T) {
	out := PrepareBody([]byte(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	if m["stream"] != true {
		t.Errorf("stream=%v", m["stream"])
	}
	if m["function"] != "solo_work_lite" {
		t.Errorf("function=%v", m["function"])
	}
	if m["config_name"] != "glm-5.2" || m["model"] != "glm-5.2" {
		t.Errorf("model fields=%v / %v", m["config_name"], m["model"])
	}
	msgs := m["messages"].([]any)
	first := msgs[0].(map[string]any)
	content := first["content"].([]any)
	if content[0].(map[string]any)["type"] != "text" || content[0].(map[string]any)["text"] != "hi" {
		t.Errorf("content rewrite=%v", content)
	}
}

func TestPrepareBodyPreservesExplicitFunction(t *testing.T) {
	out := PrepareBody([]byte(`{"model":"Kuka-T","function":"solo_agent","messages":[{"role":"user","content":"hi"}]}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	if m["function"] != "solo_agent" {
		t.Fatalf("explicit function lost: %v", m["function"])
	}
	out = PrepareBody([]byte(`{"model":"glm-5.2","function":"  ","messages":[]}`))
	json.Unmarshal(out, &m)
	if m["function"] != "solo_work_lite" {
		t.Fatalf("blank function should fall back: %v", m["function"])
	}
}

// 角色归一化：developer（OpenAI 新式 system 别名，Codex/o 系客户端）→ system，
// 避免透传后上游白名单整单 400（code=4027 "developer is not one of ..."）。
func TestPrepareBodyNormalizesDeveloperRole(t *testing.T) {
	out := PrepareBody([]byte(`{"model":"glm-5.3-flashx","messages":[{"role":"developer","content":"You are a helpful agent."},{"role":"user","content":"hi"}]}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	msgs := m["messages"].([]any)
	if msgs[0].(map[string]any)["role"] != "system" {
		t.Fatalf("role=%v", msgs[0].(map[string]any)["role"])
	}
	// 全链路：developer 出现在任何位置都要归一，不只是首条
	out = PrepareBody([]byte(`{"messages":[{"role":"user","content":"x"},{"role":"developer","content":"mid"}]}`))
	json.Unmarshal(out, &m)
	msgs = m["messages"].([]any)
	if msgs[1].(map[string]any)["role"] != "system" {
		t.Fatalf("mid role=%v", msgs[1].(map[string]any)["role"])
	}
}

func TestPrepareBodyKeepsArrayContent(t *testing.T) {
	out := PrepareBody([]byte(`{"model":"glm-5.2","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	msgs := m["messages"].([]any)
	content := msgs[0].(map[string]any)["content"].([]any)
	if len(content) != 1 {
		t.Errorf("array content should pass through: %v", content)
	}
}

func TestPrepareBodyToolChoiceFunctionObject(t *testing.T) {
	out := PrepareBody([]byte(`{"model":"glm-5.2","tool_choice":{"type":"function","function":{"name":"get_weather"}},"tools":[{"type":"function","function":{"name":"get_weather"}}]}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	if m["tool_choice"] != "get_weather" {
		t.Errorf("tool_choice=%v", m["tool_choice"])
	}
	if _, ok := m["tools"]; !ok {
		t.Error("tools should be kept for function choice")
	}
}

func TestPrepareBodyToolChoiceNone(t *testing.T) {
	out := PrepareBody([]byte(`{"model":"glm-5.2","tool_choice":"none","tools":[{}],"functions":[{}]}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	if _, ok := m["tool_choice"]; ok {
		t.Error("tool_choice should be deleted")
	}
	if _, ok := m["tools"]; ok {
		t.Error("tools should be deleted")
	}
	if _, ok := m["functions"]; ok {
		t.Error("functions should be deleted")
	}
}

func TestPrepareBodyInvalidJSON(t *testing.T) {
	in := []byte(`{broken`)
	out := PrepareBody(in)
	if string(out) != string(in) {
		t.Error("invalid json should pass through unchanged")
	}
}

// 捕获的 SOLO llm_utils_chat SSE 样例（真实结构，token 无）。
const soloSSEFixture = "id:1\nevent:metadata\ndata:{\"model\":\"\",\"session_id\":\"897f0f3f-935a-4f42-a0fc-60f5140ccd02\",\"prompt_completion_id\":0}\n\n" +
	"id:2\nevent:timing_cost\ndata:{\"name\":\"llm_raw_chat_v2\",\"preprocess_timing\":71}\n\n" +
	"event:output\ndata:{\"response\":\"中国\",\"reasoning_content\":\"让我想想\",\"tool_calls\":null}\n\n" +
	"event:output\ndata:{\"response\":\"的首都是北京。\",\"reasoning_content\":\"\",\"tool_calls\":null}\n\n" +
	"event:extra_info\ndata:{\"reasoning_content\":\"让我想想\"}\n\n" +
	"event:token_usage\ndata:{\"prompt_tokens\":21,\"completion_tokens\":142,\"total_tokens\":163,\"reasoning_tokens\":135}\n\n" +
	"event:done\ndata:{\"finish_reason\":\"stop\"}\n\n"

func TestAggregateSOLO(t *testing.T) {
	resp, err := Aggregate(strings.NewReader(soloSSEFixture), "glm-5.2")
	if err != nil {
		t.Fatal(err)
	}
	if resp["object"] != "chat.completion" {
		t.Errorf("object=%v", resp["object"])
	}
	choices := resp["choices"].([]any)
	msg := choices[0].(map[string]any)["message"].(map[string]any)
	if msg["content"] != "中国的首都是北京。" {
		t.Errorf("content=%q", msg["content"])
	}
	if msg["reasoning_content"] != "让我想想" {
		t.Errorf("reasoning=%q", msg["reasoning_content"])
	}
	if choices[0].(map[string]any)["finish_reason"] != "stop" {
		t.Errorf("finish_reason=%v", choices[0].(map[string]any)["finish_reason"])
	}
	usage := resp["usage"].(map[string]any)
	if usage["total_tokens"].(float64) != 163 {
		t.Errorf("usage=%v", usage)
	}
}

func TestAggregateSOLOError(t *testing.T) {
	raw := "event:error\ndata:{\"code\":4001,\"message\":\"We're sorry, the param is invalid.\",\"extra\":null}\n\n" +
		"event:done\ndata:{\"finish_reason\":\"stop\"}\n\n"
	_, err := Aggregate(strings.NewReader(raw), "glm-5.2")
	if err == nil {
		t.Fatal("want error from event:error")
	}
}

func TestParseSOLOLine(t *testing.T) {
	ev, err := ParseSOLOLine("output", `{"response":"hi","reasoning_content":"think","tool_calls":null}`)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Response != "hi" || ev.Reasoning != "think" {
		t.Errorf("ev=%+v", ev)
	}
	if string(ev.ToolCalls) != "null" {
		t.Errorf("tool_calls=%s", ev.ToolCalls)
	}
	ev, err = ParseSOLOLine("done", `{"finish_reason":"stop"}`)
	if err != nil || ev.FinishReason != "stop" {
		t.Errorf("done: %+v %v", ev, err)
	}
}

func TestAggregateSOLOToolCalls(t *testing.T) {
	raw := "event:output\ndata:{\"response\":\"\",\"reasoning_content\":\"\",\"tool_calls\":[{\"id\":\"call_a\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{\\\"city\\\":\\\"北京\\\"}\"},\"index\":0}]}\n\n" +
		"event:done\ndata:{\"finish_reason\":\"tool_calls\"}\n\n"
	resp, err := Aggregate(strings.NewReader(raw), "glm-5.2")
	if err != nil {
		t.Fatal(err)
	}
	choice := resp["choices"].([]any)[0].(map[string]any)
	if choice["finish_reason"] != "tool_calls" {
		t.Errorf("finish_reason=%v", choice["finish_reason"])
	}
	msg := choice["message"].(map[string]any)
	calls, ok := msg["tool_calls"].([]map[string]any)
	if !ok || len(calls) != 1 {
		t.Fatalf("tool_calls=%#v", msg["tool_calls"])
	}
	if calls[0]["id"] != "call_a" {
		t.Errorf("call id=%v", calls[0]["id"])
	}
	fn := calls[0]["function"].(map[string]any)
	if fn["name"] != "get_weather" || fn["arguments"] != `{"city":"北京"}` {
		t.Errorf("fn=%v", fn)
	}
}

func TestStreamConvertsToOpenAIChunks(t *testing.T) {
	rec := httptest.NewRecorder()
	err := Stream(rec, strings.NewReader(soloSSEFixture))
	if err != nil {
		t.Fatal(err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"object":"chat.completion.chunk"`) {
		t.Errorf("missing chunk object: %q", body)
	}
	if !strings.Contains(body, `"content":"中国"`) {
		t.Errorf("missing content delta: %q", body)
	}
	if !strings.Contains(body, `"reasoning_content"`) {
		t.Errorf("missing reasoning delta: %q", body)
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Errorf("missing [DONE]: %q", body)
	}
	ct := rec.Header().Get("Content-Type")
	if !strings.Contains(ct, "text/event-stream") {
		t.Errorf("content-type=%q", ct)
	}
}

func TestStreamGuaranteesDone(t *testing.T) {
	rec := httptest.NewRecorder()
	// 上游中断（只有 output，无 done）
	err := Stream(rec, strings.NewReader("event:output\ndata:{\"response\":\"x\",\"reasoning_content\":\"\",\"tool_calls\":null}\n\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.Body.String(), "data: [DONE]") {
		t.Errorf("missing [DONE]: %q", rec.Body.String())
	}
}

// --- 回归：done/error 终态早退（2026-11-02 假错误修复） ---
//
// 下游（new-api）收到 [DONE] 即断连 → r.Context() 取消 → 上游读返回
// context canceled。done/error 之后必须立即 return，不得再等上游 EOF，
// 否则与取消赛跑，成功调用被记成「上游流中断: context canceled」。

// errAfterReader 放完 data 后恒返回 err（模拟下游断连后的取消读）。
type errAfterReader struct {
	data io.Reader
	err  error
}

func (e *errAfterReader) Read(p []byte) (int, error) {
	n, err := e.data.Read(p)
	if err != nil {
		return n, e.err
	}
	return n, nil
}

func TestStreamReturnsAtDoneBeforeContextCancel(t *testing.T) {
	rec := httptest.NewRecorder()
	r := &errAfterReader{data: strings.NewReader(soloSSEFixture), err: context.Canceled}
	if err := Stream(rec, r); err != nil {
		t.Fatalf("done 后的取消读必须被早退吞掉, got %v", err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "data: [DONE]") {
		t.Errorf("missing [DONE]: %q", body)
	}
	if !strings.Contains(body, `"finish_reason":"stop"`) {
		t.Errorf("missing final chunk: %q", body)
	}
	if !strings.Contains(body, `"total_tokens":163`) {
		t.Errorf("usage must attach to final chunk before done: %q", body)
	}
}

func TestStreamReturnsAtErrorBeforeContextCancel(t *testing.T) {
	var got *SOLOStreamError
	raw := "event:error\ndata:{\"code\":1005,\"message\":\"plan limit\"}\n\n" +
		"event:done\ndata:{\"finish_reason\":\"stop\"}\n\n"
	rec := httptest.NewRecorder()
	r := &errAfterReader{data: strings.NewReader(raw), err: context.Canceled}
	if err := StreamWithError(rec, r, func(se *SOLOStreamError) { got = se }); err != nil {
		t.Fatalf("error 终态后的取消读必须早退, got %v", err)
	}
	if got == nil || got.Code != 1005 {
		t.Fatalf("onErr not called: %+v", got)
	}
	body := rec.Body.String()
	if n := strings.Count(body, "data: [DONE]"); n != 1 {
		t.Errorf("want exactly one [DONE], got %d: %q", n, body)
	}
	// 2026-12-11（Plan B）：上游 event:error 的终态帧改成
	// 「标准 chunk（错误文本放 delta.content、finish_reason=stop）+ error 对象 + [DONE]」。
	// 所以 finish_reason:"stop" **会出现一次**（那是终态 chunk，客户端靠它看到错误）。
	//
	// 旧断言「error 后的 done 不得再写 chunk」= 断言 finish_reason 完全不出现，
	// 与 Plan B 冲突了。
	//
	// 真正要保证的语义没变：**上游 error 之后的 event:done 不得再写第二个 chunk**
	//（否则下游会收到两个 finish_reason / 两段内容）。
	if n := strings.Count(body, `"finish_reason":"stop"`); n != 1 {
		t.Errorf("error 终态 chunk 应恰好 1 个（上游随后的 done 不得再写 chunk），got %d: %q", n, body)
	}
}

func TestStreamWithHooksRetrySuppressesErrorBeforeOutput(t *testing.T) {
	raw := "event:error\ndata:{\"code\":4011,\"message\":\"rate limited\"}\n\n"
	rec := httptest.NewRecorder()
	var got *SOLOStreamError
	retryCalled := false
	err := StreamWithHooksRetry(rec, strings.NewReader(raw), "glm-5.2",
		func(se *SOLOStreamError) { got = se }, nil, nil,
		func(se *SOLOStreamError) bool {
			retryCalled = true
			return se.Code == 4011
		})
	var se *SOLOStreamError
	if !errors.As(err, &se) {
		t.Fatalf("want SOLOStreamError to allow failover, got %v", err)
	}
	if got == nil || got != se || !retryCalled {
		t.Fatalf("onErr/retry callback mismatch: got=%+v se=%+v retryCalled=%v", got, se, retryCalled)
	}
	if se.TerminalWritten {
		t.Fatal("suppressed error must not mark terminal as written")
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("no terminal frame should be written before failover, body=%q", rec.Body.String())
	}
}

func TestStreamWithHooksRetryAfterOutputKeepsTerminal(t *testing.T) {
	raw := "event:output\ndata:{\"response\":\"partial\"}\n\n" +
		"event:error\ndata:{\"code\":4011,\"message\":\"rate limited\"}\n\n"
	rec := httptest.NewRecorder()
	var got *SOLOStreamError
	retryCalled := false
	err := StreamWithHooksRetry(rec, strings.NewReader(raw), "glm-5.2",
		func(se *SOLOStreamError) { got = se }, nil, nil,
		func(se *SOLOStreamError) bool {
			retryCalled = true
			return true
		})
	if err != nil {
		t.Fatalf("after output, error should keep original nil return, got %v", err)
	}
	if retryCalled {
		t.Fatal("retry callback must not be consulted after a chunk was written")
	}
	if got == nil || !got.TerminalWritten {
		t.Fatalf("terminal frame should be written after output: %+v", got)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "partial") || !strings.Contains(body, "solo error code=4011") ||
		strings.Count(body, "data: [DONE]") != 1 {
		t.Fatalf("unexpected terminal body=%q", body)
	}
}

func TestStreamMidStreamInterruptStillErrors(t *testing.T) {
	rec := httptest.NewRecorder()
	r := &errAfterReader{
		data: strings.NewReader("event:output\ndata:{\"response\":\"x\",\"reasoning_content\":\"\",\"tool_calls\":null}\n\n"),
		err:  context.Canceled,
	}
	if err := Stream(rec, r); err == nil {
		t.Fatal("done 前的读中断必须仍返回错误（否则真故障被静默记 ok）")
	}
}

func TestPrepareBodyToolsParametersStringified(t *testing.T) {
	src := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"get_weather","description":"weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}]}`
	out := PrepareBody([]byte(src))
	var obj map[string]any
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	tools, ok := obj["tools"].([]any)
	if !ok || len(tools) == 0 {
		t.Fatalf("tools missing: %#v", obj["tools"])
	}
	tool, _ := tools[0].(map[string]any)
	fn, _ := tool["function"].(map[string]any)
	params, ok := fn["parameters"].(string)
	if !ok {
		t.Fatalf("parameters should be string, got %T", fn["parameters"])
	}
	if !strings.Contains(params, `"city"`) {
		t.Fatalf("parameters content missing: %s", params)
	}
}

func TestPrepareBodyToolsInvalidEntriesDropped(t *testing.T) {
	src := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"ok","parameters":{"type":"object"}}},{"bad":1}]}`
	out := PrepareBody([]byte(src))
	var obj map[string]any
	_ = json.Unmarshal(out, &obj)
	tools, ok := obj["tools"].([]any)
	if !ok {
		t.Fatalf("tools should exist")
	}
	if len(tools) != 1 {
		t.Fatalf("invalid entry should be dropped, got %d", len(tools))
	}
}

func TestMergeToolCallSOLOFunctionCall(t *testing.T) {
	// 模拟 SOLO 上游的 function_call 格式(流式两段: 先 name,再 arguments)
	toolCalls := map[int]map[string]any{}
	var order []int
	m1 := json.RawMessage(`[{"index":0,"id":"call_x","type":"function","function_call":{"name":"get_weather","arguments":"{\"city\":\"北京\""}}]`)
	m2 := json.RawMessage(`[{"index":0,"id":"","type":"function","function_call":{"name":"","arguments":"}"}}]`)
	mergeToolCallJSON(toolCalls, &order, m1)
	mergeToolCallJSON(toolCalls, &order, m2)
	if len(order) != 1 || order[0] != 0 {
		t.Fatalf("order=%v", order)
	}
	m := toolCalls[0]
	if m["id"] != "call_x" || m["type"] != "function" {
		t.Fatalf("id/type: %#v", m)
	}
	fn, ok := m["function"].(map[string]any)
	if !ok {
		t.Fatalf("function missing: %#v", m)
	}
	if fn["name"] != "get_weather" {
		t.Fatalf("name=%v", fn["name"])
	}
	args, _ := fn["arguments"].(string)
	if args != `{"city":"北京"}` {
		t.Fatalf("arguments=%q", args)
	}
}

func TestMergeToolCallStripsSOLOFields(t *testing.T) {
	toolCalls := map[int]map[string]any{}
	var order []int
	m := json.RawMessage(`[{"index":0,"id":"call_y","type":"function","function_call":{"name":"skill_view","arguments":"{\"name\":\"x\"}","namespace":"trae","partial_arguments":null}}]`)
	mergeToolCallJSON(toolCalls, &order, m)
	fn, _ := toolCalls[0]["function"].(map[string]any)
	if _, has := fn["namespace"]; has {
		t.Error("namespace should be stripped")
	}
	if _, has := fn["partial_arguments"]; has {
		t.Error("partial_arguments should be stripped")
	}
	if fn["name"] != "skill_view" {
		t.Errorf("name=%v", fn["name"])
	}
}

func TestPrepareBodyAssistantToolCallsToFunctionCall(t *testing.T) {
	src := `{"model":"glm-5.2","messages":[
	  {"role":"user","content":"hi"},
	  {"role":"assistant","content":null,"tool_calls":[{"id":"call_x","type":"function","function":{"name":"skill_view","arguments":"{\"name\":\"hermes-agent\"}"}}]},
	  {"role":"tool","tool_call_id":"call_x","content":"skill content"}
	],"tools":[{"type":"function","function":{"name":"skill_view"}}]}`
	out := PrepareBody([]byte(src))
	var obj map[string]any
	_ = json.Unmarshal(out, &obj)
	msgs := obj["messages"].([]any)
	assistant := msgs[1].(map[string]any)
	tcs := assistant["tool_calls"].([]any)
	tc := tcs[0].(map[string]any)
	if _, has := tc["function"]; has {
		t.Error("function should be converted to function_call")
	}
	fc, ok := tc["function_call"].(map[string]any)
	if !ok {
		t.Fatalf("function_call missing: %#v", tc)
	}
	if fc["name"] != "skill_view" {
		t.Errorf("function_call.name=%v", fc["name"])
	}
}

func TestPrepareBodyToolCallWithoutNameDropped(t *testing.T) {
	src := `{"model":"glm-5.2","messages":[
	  {"role":"user","content":"hi"},
	  {"role":"assistant","tool_calls":[{"id":"call_bad","type":"function","function":{"arguments":"{}"}}]}
	]}`
	out := PrepareBody([]byte(src))
	var obj map[string]any
	_ = json.Unmarshal(out, &obj)
	msgs := obj["messages"].([]any)
	assistant := msgs[1].(map[string]any)
	if _, has := assistant["tool_calls"]; has {
		t.Error("tool_call without name should be dropped")
	}
}
