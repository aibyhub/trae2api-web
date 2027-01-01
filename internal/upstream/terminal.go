// terminal.go 上游/流内错误的 standard SSE 终态帧。
//
// 当 SSE 响应头（200 text/event-stream）已提交后发生错误时，写入标准 SSE error 事件
// 与 [DONE] 结束流，不再把错误文本伪装成正常 assistant chunk（delta.content +
// finish_reason=stop），避免污染下游对话历史或被误判为正常回复：
//
//	event: error
//	data: {"error":{"message":"...","type":"api_error","code":"..."}}
//
//	data: [DONE]
package upstream

import (
	"encoding/json"
	"io"
	"net/http"
)

// WriteSSETerminal 写标准 SSE 错误终态（event: error + OpenAI error 对象 + [DONE]）。
// fl 可为 nil（不强制 flush）。
// code 为错误码（字符串，如 "upstream_5xx"）；空串时用 "upstream_error"。
func WriteSSETerminal(w io.Writer, fl http.Flusher, msg, model, code string) error {
	_ = model
	if code == "" {
		code = "upstream_error"
	}
	payload, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "api_error",
			"code":    code,
		},
	})
	var buf []byte
	buf = append(buf, []byte("event: error\n")...)
	buf = append(buf, []byte("data: ")...)
	buf = append(buf, payload...)
	buf = append(buf, '\n', '\n')
	buf = append(buf, []byte("data: [DONE]\n\n")...)
	if _, err := w.Write(buf); err != nil {
		return err
	}
	if fl != nil {
		fl.Flush()
	}
	return nil
}
