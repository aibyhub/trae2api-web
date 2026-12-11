// terminal.go 上游业务错误（SOLO event:error）的流内终态帧。
//
// 2026-12-11：与 server 包的 writeSSETerminal 保持同一套格式（方案 B）。
//
// 为什么是这个格式（对齐 new-api rc.49/rc.52 实测）：
// 下游 new-api 的流扫描器对每行 data: 无条件反序列化进
// dto.ChatCompletionsStreamResponse（只有 id/object/created/model/
// system_fingerprint/choices/usage，**没有 error 字段**）：
//   - 裸字符串帧 → 反序列化失败 → `json: cannot unmarshal string into Go value
//     of type dto.ChatCompletionsStreamResponse`，真实原因被二次错误掩盖；
//   - error 对象 → 能解析，但 new-api **不认它是错误**（只看 choices），
//     收到 [DONE] 就记为正常结束 → 客户端看到「空回复成功」。
//
// 所以终态发两帧：
//
//	帧1：标准 chat.completion.chunk，错误文本放 delta.content、finish_reason=stop
//	     → new-api 正常解析 + 客户端必定看见错误；
//	帧2：OpenAI error 对象；
//	末帧：[DONE]。
package upstream

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// WriteSSETerminal 写流内终态（标准 chunk + error 对象 + [DONE]）。
// fl 可为 nil（不强制 flush）。
// code 为错误码（字符串，如 "upstream_5xx"）；空串时用 "upstream_error"。
func WriteSSETerminal(w io.Writer, fl http.Flusher, msg, model, code string) error {
	chunk, _ := json.Marshal(map[string]any{
		"id":      fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano()),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []any{
			map[string]any{
				"index": 0,
				"delta": map[string]any{
					"content": "\n\n[上游错误] " + msg,
				},
				"finish_reason": "stop",
			},
		},
	})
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
	buf = append(buf, []byte("data: ")...)
	buf = append(buf, chunk...)
	buf = append(buf, '\n', '\n')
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
