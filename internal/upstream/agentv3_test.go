package upstream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"trae2api-web/internal/auth"
)

func TestSealUnsealV3RoundTrip(t *testing.T) {
	plain := []byte(`{"hello":"trae","n":42}`)
	salt := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	nonce := []byte{9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	sealed, err := SealV3(plain, salt, nonce, 1766560000)
	if err != nil {
		t.Fatalf("SealV3: %v", err)
	}
	if sealed.Pin != "0102030405060708" || sealed.At != "1766560000" {
		t.Fatalf("unexpected meta: %+v", sealed)
	}
	got, err := UnsealV3(sealed.Body, sealed.Pin, sealed.At)
	if err != nil {
		t.Fatalf("UnsealV3: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("got %s want %s", got, plain)
	}
	// Wrong AAD must fail authentication.
	if _, err := UnsealV3(sealed.Body, sealed.Pin, "1766560001"); err == nil {
		t.Fatal("expected GCM auth failure on wrong AAD")
	}
}

func TestFlattenV3MessagesAndImages(t *testing.T) {
	pngB64 := base64.StdEncoding.EncodeToString([]byte{0x89, 0x50, 0x4e, 0x47, 1, 2, 3})
	msgs := []any{
		map[string]any{"role": "system", "content": "sys one"},
		map[string]any{"role": "developer", "content": "dev two"},
		map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "old question"},
				map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + pngB64}},
			},
		},
		map[string]any{
			"role":    "assistant",
			"content": "checking",
			"tool_calls": []any{
				map[string]any{"id": "c1", "function": map[string]any{"name": "read_file", "arguments": `{"path":"a.go"}`}},
			},
		},
		map[string]any{"role": "tool", "tool_call_id": "c1", "content": "file body"},
		map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "see this"},
				map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + pngB64}},
			},
		},
	}
	flat, err := FlattenV3Messages(msgs)
	if err != nil {
		t.Fatalf("FlattenV3Messages: %v", err)
	}
	if flat.System != "sys one\n\ndev two" {
		t.Fatalf("system = %q", flat.System)
	}
	if len(flat.Images) != 1 {
		t.Fatalf("want 1 active image, got %d", len(flat.Images))
	}
	if !strings.Contains(flat.Prompt, v3OldImage) || !strings.Contains(flat.Prompt, "[Image #1]") {
		t.Fatalf("prompt missing image markers: %s", flat.Prompt)
	}
	if !strings.Contains(flat.Prompt, "name=read_file") {
		t.Fatalf("prompt missing tool name lookup: %s", flat.Prompt)
	}

	// External image URL in active turn must return ErrV3UnsupportedImage.
	urlMsgs := []any{
		map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "image_url", "image_url": map[string]any{"url": "https://example.com/a.png"}},
			},
		},
	}
	if _, err := FlattenV3Messages(urlMsgs); !errors.Is(err, ErrV3UnsupportedImage) {
		t.Fatalf("want ErrV3UnsupportedImage, got %v", err)
	}
}

func TestUploadV3ImageThreeStepsAndCache(t *testing.T) {
	v3ClearUploadCache()
	defer v3ClearUploadCache()
	var urlHits, putHits, commitHits int32
	imgBytes := []byte("fake-png-bytes-123")
	wantCRC := fmt.Sprintf("%08x", crc32.ChecksumIEEE(imgBytes))

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case EpV3UploadURL:
			atomic.AddInt32(&urlHits, 1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"Result":{"session_key":"sk1","upload_hosts":["%s"],"store_infos":[{"store_uri":"uri/abc.png","auth":"put-auth"}]}}`, srvURL)
		case "/uri/abc.png":
			atomic.AddInt32(&putHits, 1)
			if r.Method != http.MethodPut || r.Header.Get("Authorization") != "put-auth" || r.Header.Get("Content-CRC32") != wantCRC {
				t.Errorf("bad PUT req: method=%s auth=%s crc=%s want=%s", r.Method, r.Header.Get("Authorization"), r.Header.Get("Content-CRC32"), wantCRC)
			}
			w.WriteHeader(http.StatusOK)
		case EpV3UploadCommit:
			atomic.AddInt32(&commitHits, 1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Result":{"override_resource_id":"img_final_1"}}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	c := New()
	c.V3Host = srv.URL
	a := &auth.Auth{UID: "u-img", AccessToken: "tok"}
	id1, err := c.UploadV3Image(context.Background(), a, V3Image{Data: imgBytes, Mime: "image/png"})
	if err != nil || id1 != "img_final_1" {
		t.Fatalf("first upload id=%q err=%v", id1, err)
	}
	id2, err := c.UploadV3Image(context.Background(), a, V3Image{Data: imgBytes, Mime: "image/png"})
	if err != nil || id2 != "img_final_1" {
		t.Fatalf("cached upload id=%q err=%v", id2, err)
	}
	if urlHits != 1 || putHits != 1 || commitHits != 1 {
		t.Fatalf("expected 1/1/1 hits (cached), got %d/%d/%d", urlHits, putHits, commitHits)
	}
}

func TestStreamAndAggregateAgentV3(t *testing.T) {
	offered := []V3OfferedTool{{
		Name:        "read_file",
		Description: "Read a file",
		Parameters:  map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}, "required": []any{"path"}},
	}}
	sse := strings.Join([]string{
		`event: task_created`,
		`data: {"id":"t1"}`,
		``,
		`event: thought`,
		`data: {"reasoning_content":"hmm "}`,
		``,
		`event: output`,
		`data: {"response":"hello "}`,
		``,
		`event: output`,
		`data: {"content":"world"}`,
		``,
		`event: tool_call`,
		`data: {"toolcall_id":"tc1","tool_name":"run_mcp","args":{"tool_name":"client_read_file","args":"{\"path\":\"a"}}`,
		``,
		`event: tool_call`,
		`data: {"toolcall_id":"tc1","tool_name":"run_mcp","args":{"tool_name":"client_read_file","args":"{\"path\":\"a.go\"}"}}`,
		``,
		`event: token_usage`,
		`data: {"prompt_tokens":100,"completion_tokens":20,"total_tokens":120,"cached_tokens":40}`,
		``,
		`event: token_usage`,
		`data: {"prompt_tokens":130,"completion_tokens":30,"total_tokens":160}`,
		``,
		`event: turn_completion`,
		`data: {"finish_reason":"tool_use"}`,
		``,
		``,
	}, "\n")

	// Streaming
	rec := httptest.NewRecorder()
	if err := StreamAgentV3(rec, strings.NewReader(sse), "deepseek-v4.1-flash", offered, nil, nil, nil, nil); err != nil {
		t.Fatalf("StreamAgentV3: %v", err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"reasoning_content":"hmm "`) ||
		!strings.Contains(body, `"content":"hello "`) ||
		!strings.Contains(body, `"name":"read_file"`) ||
		!strings.Contains(body, `"finish_reason":"tool_calls"`) ||
		!strings.Contains(body, `"completion_tokens":50`) ||
		!strings.Contains(body, `"prompt_tokens":100`) ||
		!strings.Contains(body, "data: [DONE]") {
		t.Fatalf("unexpected stream output:\n%s", body)
	}

	// Non-streaming
	resp, err := AggregateAgentV3(strings.NewReader(sse), "deepseek-v4.1-flash", offered)
	if err != nil {
		t.Fatalf("AggregateAgentV3: %v", err)
	}
	ch := resp["choices"].([]any)[0].(map[string]any)
	msg := ch["message"].(map[string]any)
	if msg["content"] != "hello world" || msg["reasoning_content"] != "hmm " || ch["finish_reason"] != "tool_calls" {
		t.Fatalf("unexpected message: %+v", ch)
	}
	tcs := msg["tool_calls"].([]map[string]any)
	if len(tcs) != 1 || tcs[0]["function"].(map[string]any)["name"] != "read_file" {
		t.Fatalf("unexpected tool_calls: %+v", tcs)
	}
}

func TestV3TurnUsageDedupAndSum(t *testing.T) {
	calls := []map[string]any{
		{"prompt_tokens": int64(200), "completion_tokens": int64(10), "completion_tokens_details": map[string]any{"reasoning_tokens": int64(4)}},
		{"prompt_tokens": int64(200), "completion_tokens": int64(10), "completion_tokens_details": map[string]any{"reasoning_tokens": int64(4)}},
		{"prompt_tokens": int64(250), "completion_tokens": int64(15), "completion_tokens_details": map[string]any{"reasoning_tokens": int64(6)}},
	}
	u := V3TurnUsage(calls)
	if u["prompt_tokens"] != int64(200) || u["completion_tokens"] != int64(25) || u["total_tokens"] != int64(225) {
		t.Fatalf("unexpected turn usage: %+v", u)
	}
	det := u["completion_tokens_details"].(map[string]any)
	if det["reasoning_tokens"] != int64(10) {
		t.Fatalf("unexpected reasoning_tokens: %+v", det)
	}
}

func TestBuildV3BodyMCPMapAndRules(t *testing.T) {
	req := map[string]any{
		"model": "glm-5.3-flash",
		"tools": []any{
			map[string]any{"type": "function", "function": map[string]any{"name": "bash", "description": "run", "parameters": map[string]any{"type": "object"}}},
		},
	}
	flat := &V3Flat{Prompt: "User: hi", System: "be brief"}
	b, err := BuildV3Body(req, &auth.Auth{UID: "u1", DeviceID: "123456789012345", AccessToken: "at"}, "glm-5.3-flash", "", flat, nil, time.Unix(1766560000, 0))
	if err != nil {
		t.Fatalf("BuildV3Body: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	mcpNames, ok := m["mcp_tool_name"].(map[string]any)
	if !ok {
		t.Fatalf("mcp_tool_name must be map, got %T", m["mcp_tool_name"])
	}
	if _, has := mcpNames["client"]; !has {
		t.Fatalf("mcp_tool_name missing client key: %+v", mcpNames)
	}
	avail, ok := m["available_tool_list"].([]any)
	if !ok || len(avail) < 16 {
		t.Fatalf("available_tool_list must have >= 16 entries, got %d (%+v)", len(avail), m["available_tool_list"])
	}
	if q, _ := m["query"].(string); !strings.Contains(q, "be brief") {
		t.Fatalf("system prompt should be prepended in query: %q", q)
	}
	rules, ok := m["raw_rules"].([]any)
	if !ok || len(rules) != 0 {
		t.Fatalf("want empty raw_rules, got %+v", m["raw_rules"])
	}
}
