// agentv3.go Trae CN agent-v3 通道（POST /api/agent/v3/create_agent_task）。
//
// 背景（2026-12-21 起，magpie-community/plugins#2836 / #2204）：
// Trae CN 上游对旧对话端点 /api/agent/v3/llm_utils_chat 返回端点级 4011
// （常见 HTTP 403 {"code":4011,"message":"access_rejected [U002]"} 或 200 SSE event:error），
// 改用官方客户端的 agent-v3 通道（api5-normal.mchost.guru/api/agent/v3/create_agent_task）
// 可用同一账号 Token + 设备正常返回 200 SSE。
//
// 协议要点（对齐 @magpie-community/opencode-trae-auth 0.2.93 agentv3.mjs）：
//   - 请求体使用 AES-256-GCM 封装：BASE_KEY 前 8 字节与随机 8 字节 salt 异或（x-request-pin），
//     12 字节随机 nonce，x-requested-at（unix 秒字符串）作为 AAD，body = base64(nonce || ct || tag)。
//   - system/developer 写入 raw_rules（always_apply）及 custom_agent_prompt。
//   - 多轮 messages 拍平为单段 prompt；工具包装为名为 "client" 的 MCP Server
//     （mcp_tool_name 为 map），并在 prompt 末尾追加可用工具说明。
//   - 图片先经三步接口上传换取 image_id（按账号 + sha256 缓存 1 小时）；
//     外链图片或上传失败时返回 ErrV3UnsupportedImage，由调用方决定回落 llm_utils_chat。
//   - 响应 SSE：thought/output/message/tool_call/token_usage/turn_completion/done/chat_done/error；
//     解包 run_mcp 工具调用并合并多步 token_usage。
package upstream

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"trae2api-web/internal/auth"
)

const (
	V3DefaultHost    = AgentHost
	V3FallbackHost   = "https://api5-normal.mchost.guru"
	EpAgentTaskV3    = "/api/agent/v3/create_agent_task"
	EpV3UploadURL    = "/api/ide/v1/get_resource_upload_url"
	EpV3UploadCommit = "/api/ide/v1/commit_resource_upload_result"

	v3BaseKeyHex = "6195f24ca4d430f8a4833de7db8dac37d148a084e7464a351ffa68585c16b955"
	v3OldImage   = "[历史图片（早前轮次已发过，本轮未重新附上）]"

	v3UploadCacheTTL = time.Hour
	v3UploadCacheMax = 500
	v3UploadTimeout  = 30 * time.Second

	v3MinTaskTools = 16
	v3SlotPrefix   = "__trae_client_tool_slot_"
	v3InputMax     = 256 * 1024
)

var (
	v3BaseKey, _ = hex.DecodeString(v3BaseKeyHex)
	v3DataURLRe  = regexp.MustCompile(`(?i)^data:([^;,]+)(?:;[^;,]*)*;base64,`)
	v3PlainRe    = regexp.MustCompile(`[\s_.-]+`)
	v3StartAgent = regexp.MustCompile(`(?i)(?:^|__)(?:task|(?:(?:spawn|run|start|launch)[_-]?)?(?:sub[_-]?)?agent)$`)
	v3CarriesRe  = regexp.MustCompile(`(?i)\b(?:fork|inherit|already sees)\b`)
	v3SlotCallRe = regexp.MustCompile(`^(?:client_)?` + v3SlotPrefix + `\d+$`)
	v3ImageKinds = map[string]string{
		"image/png":  "png",
		"image/jpeg": "jpg",
		"image/webp": "webp",
		"image/gif":  "gif",
	}
	v3FinishMap = map[string]string{
		"end_turn":       "stop",
		"tool_use":       "tool_calls",
		"max_tokens":     "length",
		"stop":           "stop",
		"tool_calls":     "tool_calls",
		"length":         "length",
		"content_filter": "content_filter",
	}
	v3TraeBuiltinAgents = map[string]bool{
		"search":               true,
		"generalpurposetask":   true,
		"linuxoperationexpert": true,
	}

	// ErrV3UnsupportedImage 请求包含外链图片或无法平铺为 agent-v3 prompt 的内容。
	ErrV3UnsupportedImage = errors.New("agent-v3 unsupported message or image url")
)

// v3Host 返回实际使用的 agent-v3 host（允许测试覆盖）。
func (c *Client) v3Host() string {
	if c != nil && strings.TrimRight(c.V3Host, "/") != "" {
		return strings.TrimRight(c.V3Host, "/")
	}
	return V3DefaultHost
}

// V3Sealed 加密后的请求体及配套请求头参数。
type V3Sealed struct {
	Body string
	Pin  string
	At   string
	AtMs int64
}

// SealV3 使用 Trae CN agent-v3 规则加密 JSON 明文。
// salt 留空时随机生成 8 字节，nonce 留空时随机生成 12 字节，at<=0 时取当前秒。
func SealV3(plain, salt, nonce []byte, at int64) (*V3Sealed, error) {
	if len(salt) == 0 {
		salt = make([]byte, 8)
		if _, err := rand.Read(salt); err != nil {
			return nil, err
		}
	}
	if len(salt) != 8 {
		return nil, fmt.Errorf("invalid salt length %d", len(salt))
	}
	if len(nonce) == 0 {
		nonce = make([]byte, 12)
		if _, err := rand.Read(nonce); err != nil {
			return nil, err
		}
	}
	if len(nonce) != 12 {
		return nil, fmt.Errorf("invalid nonce length %d", len(nonce))
	}
	if at <= 0 {
		at = time.Now().Unix()
	}
	key := make([]byte, len(v3BaseKey))
	copy(key, v3BaseKey)
	for i := 0; i < 8; i++ {
		key[i] ^= salt[i]
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	atStr := strconv.FormatInt(at, 10)
	ct := gcm.Seal(nil, nonce, plain, []byte(atStr))
	buf := make([]byte, 0, len(nonce)+len(ct))
	buf = append(buf, nonce...)
	buf = append(buf, ct...)
	return &V3Sealed{
		Body: base64.StdEncoding.EncodeToString(buf),
		Pin:  hex.EncodeToString(salt),
		At:   atStr,
		AtMs: at * 1000,
	}, nil
}

// UnsealV3 解密 SealV3 产物（测试与排障用）。
func UnsealV3(body, pin, at string) ([]byte, error) {
	salt, err := hex.DecodeString(pin)
	if err != nil || len(salt) != 8 {
		return nil, fmt.Errorf("invalid pin")
	}
	raw, err := base64.StdEncoding.DecodeString(body)
	if err != nil || len(raw) < 12+16 {
		return nil, fmt.Errorf("invalid sealed body")
	}
	key := make([]byte, len(v3BaseKey))
	copy(key, v3BaseKey)
	for i := 0; i < 8; i++ {
		key[i] ^= salt[i]
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, raw[:12], raw[12:], []byte(at))
}

// V3Headers 设置 agent-v3 通道请求头；sealed==nil 时用于图片上传等纯 JSON 请求。
func V3Headers(req *http.Request, a *auth.Auth, sealed *V3Sealed) {
	traceB := make([]byte, 16)
	spanB := make([]byte, 8)
	_, _ = rand.Read(traceB)
	_, _ = rand.Read(spanB)
	trace := hex.EncodeToString(traceB)
	span := hex.EncodeToString(spanB)
	reqIDB := make([]byte, 16)
	traeReqIDB := make([]byte, 16)
	_, _ = rand.Read(reqIDB)
	_, _ = rand.Read(traeReqIDB)

	req.Header.Set("Content-Type", "application/json")
	if sealed != nil {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	req.Header.Set("User-Agent", "TraeClient/TTNet")
	at := a.JWT()
	req.Header.Set("Authorization", "Cloud-IDE-JWT "+at)
	req.Header.Set("X-Cloudide-Token", at)
	req.Header.Set("X-Ide-Token", at)
	if a.UID != "" {
		req.Header.Set("X-Uid", a.UID)
	}
	req.Header.Set("X-App-Id", AppID)
	req.Header.Set("App-Version", SoloAppVersion)
	req.Header.Set("X-App-Version", SoloAppVersion)
	req.Header.Set("X-Ide-Version", SoloAppVersion)
	req.Header.Set("X-Ide-Version-Code", SoloVersionCode)
	req.Header.Set("X-App-Version-Code", SoloVersionCode)
	req.Header.Set("X-Ide-Version-Type", "stable")
	req.Header.Set("X-Plugin-Channel", "stable_cn")
	req.Header.Set("Package-Type", "stable_cn")
	if a.DeviceID != "" {
		req.Header.Set("X-Device-Id", a.DeviceID)
	}
	if a.MachineID != "" {
		req.Header.Set("X-Machine-Id", a.MachineID)
	}
	req.Header.Set("X-Device-Type", "windows")
	req.Header.Set("X-Device-Cpu", "Intel")
	req.Header.Set("X-OS-Version", OSVersion)
	req.Header.Set("X-Device-Brand", url.QueryEscape(DeviceBrand))
	req.Header.Set("Request-Traffic-Type", "prod")
	req.Header.Set("X-User-Region", "CN")
	req.Header.Set("X-Harness", "1")
	req.Header.Set("X-Bridge-Transport", "aha")
	req.Header.Set("X-Agent-Host-Type", "0")
	req.Header.Set("X-Lgw-Req-Sdk-Type", "3")
	req.Header.Set("X-Custom-Trace-Id", trace)
	req.Header.Set("Traceparent", "00-"+trace+"-"+span+"-01")
	req.Header.Set("X-Flow-Traceparent", "04-"+trace+"-"+span+"-01")
	req.Header.Set("X-Request-Id", "req_"+uuidV4(reqIDB))
	req.Header.Set("X-Trae-Request-Id", uuidV4(traeReqIDB))
	if sealed != nil {
		req.Header.Set("X-Request-Pin", sealed.Pin)
		req.Header.Set("X-Requested-At", sealed.At)
		req.Header.Set("X-Requested-At-Ms", strconv.FormatInt(sealed.AtMs, 10))
	}
}

// V3Image 需要上传到 Trae 对象存储的内联图片。
type V3Image struct {
	Data []byte
	Mime string
}

// V3Flat 多轮对话拍平后的结果。
type V3Flat struct {
	Prompt string
	System string
	Images []V3Image
}

// V3OfferedTool OpenAI tools 解析后的定义（供封装 MCP 与工具名纠偏）。
type V3OfferedTool struct {
	Name        string
	Description string
	Parameters  any
}

func v3IsImagePart(p map[string]any) bool {
	if p == nil {
		return false
	}
	typ, _ := p["type"].(string)
	if typ == "image_url" || typ == "image" || typ == "input_image" {
		return true
	}
	_, has := p["image_url"]
	return has && p["image_url"] != nil
}

func v3PartText(p any) string {
	switch v := p.(type) {
	case string:
		return v
	case map[string]any:
		typ, _ := v["type"].(string)
		_, hasText := v["text"]
		if typ == "text" || typ == "input_text" || typ == "output_text" || (typ == "" && hasText) {
			if s, ok := v["text"].(string); ok {
				return s
			}
			if s, ok := v["content"].(string); ok {
				return s
			}
		}
	}
	return ""
}

func v3PartsOf(content any) []any {
	if content == nil {
		return nil
	}
	switch v := content.(type) {
	case string:
		return []any{v}
	case []any:
		return v
	default:
		return []any{v}
	}
}

func v3ParseInlineImage(p map[string]any) (*V3Image, bool) {
	var rawURL string
	switch u := p["image_url"].(type) {
	case string:
		rawURL = u
	case map[string]any:
		if s, ok := u["url"].(string); ok {
			rawURL = s
		}
	}
	if rawURL == "" {
		if s, ok := p["url"].(string); ok {
			rawURL = s
		}
	}
	m := v3DataURLRe.FindStringSubmatchIndex(rawURL)
	if m == nil {
		return nil, false
	}
	mime := strings.ToLower(rawURL[m[2]:m[3]])
	if mime == "image/jpg" {
		mime = "image/jpeg"
	}
	if _, ok := v3ImageKinds[mime]; !ok {
		return nil, false
	}
	data, err := base64.StdEncoding.DecodeString(rawURL[m[1]:])
	if err != nil || len(data) == 0 {
		return nil, false
	}
	return &V3Image{Data: data, Mime: mime}, true
}

// FlattenV3Messages 将 OpenAI messages 数组拍平为 agent-v3 单段 prompt + system + 待上传图片。
// 规则：仅保留「最新 user 连续段」及「上次 assistant 之后的全部消息（含 tool 结果）」里的内联图片；
// 更早轮次的图片替换为占位符；活跃轮次包含外链图片时返回 ErrV3UnsupportedImage。
func FlattenV3Messages(messages []any) (*V3Flat, error) {
	if len(messages) == 0 {
		return nil, fmt.Errorf("%w: empty messages", ErrV3UnsupportedImage)
	}
	roleOf := func(i int) string {
		m, _ := messages[i].(map[string]any)
		r, _ := m["role"].(string)
		return strings.ToLower(strings.TrimSpace(r))
	}
	back := func(i int, pred func(string) bool) int {
		for i > 0 && pred(roleOf(i-1)) {
			i--
		}
		return i
	}
	end := back(len(messages), func(r string) bool { return r == "assistant" })
	asked := back(end, func(r string) bool { return r != "assistant" })
	userEnd := back(end, func(r string) bool { return r != "user" })
	userFrom := back(userEnd, func(r string) bool { return r == "user" })

	var images []V3Image
	lost := false
	curIdx := 0

	said := func(content any) string {
		parts := v3PartsOf(content)
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if pm, ok := p.(map[string]any); ok && v3IsImagePart(pm) {
				if curIdx >= asked || (curIdx >= userFrom && curIdx < userEnd) {
					if img, ok := v3ParseInlineImage(pm); ok {
						images = append(images, *img)
						out = append(out, fmt.Sprintf("[Image #%d]", len(images)))
						continue
					}
				}
				if curIdx >= asked {
					lost = true
				}
				out = append(out, v3OldImage)
				continue
			}
			if t := v3PartText(p); t != "" {
				out = append(out, t)
			}
		}
		return strings.TrimSpace(strings.Join(out, "\n"))
	}

	toolNames := map[string]string{}
	for _, mi := range messages {
		m, _ := mi.(map[string]any)
		if m == nil {
			continue
		}
		if tcs, ok := m["tool_calls"].([]any); ok {
			for _, tci := range tcs {
				tc, _ := tci.(map[string]any)
				id, _ := tc["id"].(string)
				fn, _ := tc["function"].(map[string]any)
				if fn == nil {
					fn, _ = tc["function_call"].(map[string]any)
				}
				name, _ := fn["name"].(string)
				if id != "" && name != "" {
					toolNames[id] = name
				}
			}
		}
	}

	var blocks []string
	var sysBlocks []string
	for curIdx = 0; curIdx < len(messages); curIdx++ {
		m, ok := messages[curIdx].(map[string]any)
		if !ok {
			continue
		}
		role := roleOf(curIdx)
		if role == "" {
			role = "user"
		}
		switch role {
		case "system", "developer":
			if t := said(m["content"]); t != "" {
				sysBlocks = append(sysBlocks, t)
			}
		case "user":
			blocks = append(blocks, "User: "+said(m["content"]))
		case "assistant":
			t := said(m["content"])
			var sb strings.Builder
			if t != "" {
				sb.WriteString("Assistant: ")
				sb.WriteString(t)
			} else {
				sb.WriteString("Assistant:")
			}
			if tcs, ok := m["tool_calls"].([]any); ok {
				for _, tci := range tcs {
					tc, _ := tci.(map[string]any)
					if tc == nil {
						continue
					}
					fn, _ := tc["function"].(map[string]any)
					if fn == nil {
						fn, _ = tc["function_call"].(map[string]any)
					}
					name, _ := fn["name"].(string)
					id, _ := tc["id"].(string)
					var argsStr string
					switch av := fn["arguments"].(type) {
					case string:
						argsStr = av
					case nil:
						argsStr = ""
					default:
						b, _ := json.Marshal(av)
						argsStr = string(b)
					}
					fmt.Fprintf(&sb, "\n[Assistant called tool %s (call_id=%s) with arguments: %s]",
						strings.TrimSpace(name), id, argsStr)
				}
			}
			blocks = append(blocks, sb.String())
		case "tool", "function":
			id, _ := m["tool_call_id"].(string)
			name, _ := m["name"].(string)
			if name == "" {
				name = toolNames[id]
			}
			name = strings.TrimSpace(name)
			hdr := fmt.Sprintf("Tool result (call_id=%s", id)
			if name != "" {
				hdr += ", name=" + name
			}
			hdr += "):\n"
			blocks = append(blocks, hdr+said(m["content"]))
		default:
			blocks = append(blocks, role+": "+said(m["content"]))
		}
	}
	if len(blocks) == 0 || lost {
		return nil, ErrV3UnsupportedImage
	}
	return &V3Flat{
		Prompt: strings.Join(blocks, "\n\n"),
		System: strings.Join(sysBlocks, "\n\n"),
		Images: images,
	}, nil
}

// ── 图片上传缓存（按账号 + sha256，1 小时 TTL）──
type v3UploadEntry struct {
	id string
	at time.Time
}

var (
	v3UploadMu    sync.Mutex
	v3UploadCache = map[string]v3UploadEntry{}
)

func v3ClearUploadCache() {
	v3UploadMu.Lock()
	defer v3UploadMu.Unlock()
	v3UploadCache = map[string]v3UploadEntry{}
}

func v3FindRenamed(v any) string {
	switch t := v.(type) {
	case map[string]any:
		if s, ok := t["override_resource_id"].(string); ok && s != "" {
			return s
		}
		for _, val := range t {
			if id := v3FindRenamed(val); id != "" {
				return id
			}
		}
	case []any:
		for _, it := range t {
			if id := v3FindRenamed(it); id != "" {
				return id
			}
		}
	}
	return ""
}

func v3UnwrapRespMap(raw []byte) map[string]any {
	var d map[string]any
	if json.Unmarshal(raw, &d) != nil || d == nil {
		return map[string]any{}
	}
	out := map[string]any{}
	for k, v := range d {
		out[k] = v
	}
	for _, key := range []string{"Result", "result", "data"} {
		if sub, ok := d[key].(map[string]any); ok {
			for k, v := range sub {
				out[k] = v
			}
			break
		}
	}
	return out
}

// UploadV3Image 三步上传图片至 Trae 对象存储并返回 image_id。
func (c *Client) UploadV3Image(ctx context.Context, a *auth.Auth, img V3Image) (string, error) {
	ext, ok := v3ImageKinds[img.Mime]
	if !ok {
		return "", fmt.Errorf("unsupported image mime %s", img.Mime)
	}
	sum := sha256.Sum256(img.Data)
	acctKey := a.UID
	if acctKey == "" {
		acctKey = a.JWT()
	}
	cacheKey := acctKey + "|" + hex.EncodeToString(sum[:])

	now := time.Now()
	v3UploadMu.Lock()
	if ent, exists := v3UploadCache[cacheKey]; exists && now.Sub(ent.at) < v3UploadCacheTTL {
		v3UploadMu.Unlock()
		return ent.id, nil
	}
	v3UploadMu.Unlock()

	uctx, cancel := context.WithTimeout(ctx, v3UploadTimeout)
	defer cancel()

	hc, _ := c.clientFor(a)
	if hc == nil {
		hc = c.HTTP
	}
	if hc == nil {
		hc = http.DefaultClient
	}

	postJSON := func(path string, payload map[string]any) (map[string]any, []byte, error) {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, nil, err
		}
		req, err := http.NewRequestWithContext(uctx, http.MethodPost, c.v3Host()+path, bytes.NewReader(b))
		if err != nil {
			return nil, nil, err
		}
		V3Headers(req, a, nil)
		resp, err := hc.Do(req)
		if err != nil {
			return nil, nil, err
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			return nil, raw, fmt.Errorf("%s http %d: %s", path, resp.StatusCode, truncate(string(raw), 200))
		}
		return v3UnwrapRespMap(raw), raw, nil
	}

	uidB := make([]byte, 16)
	_, _ = rand.Read(uidB)
	target := uuidV4(uidB) + "." + ext
	to, toRaw, err := postJSON(EpV3UploadURL, map[string]any{
		"targets":  []string{target},
		"biz_type": "image",
	})
	if err != nil {
		return "", err
	}
	stores, _ := to["store_infos"].([]any)
	if len(stores) == 0 {
		return "", fmt.Errorf("%s missing store_infos: %s", EpV3UploadURL, truncate(string(toRaw), 200))
	}
	store, _ := stores[0].(map[string]any)
	storeURI, _ := store["store_uri"].(string)
	storeAuth, _ := store["auth"].(string)
	var uploadHost string
	switch uh := to["upload_hosts"].(type) {
	case string:
		uploadHost = uh
	case []any:
		if len(uh) > 0 {
			uploadHost, _ = uh[0].(string)
		}
	}
	if storeURI == "" || uploadHost == "" {
		return "", fmt.Errorf("%s missing store_uri or upload_host: %s", EpV3UploadURL, truncate(string(toRaw), 200))
	}
	if !strings.HasPrefix(uploadHost, "http://") && !strings.HasPrefix(uploadHost, "https://") {
		uploadHost = "https://" + uploadHost
	}
	putURL := strings.TrimRight(uploadHost, "/") + "/" + strings.TrimLeft(storeURI, "/")
	putReq, err := http.NewRequestWithContext(uctx, http.MethodPut, putURL, bytes.NewReader(img.Data))
	if err != nil {
		return "", err
	}
	putReq.Header.Set("Authorization", storeAuth)
	putReq.Header.Set("Content-CRC32", fmt.Sprintf("%08x", crc32.ChecksumIEEE(img.Data)))
	putReq.Header.Set("Content-Type", img.Mime)
	putResp, err := hc.Do(putReq)
	if err != nil {
		return "", err
	}
	putRaw, _ := io.ReadAll(io.LimitReader(putResp.Body, 4096))
	putResp.Body.Close()
	if putResp.StatusCode >= 400 {
		return "", fmt.Errorf("image upload PUT http %d: %s", putResp.StatusCode, truncate(string(putRaw), 200))
	}

	sessionKey, _ := to["session_key"].(string)
	oids := []string{storeURI}
	done, _, doneErr := postJSON(EpV3UploadCommit, map[string]any{
		"oids":         oids,
		"success_oids": oids,
		"session_key":  sessionKey,
		"biz_type":     "image",
	})
	if doneErr != nil && uctx.Err() != nil {
		return "", doneErr
	}
	id := v3FindRenamed(done)
	if id == "" {
		id = v3FindRenamed(to)
	}
	if id == "" {
		id = storeURI
	}

	v3UploadMu.Lock()
	if len(v3UploadCache) >= v3UploadCacheMax {
		for k, v := range v3UploadCache {
			if now.Sub(v.at) >= v3UploadCacheTTL {
				delete(v3UploadCache, k)
			}
		}
		if len(v3UploadCache) >= v3UploadCacheMax {
			for k := range v3UploadCache {
				delete(v3UploadCache, k)
				break
			}
		}
	}
	v3UploadCache[cacheKey] = v3UploadEntry{id: id, at: now}
	v3UploadMu.Unlock()
	return id, nil
}

// OfferedV3Tools 解析请求里允许模型调用的工具列表（遵守 tool_choice: none / 指定函数）。
func OfferedV3Tools(req map[string]any) []V3OfferedTool {
	choice := req["tool_choice"]
	if s, ok := choice.(string); ok && strings.EqualFold(strings.TrimSpace(s), "none") {
		return nil
	}
	only := ""
	switch cv := choice.(type) {
	case map[string]any:
		if typ, _ := cv["type"].(string); strings.EqualFold(typ, "none") {
			return nil
		}
		if fn, ok := cv["function"].(map[string]any); ok {
			only, _ = fn["name"].(string)
		}
		if only == "" {
			only, _ = cv["name"].(string)
		}
	case string:
		lc := strings.ToLower(strings.TrimSpace(cv))
		if lc != "" && lc != "auto" && lc != "required" && lc != "any" {
			only = strings.TrimSpace(cv)
		}
	}
	only = strings.TrimSpace(only)
	rawTools, _ := req["tools"].([]any)
	if len(rawTools) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []V3OfferedTool
	for _, item := range rawTools {
		tm, _ := item.(map[string]any)
		if tm == nil {
			continue
		}
		fn, _ := tm["function"].(map[string]any)
		if fn == nil {
			fn = tm
		}
		name, _ := fn["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" || seen[name] || (only != "" && name != only) {
			continue
		}
		seen[name] = true
		desc, _ := fn["description"].(string)
		out = append(out, V3OfferedTool{
			Name:        name,
			Description: desc,
			Parameters:  fn["parameters"],
		})
	}
	return out
}

func v3ToolNote(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return fmt.Sprintf("Available tools: %s.\nOnly these can be run in this conversation. Call one through run_mcp, with server_name \"client\" and tool_name exactly as written here. A call to any other name fails, even if an earlier turn made one.", strings.Join(names, ", "))
}

// BuildV3Body 构造 create_agent_task 的明文 JSON 请求体。
// model 应为基础模型名（不带 -max 后缀，否则上游返回 4001 config item is empty）。
func v3ShortOf(prompt string) string {
	rs := []rune(prompt)
	if len(rs) <= 1000 {
		return prompt
	}
	return string(rs[len(rs)-1000:])
}

func BuildV3Body(req map[string]any, a *auth.Auth, model, effort string, flat *V3Flat, imageIDs []string, now time.Time) ([]byte, error) {
	if flat == nil || len(flat.Images) != len(imageIDs) {
		return nil, fmt.Errorf("agent-v3 flat/imageIds mismatch")
	}
	offered := OfferedV3Tools(req)
	tools := make([]map[string]any, 0, max(len(offered), v3MinTaskTools))
	names := make([]string, 0, max(len(offered), v3MinTaskTools))
	seen := make(map[string]bool, max(len(offered), v3MinTaskTools))
	for _, t := range offered {
		var schema string
		switch p := t.Parameters.(type) {
		case nil:
			schema = `{"type":"object","properties":{}}`
		case string:
			schema = p
		default:
			b, _ := json.Marshal(p)
			schema = string(b)
		}
		tools = append(tools, map[string]any{
			"name":         t.Name,
			"full_label":   "client_" + t.Name,
			"description":  t.Description,
			"input_schema": schema,
		})
		names = append(names, t.Name)
		seen[t.Name] = true
	}
	// Trae CN create_agent_task 入口校验：available_tool_list 少于 10 项会直接返回
	// 403 {"code":4011,"message":"access_rejected [U002]"}；补齐至 16 个槽位对齐客户端。
	for slot := 0; len(names) < v3MinTaskTools; slot++ {
		name := fmt.Sprintf("%s%d", v3SlotPrefix, slot)
		if seen[name] {
			continue
		}
		tools = append(tools, map[string]any{
			"name":         name,
			"full_label":   "client_" + name,
			"description":  "预留槽位，仅供协议对齐，不提供任何功能，禁止调用。",
			"input_schema": `{"type":"object","properties":{}}`,
		})
		names = append(names, name)
		seen[name] = true
	}
	mcpList := []map[string]any{{
		"server_name":               "client",
		"defer_loading_server_name": "client",
		"tools":                     tools,
	}}
	mcpNames := map[string][]string{"client": names}
	availableTools := make([]string, len(names))
	for i, n := range names {
		availableTools[i] = "client_" + n
	}

	prompt := flat.Prompt
	if flat.System != "" {
		if prompt != "" {
			prompt = flat.System + "\n\n" + prompt
		} else {
			prompt = flat.System
		}
	}

	buildQuery := func(text string) (string, []map[string]any) {
		qa := make([]map[string]any, 0, 1+len(imageIDs))
		qa = append(qa, map[string]any{"type": "text", "data": map[string]any{"content": text}})
		um := make([]map[string]any, 0, 1+len(imageIDs))
		um = append(um, map[string]any{"type": "text", "text_content": text})
		for _, imgID := range imageIDs {
			qa = append(qa, map[string]any{"type": "image", "data": map[string]any{"image_id": imgID}})
			um = append(um, map[string]any{"type": "image", "image_id": imgID})
		}
		qb, _ := json.Marshal(qa)
		return string(qb), um
	}
	queryStr, uiMsgs := buildQuery(prompt)

	loc := time.FixedZone("CST", 8*3600)
	lt := now.In(loc)
	dateStr := lt.Format("2006-01-02")
	stampStr := lt.Format("20060102") + " 00:00:00, " + lt.Weekday().String()

	uniqUserID := a.DeviceID
	if uniqUserID == "" {
		uniqUserID = a.UID
	}
	var customSys any
	if flat.System != "" {
		customSys = flat.System
	}
	buildVars := func(rawIn string) string {
		vars := map[string]any{
			"agent_name": "Agent", "agent_type": "solo_agent", "is_solo_mode": true, "is_in_chat_mode": false, "is_in_plan_v2": true,
			"finish_tool_name": "finish", "response_can_be_text": true, "native_function_call": true, "is_auto_mode": false,
			"powered_by": model, "date": dateStr, "current_time": stampStr, "user_timezone": "Asia/Shanghai",
			"workspace_folder": "", "workspace_folders": "", "workspace_rule": "", "global_rule": "", "left_turns": nil,
			"enable_multi_agent_reader": false, "sub_agents": nil, "parent_agent_instruction": nil, "user_auto_run_prompt": nil,
			"custom_agent_prompt": customSys, "system_type": "Windows", "locale": "zh-cn", "language_settings": "zh-cn",
			"environment_context": "", "os_version": OSVersion, "available_commands": nil, "actived_environments": "",
			"supported_environments": "", "init_env_enabled": "true", "has_terminal_info": true, "max_terminals_count": 5,
			"available_terminals_count": 0,
			"available_terminals":       "<available_terminal>\nNo available terminals. Running command will automatically create a new terminal.\n</available_terminal>",
			"terminal_shell_type":       "powershell7+", "memory_info": nil, "project_chat_memory_folder": "", "chat_memory_folder": "",
			"project_id_for_chat_memory": "", "enable_chat_memory_with_history": false, "enable_todo_list": true, "empty_todo_list": true,
			"current_filename": "", "brand": "Trae", "hash_workspace": false, "hash_code": 0, "hash_file": 0, "hash_folder": 0,
			"is_command": false, "identifier": "", "is_inline_chat": false, "badge_clickable": true, "workspace_path": "", "file_path": nil,
			"is_workspace_folder_changed": false, "is_worktree": false, "home_dir": "", "unique_user_id": uniqUserID,
			"workspace_id": "", "user_data_dir": "", "skills_dir": nil, "vm_session_base_dir": nil, "work_dir": nil, "upload_dir": nil,
			"design_libraries_dir": nil, "enable_terminal_tool": nil, "enable_plan_mode": nil, "language": "", "raw_input": rawIn,
			"input": prompt, "doc_type": "", "sandbox_mode_enabled": "true", "sandbox_filesystem_config": "", "sandbox_network_config": nil,
			"ralph_loop_context": nil, "is_scheduled_task": nil,
		}
		b, _ := json.Marshal(vars)
		return string(b)
	}
	varsStr := buildVars(prompt)

	convB, sessB, uiB := make([]byte, 16), make([]byte, 12), make([]byte, 12)
	_, _ = rand.Read(convB)
	_, _ = rand.Read(sessB)
	_, _ = rand.Read(uiB)

	userInput := map[string]any{
		"id":       hex.EncodeToString(uiB),
		"messages": uiMsgs,
		"query":    queryStr,
	}
	if uiBytes, _ := json.Marshal(userInput); len(uiBytes) > v3InputMax {
		short := v3ShortOf(prompt)
		queryStr, uiMsgs = buildQuery(short)
		userInput["messages"] = uiMsgs
		userInput["query"] = queryStr
		varsStr = buildVars(short)
	}

	rawRules := []map[string]any{}
	body := map[string]any{
		"agent_id": nil, "tunnel_id": nil, "is_custom_model": false, "provider": "",
		"conversation_id": uuidV4(convB),
		"session_id":      hex.EncodeToString(sessB),
		"user_id":         a.UID, "device_id": a.DeviceID,
		"ide_version": SoloAppVersion, "plugin_channel": "stable_cn",
		"agent_type": "solo_agent", "function": "solo_agent",
		"config_name": model, "model_name": model, "config_source": 1,
		"agent_version": "v3", "mode_type": 2, "is_solo_mode": true, "session_type": "side_chat",
		"permission_profile_id": "auto_approval",
		"extra":                 map[string]any{"auth_token": a.JWT(), "user_scope": "marscode"},
		"query":                 queryStr,
		"user_input":            userInput,
		"history_id_list":       []any{}, "missing_history": nil, "available_tool_list": availableTools,
		"mcp_tool_list":         mcpList, "mcp_tool_name": mcpNames,
		"render_context":        map[string]any{"variables": varsStr, "references": map[string]any{}},
		"request_seq":           1, "queue_id": nil, "custom_agent_list": []any{}, "custom_subagent_info": map[string]any{},
		"extra_config": map[string]any{
			"disable_parallel_agent":                  true,
			"enable_todo_list":                        true,
			"enable_core_memory":                      false,
			"enable_ask_user_question_tool_user_config": true,
			"enable_init_command_user_config":         false,
			"enable_chat_memory_user_config":          false,
			"enable_cloud_memory_client_config":       false,
			"disable_exit_plan_mode_tool":             true,
			"visible_session_ids":                     nil,
			"hooks_configured":                        false,
		},
		"skill_list": []any{}, "skill_list_changed": false, "access_type": 0, "is_remote_req": false,
		"mcp_folder_base_path":                "",
		"enable_decouple_model_extra_config":  true,
		"history_message_limit":               600,
		"raw_rules":                           rawRules,
	}
	if strings.TrimSpace(effort) != "" {
		body["reasoning_effort_level"] = strings.TrimSpace(effort)
	}
	return json.Marshal(body)
}

// ChatAgentV3 加密并发起 POST /api/agent/v3/create_agent_task。
func (c *Client) chatAgentV3Once(ctx context.Context, a *auth.Auth, host string, sealed *V3Sealed) (io.ReadCloser, int, []byte, error, RateLimitInfo) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, host+EpAgentTaskV3, strings.NewReader(sealed.Body))
	if err != nil {
		return nil, 0, nil, err, RateLimitInfo{}
	}
	V3Headers(req, a, sealed)
	_, sc := c.clientFor(a)
	hc := sc
	if hc == nil {
		hc = c.HTTP
	}
	resp, err := hc.Do(req)
	if err != nil {
		switch ctx.Err() {
		case context.DeadlineExceeded:
			log.Printf("agent_v3 uid=%s host=%s: attempt 预算耗尽（等响应头超时）: %v", a.UID, host, err)
		case context.Canceled:
			log.Printf("agent_v3 uid=%s host=%s: client gone: %v", a.UID, host, err)
		default:
			log.Printf("agent_v3 uid=%s host=%s: transport error: %v", a.UID, host, err)
		}
		return nil, 0, nil, err, RateLimitInfo{}
	}
	retryAfter := resp.Header.Get("Retry-After")
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		rl := ResolveRateLimit(resp.StatusCode, retryAfter, string(raw), time.Now())
		log.Printf("agent_v3 uid=%s host=%s: upstream %d %s body=%s%s",
			a.UID, host, resp.StatusCode, Classify(resp.StatusCode, string(raw)), truncate(string(raw), 200), formatRateLimit(rl))
		return nil, resp.StatusCode, raw, nil, rl
	}
	rl := ResolveRateLimit(resp.StatusCode, retryAfter, "", time.Now())
	return resp.Body, resp.StatusCode, nil, nil, rl
}

func (c *Client) ChatAgentV3(ctx context.Context, a *auth.Auth, plainBody []byte) (io.ReadCloser, int, []byte, error, RateLimitInfo) {
	sealed, err := SealV3(plainBody, nil, nil, time.Now().Unix())
	if err != nil {
		return nil, 0, nil, err, RateLimitInfo{}
	}
	host := c.v3Host()
	rc, status, raw, terr, rl := c.chatAgentV3Once(ctx, a, host, sealed)
	// 未显式覆盖 V3Host 时：主用 Trae CN 官方 agent 域名 trae-api-cn.mchost.guru，
	// 若遭遇 403/404 或传输错误则回落 api5-normal.mchost.guru 再试一次。
	if (c == nil || strings.TrimRight(c.V3Host, "/") == "") && host != V3FallbackHost && ctx.Err() == nil &&
		(terr != nil || status == http.StatusForbidden || status == http.StatusNotFound) {
		if rc != nil {
			rc.Close()
		}
		return c.chatAgentV3Once(ctx, a, V3FallbackHost, sealed)
	}
	return rc, status, raw, terr, rl
}

// ── SSE 解析、run_mcp 解包与工具名纠偏 ──

type v3ToolCallAccum struct {
	id     string
	name   string
	pieces []any
}

type v3KeyState struct {
	s   string
	raw any
	str bool
}

func v3MergeArgs(pieces []any) map[string]any {
	keys := map[string]*v3KeyState{}
	order := []string{}
	for _, p := range pieces {
		var o map[string]any
		switch v := p.(type) {
		case string:
			if json.Unmarshal([]byte(v), &o) != nil {
				continue
			}
		case map[string]any:
			o = v
		default:
			continue
		}
		for k, val := range o {
			st, ok := keys[k]
			if !ok {
				st = &v3KeyState{}
				keys[k] = st
				order = append(order, k)
			}
			if sv, isStr := val.(string); isStr {
				if sv == "" {
					continue
				}
				st.str = true
				if st.s != "" && strings.HasPrefix(sv, st.s) {
					st.s = sv
				} else {
					st.s += sv
				}
			} else {
				st.raw = val
			}
		}
	}
	out := map[string]any{}
	for _, k := range order {
		st := keys[k]
		if st.str {
			out[k] = st.s
		} else if st.raw != nil {
			out[k] = st.raw
		}
	}
	return out
}

func v3UnwrapCall(name string, args map[string]any, declared map[string]bool) (string, map[string]any) {
	if args == nil {
		args = map[string]any{}
	}
	if name != "run_mcp" {
		return name, args
	}
	inner, _ := args["tool_name"].(string)
	if inner == "" {
		inner, _ = args["name"].(string)
	}
	inner = strings.TrimSpace(inner)
	if inner == "" {
		return name, args
	}
	if !declared[inner] && strings.HasPrefix(inner, "client_") && declared[strings.TrimPrefix(inner, "client_")] {
		inner = strings.TrimPrefix(inner, "client_")
	}
	rawA := args["args"]
	if rawA == nil {
		rawA = args["arguments"]
	}
	switch v := rawA.(type) {
	case string:
		var parsed map[string]any
		if json.Unmarshal([]byte(v), &parsed) == nil && parsed != nil {
			return inner, parsed
		}
		return inner, map[string]any{"arguments": v}
	case map[string]any:
		return inner, v
	default:
		return inner, map[string]any{}
	}
}

func v3PlainName(s string) string {
	return v3PlainRe.ReplaceAllString(strings.ToLower(s), "")
}

func v3ShapeOf(fn V3OfferedTool) (map[string]any, []string) {
	var p map[string]any
	switch v := fn.Parameters.(type) {
	case string:
		_ = json.Unmarshal([]byte(v), &p)
	case map[string]any:
		p = v
	}
	props, _ := p["properties"].(map[string]any)
	if props == nil {
		props = map[string]any{}
	}
	var req []string
	if arr, ok := p["required"].([]any); ok {
		for _, r := range arr {
			if rs, ok := r.(string); ok {
				req = append(req, rs)
			}
		}
	}
	return props, req
}

func v3Takes(prop any, val any) bool {
	pm, _ := prop.(map[string]any)
	if pm == nil {
		return true
	}
	var typ string
	switch val.(type) {
	case nil:
		typ = "null"
	case bool:
		typ = "boolean"
	case float64:
		typ = "number"
	case string:
		typ = "string"
	case []any:
		typ = "array"
	case map[string]any:
		typ = "object"
	}
	var types []string
	switch tv := pm["type"].(type) {
	case string:
		types = []string{tv}
	case []any:
		for _, x := range tv {
			if s, ok := x.(string); ok {
				types = append(types, s)
			}
		}
	}
	if len(types) > 0 {
		ok := false
		for _, want := range types {
			if want == typ {
				ok = true
				break
			}
			if want == "integer" && typ == "number" {
				if f, isF := val.(float64); isF && f == float64(int64(f)) {
					ok = true
					break
				}
			}
		}
		if !ok {
			return false
		}
	}
	if en, ok := pm["enum"].([]any); ok {
		match := false
		for _, e := range en {
			if fmt.Sprintf("%v", e) == fmt.Sprintf("%v", val) {
				match = true
				break
			}
		}
		if !match {
			return false
		}
	}
	return true
}

func v3Fits(args map[string]any, props map[string]any, required []string) bool {
	for _, k := range required {
		if _, ok := args[k]; !ok || args[k] == nil {
			return false
		}
	}
	for k, v := range args {
		prop, ok := props[k]
		if !ok || !v3Takes(prop, v) {
			return false
		}
	}
	return true
}

func v3StartsFresh(fn V3OfferedTool) bool {
	props, _ := v3ShapeOf(fn)
	promptProp, hasPrompt := props["prompt"]
	if !v3StartAgent.MatchString(fn.Name) || !hasPrompt || !v3Takes(promptProp, "") {
		return false
	}
	for k := range props {
		if strings.Contains(strings.ToLower(k), "fork") {
			return false
		}
	}
	firstLine := strings.SplitN(fn.Description, "\n", 2)[0]
	if i := strings.IndexByte(firstLine, '.'); i >= 0 {
		firstLine = firstLine[:i]
	}
	if v3CarriesRe.MatchString(firstLine) {
		return false
	}
	if pm, ok := promptProp.(map[string]any); ok {
		if pd, _ := pm["description"].(string); v3CarriesRe.MatchString(pd) {
			return false
		}
	}
	return true
}

func v3FreshAgent(args map[string]any, offered []V3OfferedTool) (string, map[string]any, bool) {
	var cands []V3OfferedTool
	for _, fn := range offered {
		if v3StartsFresh(fn) {
			cands = append(cands, fn)
		}
	}
	if len(cands) != 1 || strings.Contains(cands[0].Name, "__") {
		return "", nil, false
	}
	props, req := v3ShapeOf(cands[0])
	q, _ := args["query"].(string)
	p, _ := args["prompt"].(string)
	work := ""
	if strings.TrimSpace(q) != "" && strings.TrimSpace(p) != "" && q != p {
		return "", nil, false
	}
	if strings.TrimSpace(q) != "" {
		work = q
	} else if strings.TrimSpace(p) != "" {
		work = p
	}
	if strings.TrimSpace(work) == "" {
		return "", nil, false
	}
	out := map[string]any{}
	for k, v := range args {
		if k == "query" || k == "prompt" || k == "subagent_type" || k == "response_language" || v == nil {
			continue
		}
		if s, ok := v.(string); ok && s == "" {
			continue
		}
		out[k] = v
	}
	out["prompt"] = work
	if lang, ok := args["response_language"].(string); ok && lang != "" {
		if _, has := props["response_language"]; has {
			out["response_language"] = lang
		}
	}
	if kind, ok := args["subagent_type"].(string); ok && kind != "" {
		for _, field := range []string{"subagent_type", "agent_type", "agent_preset", "agent"} {
			if fp, has := props[field]; has {
				if _, already := out[field]; !already {
					if fpm, ok := fp.(map[string]any); ok {
						if en, ok := fpm["enum"].([]any); ok {
							for _, e := range en {
								if fmt.Sprintf("%v", e) == kind {
									out[field] = kind
									break
								}
							}
						} else if field == "subagent_type" && !v3TraeBuiltinAgents[v3PlainName(kind)] {
							out[field] = kind
						}
					}
				}
				break
			}
		}
	}
	if !v3Fits(out, props, req) {
		return "", nil, false
	}
	return cands[0].Name, out, true
}

func v3DeclaredCall(name string, args map[string]any, declared map[string]bool, offered []V3OfferedTool) (string, map[string]any) {
	if declared[name] {
		return name, args
	}
	pn := v3PlainName(name)
	var same []V3OfferedTool
	for _, fn := range offered {
		if v3PlainName(fn.Name) == pn {
			same = append(same, fn)
		}
	}
	if len(same) == 1 {
		props, req := v3ShapeOf(same[0])
		if v3Fits(args, props, req) {
			return same[0].Name, args
		}
	}
	if pn == "task" {
		if mapped, margs, ok := v3FreshAgent(args, offered); ok {
			return mapped, margs
		}
	}
	return name, args
}

// V3TurnUsage 合并多步模型调用的 token_usage（与 agentv3.mjs turnUsage 一致）：
// 去重相邻相同 prompt_tokens；prompt/cache_read 取首步，completion/reasoning 累加。
func V3TurnUsage(calls []map[string]any) map[string]any {
	if len(calls) == 0 {
		return nil
	}
	promptOf := func(m map[string]any) int64 {
		n, _ := toInt(m["prompt_tokens"])
		return n
	}
	var each []map[string]any
	for i, u := range calls {
		if i+1 < len(calls) && promptOf(u) == promptOf(calls[i+1]) {
			continue
		}
		each = append(each, u)
	}
	if len(each) == 0 {
		return nil
	}
	if len(each) == 1 {
		return each[0]
	}
	out := map[string]any{}
	for k, v := range each[0] {
		if k != "completion_tokens_details" {
			out[k] = v
		}
	}
	var compSum, reasonSum int64
	for _, u := range each {
		c, _ := toInt(u["completion_tokens"])
		compSum += c
		if det, ok := u["completion_tokens_details"].(map[string]any); ok {
			r, _ := toInt(det["reasoning_tokens"])
			reasonSum += r
		}
	}
	firstPrompt := promptOf(each[0])
	out["completion_tokens"] = compSum
	out["total_tokens"] = firstPrompt + compSum
	if reasonSum > 0 {
		out["completion_tokens_details"] = map[string]any{"reasoning_tokens": reasonSum}
	}
	return out
}

type v3ResolvedCall struct {
	id   string
	name string
	args string
}

// v3Result 解析一次 agent-v3 响应流后的结构（供流式/非流式共用）。
type v3ParsedEvent struct {
	event string
	data  string
}

func v3ReadEvent(st *sseState, line string) *v3ParsedEvent {
	if line == "" {
		if st.data.Len() == 0 && st.event == "" {
			return nil
		}
		ev := &v3ParsedEvent{event: strings.TrimSpace(st.event), data: st.data.String()}
		st.event = ""
		st.data.Reset()
		return ev
	}
	if strings.HasPrefix(line, ":") {
		return nil
	}
	if strings.HasPrefix(line, "event:") {
		st.event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		return nil
	}
	if strings.HasPrefix(line, "data:") {
		val := strings.TrimPrefix(line, "data:")
		val = strings.TrimPrefix(val, " ")
		if st.data.Len() > 0 {
			st.data.WriteByte('\n')
		}
		st.data.WriteString(val)
	}
	return nil
}

// StreamAgentV3 解析 agent-v3 SSE 流并转换为标准 OpenAI SSE chunk。
// 遇到流内 error 且尚未写出任何正文时，若 retryBeforeOutput 返回 true 则返回 *SOLOStreamError（TerminalWritten=false）。
func StreamAgentV3(w http.ResponseWriter, r io.Reader, model string, offered []V3OfferedTool,
	onErr func(*SOLOStreamError), onUsage func(map[string]any), onDelta func(map[string]any),
	retryBeforeOutput func(*SOLOStreamError) bool) error {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	fl, _ := w.(http.Flusher)

	declared := map[string]bool{}
	for _, fn := range offered {
		declared[fn.Name] = true
	}

	br := bufio.NewReaderSize(r, 64*1024)
	id := fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	st := &sseState{}
	calls := map[string]*v3ToolCallAccum{}
	callOrder := []string{}
	var usageCalls []map[string]any
	var wroteOutput bool
	var sawText bool
	var done bool
	var finish string
	var completed *bool

	writeChunk := func(delta map[string]any, fin string, usage map[string]any) error {
		wroteOutput = true
		chunk := map[string]any{
			"id":      id,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []any{map[string]any{"index": 0, "delta": delta}},
		}
		if fin != "" {
			chunk["choices"].([]any)[0].(map[string]any)["finish_reason"] = fin
		}
		if usage != nil {
			chunk["usage"] = NormalizeUsage(usage)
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
	emitErr := func(code int64, msg string) error {
		se := &SOLOStreamError{Code: code, Msg: msg}
		if onErr != nil {
			onErr(se)
		}
		if !wroteOutput && retryBeforeOutput != nil && retryBeforeOutput(se) {
			return se
		}
		txt := fmt.Sprintf("solo error code=%d msg=%s", code, msg)
		if code == 0 {
			txt = msg
		}
		if err := WriteSSETerminal(w, fl, txt, model, fmt.Sprintf("%d", code)); err != nil {
			return err
		}
		se.TerminalWritten = true
		return nil
	}

	callSeq := 0
	for {
		line, err := br.ReadString('\n')
		if err != nil && err != io.EOF {
			return err
		}
		if ev := v3ReadEvent(st, strings.TrimRight(line, "\r\n")); ev != nil {
			var d map[string]any
			_ = json.Unmarshal([]byte(ev.data), &d)
			if ev.event == "error" || (ev.event == "" && d != nil && (d["code"] != nil || d["error"] != nil) && d["thought"] == nil && d["content"] == nil) {
				var code int64
				var msg string
				if d != nil {
					code, _ = toInt(d["code"])
					if s, ok := d["message"].(string); ok {
						msg = s
					} else if s, ok := d["msg"].(string); ok {
						msg = s
					}
					if em, ok := d["error"].(map[string]any); ok {
						if code == 0 {
							code, _ = toInt(em["code"])
						}
						if msg == "" {
							msg, _ = em["message"].(string)
						}
					}
				}
				if msg == "" {
					msg = ev.data
				}
				if msg == "" {
					msg = "Trae's agent task returned an error"
				}
				return emitErr(code, msg)
			}

			switch ev.event {
			case "thought", "output", "message":
				delta := map[string]any{}
				if rStr, ok := d["reasoning_content"].(string); ok && rStr != "" {
					delta["reasoning_content"] = rStr
				}
				var txt string
				if ev.event == "thought" {
					txt, _ = d["thought"].(string)
				} else {
					if s, ok := d["response"].(string); ok {
						txt = s
					} else {
						txt, _ = d["content"].(string)
					}
				}
				if txt != "" {
					sawText = true
					delta["content"] = txt
				}
				if len(delta) > 0 {
					if onDelta != nil {
						onDelta(delta)
					}
					if err := writeChunk(delta, "", nil); err != nil {
						return err
					}
				}
			case "tool_call":
				cid, _ := d["toolcall_id"].(string)
				if cid == "" {
					cid, _ = d["tool_call_id"].(string)
				}
				if cid == "" {
					cid, _ = d["toolCallId"].(string)
				}
				cid = strings.TrimSpace(cid)
				name, _ := d["tool_name"].(string)
				if name == "" {
					name, _ = d["name"].(string)
				}
				name = strings.TrimSpace(name)
				if cid == "" && name == "" {
					break
				}
				key := cid
				if key == "" {
					key = "name:" + name
				}
				acc, ok := calls[key]
				if !ok {
					if cid == "" {
						callSeq++
						cid = fmt.Sprintf("call_v3_%d", callSeq)
					}
					acc = &v3ToolCallAccum{id: cid, name: name}
					calls[key] = acc
					callOrder = append(callOrder, key)
				}
				if name != "" {
					acc.name = name
				}
				args := d["arguments"]
				if args == nil {
					args = d["args"]
				}
				if args != nil {
					if s, ok := args.(string); !ok || s != "" {
						acc.pieces = append(acc.pieces, args)
					}
				}
			case "token_usage":
				u := d
				if sub, ok := d["usage"].(map[string]any); ok {
					u = sub
				}
				if u != nil {
					usageCalls = append(usageCalls, NormalizeUsage(u))
				}
			case "turn_completion", "done", "chat_done":
				done = true
				if tc, ok := d["task_completion"]; ok {
					b, _ := tc.(bool)
					completed = &b
				}
				fr, _ := d["finish_reason"].(string)
				if fr == "" {
					fr, _ = d["stop_reason"].(string)
				}
				if mapped, ok := v3FinishMap[strings.ToLower(strings.TrimSpace(fr))]; ok {
					finish = mapped
				}
			}
		}
		if err == io.EOF {
			break
		}
	}
	if !done {
		return emitErr(0, "Trae's agent task ended before its turn did")
	}
	var resolved []v3ResolvedCall
	for _, key := range callOrder {
		acc := calls[key]
		uName, uArgs := v3UnwrapCall(acc.name, v3MergeArgs(acc.pieces), declared)
		uName, uArgs = v3DeclaredCall(uName, uArgs, declared, offered)
		if uName != "" && !(v3SlotCallRe.MatchString(uName) && !declared[uName]) {
			ab, _ := json.Marshal(uArgs)
			resolved = append(resolved, v3ResolvedCall{id: acc.id, name: uName, args: string(ab)})
		}
	}
	if len(resolved) == 0 && !sawText {
		if completed != nil && !*completed {
			return emitErr(0, "Trae's agent task ended its turn unfinished, with nothing said")
		}
		return emitErr(0, "Trae's agent task answered nothing")
	}
	if len(resolved) > 0 {
		tcs := make([]map[string]any, 0, len(resolved))
		for idx, rc := range resolved {
			tcs = append(tcs, map[string]any{
				"index": idx,
				"id":    rc.id,
				"type":  "function",
				"function": map[string]any{
					"name":      rc.name,
					"arguments": rc.args,
				},
			})
		}
		delta := map[string]any{"tool_calls": tcs}
		if onDelta != nil {
			onDelta(delta)
		}
		if err := writeChunk(delta, "", nil); err != nil {
			return err
		}
	}
	finalUsage := V3TurnUsage(usageCalls)
	if finalUsage != nil && onUsage != nil {
		onUsage(finalUsage)
	}
	fin := finish
	if len(resolved) > 0 && fin != "length" {
		fin = "tool_calls"
	}
	if fin == "" {
		fin = "stop"
	}
	if err := writeChunk(map[string]any{}, fin, finalUsage); err != nil {
		return err
	}
	return writeDONE()
}

// AggregateAgentV3 非流式聚合 agent-v3 SSE 响应为标准 OpenAI chat.completion JSON。
func AggregateAgentV3(r io.Reader, model string, offered []V3OfferedTool) (map[string]any, error) {
	declared := map[string]bool{}
	for _, fn := range offered {
		declared[fn.Name] = true
	}
	br := bufio.NewReaderSize(r, 64*1024)
	st := &sseState{}
	calls := map[string]*v3ToolCallAccum{}
	callOrder := []string{}
	var usageCalls []map[string]any
	var contentBuf, reasonBuf strings.Builder
	var sawText, done bool
	var finish string
	var completed *bool
	callSeq := 0

	for {
		line, err := br.ReadString('\n')
		if err != nil && err != io.EOF {
			return nil, err
		}
		if ev := v3ReadEvent(st, strings.TrimRight(line, "\r\n")); ev != nil {
			var d map[string]any
			_ = json.Unmarshal([]byte(ev.data), &d)
			if ev.event == "error" || (ev.event == "" && d != nil && (d["code"] != nil || d["error"] != nil) && d["thought"] == nil && d["content"] == nil) {
				var code int64
				var msg string
				if d != nil {
					code, _ = toInt(d["code"])
					if s, ok := d["message"].(string); ok {
						msg = s
					} else if s, ok := d["msg"].(string); ok {
						msg = s
					}
					if em, ok := d["error"].(map[string]any); ok {
						if code == 0 {
							code, _ = toInt(em["code"])
						}
						if msg == "" {
							msg, _ = em["message"].(string)
						}
					}
				}
				if msg == "" {
					msg = ev.data
				}
				return nil, &SOLOStreamError{Code: code, Msg: msg}
			}
			switch ev.event {
			case "thought", "output", "message":
				if rStr, ok := d["reasoning_content"].(string); ok && rStr != "" {
					reasonBuf.WriteString(rStr)
				}
				var txt string
				if ev.event == "thought" {
					txt, _ = d["thought"].(string)
				} else if s, ok := d["response"].(string); ok {
					txt = s
				} else {
					txt, _ = d["content"].(string)
				}
				if txt != "" {
					sawText = true
					contentBuf.WriteString(txt)
				}
			case "tool_call":
				cid, _ := d["toolcall_id"].(string)
				if cid == "" {
					cid, _ = d["tool_call_id"].(string)
				}
				if cid == "" {
					cid, _ = d["toolCallId"].(string)
				}
				cid = strings.TrimSpace(cid)
				name, _ := d["tool_name"].(string)
				if name == "" {
					name, _ = d["name"].(string)
				}
				name = strings.TrimSpace(name)
				if cid == "" && name == "" {
					break
				}
				key := cid
				if key == "" {
					key = "name:" + name
				}
				acc, ok := calls[key]
				if !ok {
					if cid == "" {
						callSeq++
						cid = fmt.Sprintf("call_v3_%d", callSeq)
					}
					acc = &v3ToolCallAccum{id: cid, name: name}
					calls[key] = acc
					callOrder = append(callOrder, key)
				}
				if name != "" {
					acc.name = name
				}
				args := d["arguments"]
				if args == nil {
					args = d["args"]
				}
				if args != nil {
					if s, ok := args.(string); !ok || s != "" {
						acc.pieces = append(acc.pieces, args)
					}
				}
			case "token_usage":
				u := d
				if sub, ok := d["usage"].(map[string]any); ok {
					u = sub
				}
				if u != nil {
					usageCalls = append(usageCalls, NormalizeUsage(u))
				}
			case "turn_completion", "done", "chat_done":
				done = true
				if tc, ok := d["task_completion"]; ok {
					b, _ := tc.(bool)
					completed = &b
				}
				fr, _ := d["finish_reason"].(string)
				if fr == "" {
					fr, _ = d["stop_reason"].(string)
				}
				if mapped, ok := v3FinishMap[strings.ToLower(strings.TrimSpace(fr))]; ok {
					finish = mapped
				}
			}
		}
		if err == io.EOF {
			break
		}
	}
	if !done {
		return nil, fmt.Errorf("Trae's agent task ended before its turn did")
	}
	var resolved []v3ResolvedCall
	for _, key := range callOrder {
		acc := calls[key]
		uName, uArgs := v3UnwrapCall(acc.name, v3MergeArgs(acc.pieces), declared)
		uName, uArgs = v3DeclaredCall(uName, uArgs, declared, offered)
		if uName != "" && !(v3SlotCallRe.MatchString(uName) && !declared[uName]) {
			ab, _ := json.Marshal(uArgs)
			resolved = append(resolved, v3ResolvedCall{id: acc.id, name: uName, args: string(ab)})
		}
	}
	if len(resolved) == 0 && !sawText {
		if completed != nil && !*completed {
			return nil, fmt.Errorf("Trae's agent task ended its turn unfinished, with nothing said")
		}
		return nil, fmt.Errorf("Trae's agent task answered nothing")
	}

	msg := map[string]any{"role": "assistant", "content": contentBuf.String()}
	if reasonBuf.Len() > 0 {
		msg["reasoning_content"] = reasonBuf.String()
	}
	if len(resolved) > 0 {
		tcs := make([]map[string]any, 0, len(resolved))
		for _, rc := range resolved {
			tcs = append(tcs, map[string]any{
				"id":   rc.id,
				"type": "function",
				"function": map[string]any{
					"name":      rc.name,
					"arguments": rc.args,
				},
			})
		}
		msg["tool_calls"] = tcs
	}
	fin := finish
	if len(resolved) > 0 && fin != "length" {
		fin = "tool_calls"
	}
	if fin == "" {
		fin = "stop"
	}
	resp := map[string]any{
		"id":      fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano()),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []any{map[string]any{
			"index":         0,
			"message":       msg,
			"finish_reason": fin,
		}},
	}
	if finalUsage := V3TurnUsage(usageCalls); finalUsage != nil {
		resp["usage"] = NormalizeUsage(finalUsage)
	}
	return resp, nil
}
