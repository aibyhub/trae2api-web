// agentv3_fallback.go agent-v3（create_agent_task）自动回退与账号级 1 小时路由记忆。
//
// 背景（magpie-community/plugins#2836）：
// Trae CN 自 2026-12-21 起对部分账号在旧端点 /api/agent/v3/llm_utils_chat 返回
// 端点级 4011（常见 HTTP 403 {"code":4011,"message":"access_rejected [U002]"}），
// 但同一账号 Token + 设备访问 /api/agent/v3/create_agent_task 正常返回 200 SSE。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"trae2api-web/internal/auth"
	"trae2api-web/internal/upstream"
)

const agentV3HoldTTL = time.Hour

func normalizeAgentV3Mode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "off", "0", "false", "disabled":
		return "off"
	case "always", "only":
		return "always"
	default:
		return "auto"
	}
}

func (h *Handler) agentV3Enabled() bool {
	return normalizeAgentV3Mode(h.cfg.AgentV3Mode) != "off"
}

func (h *Handler) agentV3Always() bool {
	return normalizeAgentV3Mode(h.cfg.AgentV3Mode) == "always"
}

func (h *Handler) isOnV3(uid string, now time.Time) bool {
	if h.agentV3Always() {
		return true
	}
	if !h.agentV3Enabled() {
		return false
	}
	h.v3Mu.Lock()
	until := h.v3Hold[uid]
	if !until.IsZero() && now.After(until) {
		delete(h.v3Hold, uid)
		h.v3Mu.Unlock()
		return false
	}
	h.v3Mu.Unlock()
	return !until.IsZero()
}

func (h *Handler) setV3Hold(uid string, now time.Time) {
	if uid == "" || !h.agentV3Enabled() {
		return
	}
	h.v3Mu.Lock()
	if h.v3Hold == nil {
		h.v3Hold = map[string]time.Time{}
	}
	h.v3Hold[uid] = now.Add(agentV3HoldTTL)
	h.v3Mu.Unlock()
}

func (h *Handler) v3EndpointURL() string {
	host := strings.TrimRight(h.cfg.Upstream.V3Host, "/")
	if host == "" {
		host = upstream.V3DefaultHost
	}
	return host + upstream.EpAgentTaskV3
}

// is4011Refusal 判断是否为 Trae 4011 拒绝（HTTP 403/429/200 中的业务码 4011）。
func is4011Refusal(status int, body string) bool {
	return upstream.BizCode(body) == 4011 || (status == http.StatusForbidden && strings.Contains(strings.ToLower(body), "access_rejected"))
}

// v3ModelName create_agent_task 不接受作为思考档位后缀的 -max（报 4001 config item is empty），
// 但若模型本身名带 -max（如 qwen3.8-max，菜单中不存在去掉 -max 后的基础名），必须保留原名。
func v3ModelName(configName string) string {
	if !strings.HasSuffix(configName, "-max") {
		return configName
	}
	base := strings.TrimSuffix(configName, "-max")
	for _, mi := range cachedModelInfos() {
		if mi.ID == base {
			return base
		}
	}
	return configName
}

type v3AttemptOutcome struct {
	// handled 表示 agent-v3 已给出最终响应（成功或已写入终态错误），调用方应直接 return。
	handled bool
	// skipped 表示请求无法走 agent-v3（例如包含外链图片或上传失败），不应清除 v3Hold。
	skipped bool
	// requestRefused 表示 agent-v3 拒绝了本次请求本身（如 4001 模型不支持），
	// 而非账号 4011/配额/会话错误；调用方应透传此错误而不是被 4011 掩盖。
	requestRefused bool
	status         int
	body           []byte
	err            error
	firstByteMs    int64
	streamErrMsg   string
	soloErr        *upstream.SOLOStreamError
	canceled       bool
	idleKilled     bool
	budgetHit      bool
	usage          map[string]any
	content        string
	reasoning      string
	respJSON       map[string]any
}

func isV3TaskRequestRefusal(status int, body string) bool {
	code := upstream.BizCode(body)
	if code == 0 || code == 4011 || code == 4008 || code == 1005 {
		return false
	}
	kind := upstream.Classify(status, body)
	if kind == upstream.ErrSessionDead || kind == upstream.ErrSoftRate || kind == upstream.ErrQuotaExhausted || kind == upstream.ErrServer {
		return false
	}
	return status >= 400 && status < 500
}

// attemptAgentV3 使用 create_agent_task 通道发起一次请求（含图片上传与 SSE 转换/聚合）。
func (h *Handler) attemptAgentV3(
	ctx context.Context,
	r *http.Request,
	acct *auth.Auth,
	rawBody []byte,
	configName string,
	stream bool,
	sw *heartbeatWriter,
	w http.ResponseWriter,
	retryBeforeOutput func(*upstream.SOLOStreamError) bool,
) v3AttemptOutcome {
	var out v3AttemptOutcome
	var reqMap map[string]any
	if err := json.Unmarshal(rawBody, &reqMap); err != nil {
		out.skipped = true
		out.err = err
		return out
	}
	msgs, _ := reqMap["messages"].([]any)
	flat, err := upstream.FlattenV3Messages(msgs)
	if err != nil {
		out.skipped = true
		out.err = err
		log.Printf("agent_v3 uid=%s: 跳过 create_agent_task（%v）", acct.UID, err)
		return out
	}
	imageIDs := make([]string, 0, len(flat.Images))
	for _, img := range flat.Images {
		imgID, uerr := h.cfg.Upstream.UploadV3Image(ctx, acct, img)
		if uerr != nil {
			out.skipped = true
			out.err = uerr
			log.Printf("agent_v3 uid=%s: 图片上传失败，回落 llm_utils_chat: %v", acct.UID, uerr)
			return out
		}
		imageIDs = append(imageIDs, imgID)
	}
	effort, _ := reqMap["reasoning_effort_level"].(string)
	if effort == "" {
		effort, _ = reqMap["reasoning_effort"].(string)
	}
	model := v3ModelName(configName)
	plainBody, err := upstream.BuildV3Body(reqMap, acct, model, effort, flat, imageIDs, time.Now())
	if err != nil {
		out.skipped = true
		out.err = err
		return out
	}
	offered := upstream.OfferedV3Tools(reqMap)

	start := time.Now()
	rc, status, respBody, terr, _ := h.cfg.Upstream.ChatAgentV3(ctx, acct, plainBody)
	out.firstByteMs = time.Since(start).Milliseconds()
	if terr != nil {
		out.err = terr
		if clientGone(r) {
			out.canceled = true
		}
		return out
	}
	if status >= 400 {
		out.status = status
		out.body = respBody
		out.err = &upstream.Error{Kind: upstream.Classify(status, string(respBody)), Status: status, Msg: string(respBody)}
		if isV3TaskRequestRefusal(status, string(respBody)) {
			out.requestRefused = true
		}
		return out
	}

	var idleW *idleWatchReader
	if h.cfg.StreamIdleTimeout > 0 {
		idleW = newIdleWatchReader(rc, h.cfg.StreamIdleTimeout)
		rc = idleW
	}

	if stream {
		var contentBuf, reasonBuf strings.Builder
		var streamErrMsg string
		var soloErr *upstream.SOLOStreamError
		streamErr := upstream.StreamAgentV3(sw, rc, configName, offered,
			func(se *upstream.SOLOStreamError) {
				soloErr = se
				streamErrMsg = fmt.Sprintf("code=%d %s", se.Code, se.Msg)
				if se.Code != 0 && se.Kind() != upstream.ErrNone {
					h.handleStreamError(acct.UID, se, "")
				}
			},
			func(m map[string]any) { out.usage = m },
			func(delta map[string]any) {
				if c, ok := delta["content"].(string); ok {
					contentBuf.WriteString(c)
				}
				if r, ok := delta["reasoning_content"].(string); ok {
					reasonBuf.WriteString(r)
				}
			},
			retryBeforeOutput,
		)
		rc.Close()
		out.content = contentBuf.String()
		out.reasoning = reasonBuf.String()
		out.soloErr = soloErr
		out.streamErrMsg = streamErrMsg
		if streamErr != nil {
			var retryErr *upstream.SOLOStreamError
			if errors.As(streamErr, &retryErr) && !retryErr.TerminalWritten {
				out.err = retryErr
				return out
			}
			if clientGone(r) {
				out.canceled = true
				out.err = streamErr
				out.handled = true
				return out
			}
			if idleW != nil && idleW.Killed() {
				out.idleKilled = true
			} else if ctx.Err() == context.DeadlineExceeded {
				out.budgetHit = true
			}
			out.err = streamErr
		}
		out.handled = true
		return out
	}

	resp, err := upstream.AggregateAgentV3(rc, configName, offered)
	rc.Close()
	if err != nil {
		out.err = err
		if clientGone(r) {
			out.canceled = true
			return out
		}
		if idleW != nil && idleW.Killed() {
			out.idleKilled = true
		}
		var se *upstream.SOLOStreamError
		if errors.As(err, &se) {
			out.soloErr = se
		}
		return out
	}
	out.respJSON = resp
	if u, ok := resp["usage"].(map[string]any); ok {
		out.usage = u
	}
	if choices, ok := resp["choices"].([]any); ok && len(choices) > 0 {
		if ch, ok := choices[0].(map[string]any); ok {
			if msg, ok := ch["message"].(map[string]any); ok {
				if c, ok := msg["content"].(string); ok {
					out.content = c
				}
				if rs, ok := msg["reasoning_content"].(string); ok {
					out.reasoning = rs
				}
			}
		}
	}
	out.handled = true
	return out
}
