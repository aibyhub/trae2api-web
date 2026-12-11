// ratelimit.go 上游限流（429 / 4011 / 4008）的时长解析与冷却策略。
//
// 背景（2026-12-11）：上游 Trae 的限流有两种形态——
//   - HTTP 429：标准软限流，可能带 Retry-After 头；
//   - HTTP 200 + body 带业务码：4011（请求频率超限）、4008（配额耗尽，日重置）。
//     （错误码表见本仓 docs/RESEARCH.md §5）
//
// 原实现对两者都只做「固定 60s 软冷却」，既没读上游给的恢复时间，
// 也把「服务端过载（5xx）」和「账号级限流（429/4011）」混成同一种策略——
// 后者需要**在恢复前不可用**，前者只需要重试。
package upstream

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// 限流冷却时长策略（可被 handler 覆盖）。
const (
	// RateLimitDefaultSec 上游未告知恢复时间时的兜底限流时长（1 分钟）。
	// 依据用户要求：4011 这类频率超限用「相对低」的量级（1 分钟）。
	RateLimitDefaultSec = 60
	// RateLimitMinSec 解析到的限流时长下限（避免上游给 0/1s 导致疯狂重试）。
	RateLimitMinSec = 5
	// RateLimitMaxSec 解析到的限流时长上限（30 分钟）。
	// 超过这个量级说明解析可能出错，退回兜底值更安全。
	RateLimitMaxSec = 30 * 60
	// QuotaExhaustedDefaultSec 配额耗尽（4008）且上游未给重置时刻时的兜底冷却。
	// 配额按日重置，默认给 1 小时（到期会再次探测，不硬封一天）。
	QuotaExhaustedDefaultSec = 3600
)

// ParseRetryAfterSec 解析 HTTP Retry-After 头：支持「秒数」与「HTTP 日期」两种格式。
// 解析不出返回 0。
func ParseRetryAfterSec(v string) int {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if n, err := strconv.Atoi(v); err == nil {
		if n < 0 {
			return 0
		}
		return n
	}
	// HTTP-date 形式（RFC 7231）
	if t, err := http.ParseTime(v); err == nil {
		d := int(time.Until(t).Seconds())
		if d < 0 {
			return 0
		}
		return d
	}
	return 0
}

// bodyRetryFields 从上游响应体里找限流/重置时长相关的字段。
//
// 覆盖常见命名（不同上游/网关用词不一）：
//
//	retry_after / retryAfter / retry_after_seconds / retryAfterSeconds / retry
//	→ 相对秒数
//	reset_at / resetAt / reset_after / resetAfter / quota_reset_at / next_reset_at
//	→ 绝对时刻（unix 秒）或相对秒数（靠数值大小区分）
func bodyRetryFields(body string) (retrySec int, resetAt int64) {
	if len(body) == 0 || len(body) > 64<<10 {
		// 只解析小报文：5xx 回显用户内容的大报文里可能偶现同名字段（假阳性）。
		return 0, 0
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return 0, 0
	}
	// 递归找（限流信息常嵌在 data/detail 等子对象里）。
	var walk func(v any, depth int)
	walk = func(v any, depth int) {
		if depth > 3 {
			return
		}
		switch t := v.(type) {
		case map[string]any:
			for k, val := range t {
				lk := strings.ToLower(strings.ReplaceAll(k, "_", ""))
				switch lk {
				case "retryafter", "retryaftersec", "retryaftersecs", "retryafterseconds", "retry":
					if n, ok := toInt(val); ok && n > 0 && retrySec == 0 {
						retrySec = int(n)
					}
				case "resetat", "resetafter", "resetaftersec", "quota resetat", "nextresetat", "quotaresetat":
					if n, ok := toInt(val); ok && n > 0 {
						// 值像 unix 时间戳（10 位）→ 绝对时刻；否则按相对秒数。
						if n > 1_000_000_000 {
							resetAt = n
						} else if retrySec == 0 {
							retrySec = int(n)
						}
					}
				}
				walk(val, depth+1)
			}
		case []any:
			for _, it := range t {
				walk(it, depth+1)
			}
		}
	}
	walk(m, 0)
	return retrySec, resetAt
}

func toInt(v any) (int64, bool) {
	switch t := v.(type) {
	case float64:
		return int64(t), true
	case int64:
		return t, true
	case int:
		return int64(t), true
	case json.Number:
		n, err := t.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64)
		return n, err == nil
	}
	return 0, false
}

// RateLimitInfo 解析结果：本次请求应等待多久、该账号应冷却多久。
type RateLimitInfo struct {
	// RetrySec 上游告知的等待秒数（0 = 未告知）。
	RetrySec int
	// ResetAtUnixSec 绝对重置时刻（unix 秒，0 = 未告知）。
	ResetAtUnixSec int64
	// CooldownSec 该账号应冷却的秒数（已含策略夹取）。
	CooldownSec int
	// QuotaExhausted 是否是配额耗尽（4008，等每日重置）。
	QuotaExhausted bool
	// RetryAfterHeader Retry-After 响应头原文（保留以便流内错误复用：
	// 流内 event:error 是 HTTP 200，限流时长只能从响应头拿）。
	RetryAfterHeader string
}

// ResolveRateLimit 解析上游的限流信息并算出账号冷却时长。
//
// 参数：
//   - status: HTTP 状态码（429 等）
//   - headerRetryAfter: Retry-After 响应头原文
//   - body: 上游响应体（可能含 4011/4008 业务码）
//   - now: 当前时间
//
// 策略（用户要求 2026-12-11）：
//   - 能解析出时间 → **按解析出的时间限流**，不到时间不能用；
//   - 解析不出     → 兜底 1 分钟（4011 频率超限用「相对低」的量级）；
//   - 4008 配额耗尽 → 等每日重置（有 reset 时刻就用它，否则 1 小时后重探）。
func ResolveRateLimit(status int, headerRetryAfter, body string, now time.Time) RateLimitInfo {
	info := RateLimitInfo{}

	// 1) 业务码优先（Trae 走 HTTP 200 + body code 的形式更常见）。
	code := extractBizCode(body)
	switch code {
	case 4008:
		info.QuotaExhausted = true
	case 4011:
		// 频率超限（下面与 429 同样处理）
	}

	// 2) 解析时长：响应头优先，其次 body 字段。
	retrySec, resetAt := bodyRetryFields(body)
	if h := ParseRetryAfterSec(headerRetryAfter); h > 0 {
		retrySec = h
	}
	info.RetrySec = retrySec
	info.ResetAtUnixSec = resetAt
	info.RetryAfterHeader = headerRetryAfter

	// 3) 算冷却时长。
	switch {
	case info.QuotaExhausted:
		// 配额耗尽：等每日重置。
		if info.ResetAtUnixSec > 0 {
			d := int(info.ResetAtUnixSec - now.Unix())
			if d < 0 {
				d = 0
			}
			info.CooldownSec = d
		} else {
			info.CooldownSec = QuotaExhaustedDefaultSec
		}
	case status == 429 || code == 4011:
		// 限流：按上游给的时长；没给就用兜底 1 分钟。
		d := info.RetrySec
		if d <= 0 {
			d = RateLimitDefaultSec
		}
		if d < RateLimitMinSec {
			d = RateLimitMinSec
		}
		if d > RateLimitMaxSec {
			d = RateLimitMaxSec
		}
		info.CooldownSec = d
	default:
		info.CooldownSec = RateLimitDefaultSec
	}
	return info
}

// RateLimitForBizCode 按**业务码**（流内 event:error 的 code）解析限流时长。
//
// 2026-12-11（review P0#3）：SOLO 的限流错误是 **HTTP 200 + event:error**，
// 走不到 handler 的 `status >= 400` 分支，所以需要这个独立入口：
// 业务码（4011/4008）+ HTTP 响应头的 Retry-After → 冷却时长。
//
//   - 4011：频率超限 → 按 Retry-After，无则兜底 1 分钟。
//   - 4008：配额耗尽 → 按 reset_at，无则 1 小时后重探。
//   - 其他码：返回零值（不是限流）。
func RateLimitForBizCode(code int64, headerRetryAfter string, now time.Time) RateLimitInfo {
	switch code {
	case 4011, 4008:
	default:
		return RateLimitInfo{}
	}
	// 构造一个最小 body 让 ResolveRateLimit 走统一的夹取/兜底逻辑。
	body := `{"code":` + strconv.FormatInt(code, 10) + `}`
	return ResolveRateLimit(0, headerRetryAfter, body, now)
}

// extractBizCode 从小报文里提取业务码（1005/4008/4011/1001…）。
// 大报文（>1KB）不提取：5xx 回显用户内容时可能偶现同名字段。
func extractBizCode(body string) int64 {
	if body == "" || len(body) > 1024 {
		return 0
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		// 非 JSON：尝试宽松匹配 `"code":4011`
		if i := strings.Index(body, `"code"`); i >= 0 {
			rest := body[i+6:]
			j := strings.Index(rest, ":")
			if j >= 0 {
				rest = rest[j+1:]
				end := 0
				for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
					end++
				}
				if end > 0 {
					if n, err := strconv.ParseInt(rest[:end], 10, 64); err == nil {
						return n
					}
				}
			}
		}
		return 0
	}
	// 顶层或一层嵌套
	if n, ok := toInt(m["code"]); ok {
		return n
	}
	for _, key := range []string{"data", "detail", "error", "body"} {
		if sub, ok := m[key].(map[string]any); ok {
			if n, ok := toInt(sub["code"]); ok {
				return n
			}
		}
	}
	return 0
}
