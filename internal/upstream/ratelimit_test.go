// ratelimit_test.go 限流时长解析的单元测试（2026-12-11）。
//
// 用户要求：能解析出限流时间就按时间限流（不到时间不能用），
// 解析不出用兜底值；4011 频率超限用相对低的量级（1 分钟）；
// 4008 配额耗尽等每日重置。
package upstream

import (
	"net/http"
	"testing"
	"time"
)

func TestParseRetryAfterSec(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"", 0},
		{"30", 30},
		{"  120  ", 120},
		{"0", 0},
		{"-5", 0},
		{"not-a-number", 0},
	}
	for _, c := range cases {
		if got := ParseRetryAfterSec(c.in); got != c.want {
			t.Errorf("ParseRetryAfterSec(%q)=%d want %d", c.in, got, c.want)
		}
	}
	// HTTP-date 形式（未来时刻 → 正数）
	future := time.Now().Add(90 * time.Second).UTC().Format(http.TimeFormat)
	if got := ParseRetryAfterSec(future); got < 60 || got > 120 {
		t.Errorf("ParseRetryAfterSec(http-date future)=%d want ~90", got)
	}
	// 过去的日期 → 0
	past := time.Now().Add(-90 * time.Second).UTC().Format(http.TimeFormat)
	if got := ParseRetryAfterSec(past); got != 0 {
		t.Errorf("ParseRetryAfterSec(http-date past)=%d want 0", got)
	}
}

func TestResolveRateLimitFromHeader(t *testing.T) {
	now := time.Now()
	// Retry-After: 45 → 冷却 45s
	info := ResolveRateLimit(429, "45", "", now)
	if info.RetrySec != 45 {
		t.Errorf("RetrySec=%d want 45", info.RetrySec)
	}
	if info.CooldownSec != 45 {
		t.Errorf("CooldownSec=%d want 45", info.CooldownSec)
	}
}

func TestResolveRateLimitFromBody(t *testing.T) {
	now := time.Now()
	// body 里的 retry_after
	info := ResolveRateLimit(429, "", `{"error":{"retry_after":90}}`, now)
	if info.CooldownSec != 90 {
		t.Errorf("CooldownSec=%d want 90 (from body retry_after)", info.CooldownSec)
	}
	// 嵌套一层
	info = ResolveRateLimit(429, "", `{"data":{"retry_after_seconds":120}}`, now)
	if info.CooldownSec != 120 {
		t.Errorf("CooldownSec=%d want 120 (nested retry_after_seconds)", info.CooldownSec)
	}
}

func TestResolveRateLimitFallbackWhenUnknown(t *testing.T) {
	now := time.Now()
	// 解析不出 → 兜底 1 分钟（用户要求：4011 用相对低的量级）
	info := ResolveRateLimit(429, "", `{"error":"rate limited"}`, now)
	if info.CooldownSec != RateLimitDefaultSec {
		t.Errorf("CooldownSec=%d want default %d", info.CooldownSec, RateLimitDefaultSec)
	}
	if RateLimitDefaultSec != 60 {
		t.Errorf("RateLimitDefaultSec=%d want 60 (1 minute)", RateLimitDefaultSec)
	}
}

func TestResolveRateLimitClamped(t *testing.T) {
	now := time.Now()
	// 下限：上游给 1s → 夹到 5s
	info := ResolveRateLimit(429, "1", "", now)
	if info.CooldownSec < RateLimitMinSec {
		t.Errorf("CooldownSec=%d must be >= %d", info.CooldownSec, RateLimitMinSec)
	}
	// 上限：上游给 99999s → 夹到 30min
	info = ResolveRateLimit(429, "99999", "", now)
	if info.CooldownSec > RateLimitMaxSec {
		t.Errorf("CooldownSec=%d must be <= %d", info.CooldownSec, RateLimitMaxSec)
	}
}

func TestResolveRateLimitQuotaExhausted(t *testing.T) {
	now := time.Now()
	// 4008 配额耗尽 → 等每日重置
	info := ResolveRateLimit(200, "", `{"code":4008,"message":"quota exhausted"}`, now)
	if !info.QuotaExhausted {
		t.Fatal("4008 must be detected as quota exhausted")
	}
	if info.CooldownSec != QuotaExhaustedDefaultSec {
		t.Errorf("CooldownSec=%d want %d", info.CooldownSec, QuotaExhaustedDefaultSec)
	}
	// 给了绝对重置时刻 → 按时刻算
	resetAt := now.Add(2 * time.Hour).Unix()
	info = ResolveRateLimit(200, "", `{"code":4008,"reset_at":`+itoa(resetAt)+`}`, now)
	if info.ResetAtUnixSec != resetAt {
		t.Errorf("ResetAtUnixSec=%d want %d", info.ResetAtUnixSec, resetAt)
	}
	if info.CooldownSec < 7000 || info.CooldownSec > 7200 {
		t.Errorf("CooldownSec=%d want ~7200", info.CooldownSec)
	}
}

func TestResolveRateLimitBizCode4011(t *testing.T) {
	now := time.Now()
	// 4011 频率超限（HTTP 200 + body code）
	info := ResolveRateLimit(200, "", `{"code":4011,"message":"请求频率超限"}`, now)
	if info.CooldownSec != RateLimitDefaultSec {
		t.Errorf("CooldownSec=%d want %d", info.CooldownSec, RateLimitDefaultSec)
	}
	// 4011 + Retry-After → 按解析值
	info = ResolveRateLimit(200, "75", `{"code":4011}`, now)
	if info.CooldownSec != 75 {
		t.Errorf("CooldownSec=%d want 75", info.CooldownSec)
	}
}

func TestBizCodeExtraction(t *testing.T) {
	cases := []struct {
		body string
		want int64
	}{
		{`{"code":1005,"message":"plan"}`, 1005},
		{`{"code":4008}`, 4008},
		{`{"code":4011}`, 4011},
		{`{"data":{"code":1001}}`, 1001},
		{`{"error":{"code":429}}`, 429},
		{`garbage`, 0},
		{``, 0},
	}
	for _, c := range cases {
		if got := BizCode(c.body); got != c.want {
			t.Errorf("BizCode(%q)=%d want %d", c.body, got, c.want)
		}
	}
	// 大报文不提取（5xx 回显用户内容时可能偶现同名字段）
	big := `{"code":4011,"padding":"` + string(make([]byte, 2000)) + `"}`
	if got := BizCode(big); got != 0 {
		t.Errorf("BizCode(large body)=%d want 0", got)
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
