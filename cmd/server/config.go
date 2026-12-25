// config.go 加载 JSON 配置 + TW2A_* 环境变量覆盖。
// APIKey 只从环境变量 TW2A_API_KEY 读取（SPEC §0 脱敏纪律：key 走 env，不落盘 git）。
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config 顶层配置。
type Config struct {
	Listen           string `json:"listen"`             // ":7864"
	CallbackPort     string `json:"callback_port"`      // "18080"（TRAE 登录回调监听端口，0 = 不起）
	CallbackBase     string `json:"callback_base"`      // 登录回调 base URL（远程部署用，如 http://1.2.3.4:18080）；空 = 127.0.0.1:<port>
	APIKey           string `json:"-"`                  // 只读 env TW2A_API_KEY（不读 json）
	AdminPassword    string `json:"-"`                  // 只读 env TW2A_ADMIN_PASSWORD（面板登录密码；空 = 不启用登录页）
	AdminSessionDays int    `json:"admin_session_days"` // env TW2A_ADMIN_SESSION_DAYS（面板会话天数；0 = 默认 7）
	AuthDir          string `json:"auth_dir"`           // "./auths"
	StateFile        string `json:"state_file"`         // "./data/state.json"

	// RelayBudgetSeconds 请求总耗时上限（秒，env TW2A_RELAY_BUDGET_SECONDS）。
	//
	// ⚠️ 必须 < 下游 new-api 的 RELAY_TIMEOUT（否则 new-api 先断连、
	// 终态帧发不出去）。默认 480s：覆盖生产实测 duration max=395s。
	// 调大本值时**必须同步调大 new-api 的 RELAY_TIMEOUT**。
	RelayBudgetSeconds int `json:"relay_budget_seconds"`
	// DownstreamRelayTimeoutSeconds 下游 new-api 的 RELAY_TIMEOUT（秒，
	// env TW2A_DOWNSTREAM_RELAY_TIMEOUT_SECONDS）。只用于启动期一致性校验。
	// 0 = 未知（不校验）。
	DownstreamRelayTimeoutSeconds int    `json:"downstream_relay_timeout_seconds"`
	DefaultModel                  string `json:"default_model"` // "glm-5.2"

	Prompt struct {
		Mode string `json:"prompt_mode"` // "demote" = system 恒定固定提示词 + 调用方 system 降级为对话首条 user（默认）；"replace"/"auto"/"trae"/"off"
		File string `json:"prompt_file"` // 自定义提示词文件（相对 data/ 或绝对路径）
	} `json:"prompt"`

	// SanitizeFingerprints 出站请求体黑名单指纹清洗（默认 true；env TW2A_SANITIZE_FINGERPRINTS=false 关闭）。
	SanitizeFingerprints bool `json:"sanitize_fingerprints"`

	// AgentV3Mode agent-v3（create_agent_task）通道策略（env TW2A_AGENT_V3）：
	//   "auto"（默认）：优先走 llm_utils_chat，遇 4011/U002 自动切到 create_agent_task 并记住 1 小时；
	//   "always"：所有请求直接走 create_agent_task；
	//   "off"：禁用 create_agent_task（保持旧行为）。
	AgentV3Mode string `json:"agent_v3_mode"`

	Cooldown struct {
		PlanCredit  string `json:"plan_credit"`   // "12h"
		SoftRate    string `json:"soft_rate"`     // "60s"
		ErrThresh   int    `json:"err_threshold"` // 3
		ErrCooldown string `json:"err_cooldown"`  // "10m"
	} `json:"cooldown"`

	Schedule struct {
		CheckinHour       int   `json:"checkin_hour"`            // 旧字段（单时点），被 checkin_hours 取代
		CheckinHours      []int `json:"checkin_hours"`           // 签到时点列表，默认 [9]；多时点=失败重试窗口
		RefreshHours      []int `json:"refresh_hours"`           // [3]
		JitterMinutes     int   `json:"checkin_jitter_minutes"`  // 签到随机延迟窗口（分钟），默认 60，负数关闭
		BalanceRefreshMin int   `json:"balance_refresh_minutes"` // 余额后台刷新间隔，默认 30，0 关闭
	} `json:"schedule"`

	Upstream struct {
		// TimeoutSeconds 上游等待响应头的上限（秒）。
		//
		// 2026-12-11（v1.7.4 → v1.7.5 修正）：默认由 300 改为 150 是**错的**，
		// 因为当时引用的是**总耗时** p99≈219s（docs/RESEARCH.md §8，2026-10 的
		// 3859 次统计），不是首字节耗时。拉生产 v1.7.4 的首字节实测
		// （191 个成功样本）后：
		//
		//	first_byte_ms p50=4s p75=10s p90=105s p95=163s p99=239s max=296s
		// → 150s 会把 **p95 以上的成功请求（约 5~10%）全部误杀**；
		// → 历史上那「152 次 timeout awaiting response headers」正是 120s 阈值
		//   误杀「慢但会成」的记录。
		// 故取 300s：覆盖实测 max(296s)，实测 >300s 的样本为 0 个，
		// 只把真正的「已死」（首字节 >300s）当超时。
		//
		// 必须与 handler 的总预算（relayBudget 480s）自洽：
		// 首次尝试 300s + 重试窗口 180s = 480s，且 180s > 实测首字节 p95(163s)。
		// handler 启动期会拿**本值**校验，不合法直接拒绝启动（见 server.validateBudgets）。
		TimeoutSeconds int `json:"timeout_seconds"` // 300
		// StreamIdleTimeoutSeconds 上游 SSE 流「读空闲看门狗」：连续 N 秒读不到
		// 任何新字节 → 主动断流按错误终态（2026-10-22：流内冻结实拍 44 分钟）。
		// 0 = 默认 120；大 context 正常预填 ≤30s 出首事件，不误杀。
		StreamIdleTimeoutSeconds int `json:"stream_idle_timeout_seconds"`
	} `json:"upstream"`

	// LogRetentionDays 日志保留天数（usage.jsonl / checkin.jsonl）：默认 90；0 = 不自动清理。
	LogRetentionDays int `json:"log_retention_days"`
	// CallRetentionMB 调用明细（data/call-details）容量封顶：默认 1536（1.5GiB）、
	// 超限时从最老日期文件开始删（当日在写文件除外）；0 = 关闭容量限制。
	CallRetentionMB int `json:"call_retention_mb"`
	// MaxBodyMB 聊天请求体大小上限（MB），默认 48（env TW2A_MAX_BODY_MB）。
	// 2026-11-12 由固定 8MB 提升：长上下文请求体常见 10~40MB。
	MaxBodyMB int `json:"max_body_mb"`
	// CheckinWebhook 签到结果推送地址（企业微信/钉钉/飞书机器人）；空 = 不推送。
	CheckinWebhook string `json:"checkin_webhook"`
	// CheckinNotify 推送策略：fail（默认）/ always / never。
	CheckinNotify string `json:"checkin_notify"`

	// 解析后的 duration。
	PlanCreditDur  time.Duration `json:"-"`
	SoftRateDur    time.Duration `json:"-"`
	ErrCooldownDur time.Duration `json:"-"`
}

// Default 返回默认配置。
func Default() *Config {
	c := &Config{
		Listen:       ":7864",
		CallbackPort: "18080",
		APIKey:       "",
		AuthDir:      "./auths",
		StateFile:    "./data/state.json",
		DefaultModel: "glm-5.2",
	}
	c.Cooldown.PlanCredit = "12h"
	c.Cooldown.SoftRate = "60s"
	c.Cooldown.ErrThresh = 3
	c.Cooldown.ErrCooldown = "10m"
	c.Schedule.CheckinHour = 9
	c.Schedule.CheckinHours = []int{9}
	c.Schedule.RefreshHours = []int{3}
	c.Schedule.BalanceRefreshMin = 30
	// 默认 auto：agent 框架（DeepSeek Harness 等）的提示词与其模型联合训练，
	// 必须留在 system 角色原样透传——2026-10-05 生产实测：demote（降级到 user
	// 消息 + Trae 人设 system）会导致长 agent 会话思考退化成重复循环。
	// demote/replace 保留为可选模式（简单工具类调用方可用）。
	c.Prompt.Mode = "auto"
	c.SanitizeFingerprints = true
	c.AgentV3Mode = "auto"
	c.Upstream.TimeoutSeconds = 300
	c.LogRetentionDays = 90
	c.CallRetentionMB = 1536
	c.MaxBodyMB = 48
	c.CheckinNotify = "fail"
	return c
}

// Load 从 path 读配置，再用 TW2A_* env 覆盖。path 为空或不存在时用默认 + env。
func Load(path string) (*Config, error) {
	c := Default()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				// 配置文件可选：不存在 → 纯默认 + env
				c = Default()
			} else {
				return nil, fmt.Errorf("read config: %w", err)
			}
		} else if err := json.Unmarshal(raw, c); err != nil {
			return nil, fmt.Errorf("parse config: %w", err)
		}
	}
	applyEnv(c)
	if err := c.normalize(); err != nil {
		return nil, err
	}
	return c, nil
}

func applyEnv(c *Config) {
	if v := os.Getenv("TW2A_API_KEY"); v != "" {
		c.APIKey = v
	}
	if v := os.Getenv("TW2A_ADMIN_PASSWORD"); v != "" {
		c.AdminPassword = v
	}
	if v := os.Getenv("TW2A_ADMIN_SESSION_DAYS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.AdminSessionDays = n
		}
	}
	if v := os.Getenv("TW2A_LISTEN"); v != "" {
		c.Listen = v
	}
	if v := os.Getenv("TW2A_CALLBACK_PORT"); v != "" {
		c.CallbackPort = v
	}
	if v := os.Getenv("TW2A_CALLBACK_BASE"); v != "" {
		c.CallbackBase = v
	}
	if v := os.Getenv("TW2A_AUTH_DIR"); v != "" {
		c.AuthDir = v
	}
	if v := os.Getenv("TW2A_STATE_FILE"); v != "" {
		c.StateFile = v
	}
	if v := os.Getenv("TW2A_DEFAULT_MODEL"); v != "" {
		c.DefaultModel = v
	}
	if v := os.Getenv("TW2A_PLAN_CREDIT"); v != "" {
		c.Cooldown.PlanCredit = v
	}
	if v := os.Getenv("TW2A_SOFT_RATE"); v != "" {
		c.Cooldown.SoftRate = v
	}
	if v := os.Getenv("TW2A_ERR_THRESHOLD"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.Cooldown.ErrThresh = n
		}
	}
	if v := os.Getenv("TW2A_ERR_COOLDOWN"); v != "" {
		c.Cooldown.ErrCooldown = v
	}
	if v := os.Getenv("TW2A_CHECKIN_HOUR"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.Schedule.CheckinHour = n
		}
	}
	if v := os.Getenv("TW2A_CHECKIN_HOURS"); v != "" {
		var hours []int
		for _, part := range strings.Split(v, ",") {
			if n, err := strconv.Atoi(strings.TrimSpace(part)); err == nil && n >= 0 && n <= 23 {
				hours = append(hours, n)
			}
		}
		if len(hours) > 0 {
			c.Schedule.CheckinHours = hours
		}
	}
	if v := os.Getenv("TW2A_BALANCE_REFRESH_MINUTES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			c.Schedule.BalanceRefreshMin = n
		}
	}
	if v := os.Getenv("TW2A_CHECKIN_JITTER_MINUTES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.Schedule.JitterMinutes = n
		}
	}
	if v := os.Getenv("TW2A_PROMPT_MODE"); v != "" {
		c.Prompt.Mode = v
	}
	if v := os.Getenv("TW2A_PROMPT_FILE"); v != "" {
		c.Prompt.File = v
	}
	if v := os.Getenv("TW2A_SANITIZE_FINGERPRINTS"); v != "" {
		c.SanitizeFingerprints = v != "false" && v != "0" && v != "off"
	}
	if v := os.Getenv("TW2A_AGENT_V3"); v != "" {
		c.AgentV3Mode = strings.ToLower(strings.TrimSpace(v))
	}
	if v := os.Getenv("TW2A_LOG_RETENTION_DAYS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.LogRetentionDays = n
		}
	}
	if v := os.Getenv("TW2A_CALL_RETENTION_MB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.CallRetentionMB = n
		}
	}
	if v := os.Getenv("TW2A_MAX_BODY_MB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.MaxBodyMB = n
		}
	}
	if v := os.Getenv("TW2A_CHECKIN_WEBHOOK"); v != "" {
		c.CheckinWebhook = v
	}
	if v := os.Getenv("TW2A_CHECKIN_NOTIFY"); v != "" {
		c.CheckinNotify = v
	}
	if v := os.Getenv("TW2A_TIMEOUT_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.Upstream.TimeoutSeconds = n
		}
	}
	// 请求总预算（秒）。必须 < 下游 new-api 的 RELAY_TIMEOUT。
	// 0 = 用代码默认（480s，覆盖实测 duration max=395s）。
	if v := os.Getenv("TW2A_RELAY_BUDGET_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.RelayBudgetSeconds = n
		}
	}
	// 下游 new-api 的 RELAY_TIMEOUT（秒）——只用于**启动期一致性校验**。
	// 0 = 未知（不校验，但会在启动日志里告警）。
	if v := os.Getenv("TW2A_DOWNSTREAM_RELAY_TIMEOUT_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.DownstreamRelayTimeoutSeconds = n
		}
	}
	if v := os.Getenv("TW2A_STREAM_IDLE_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.Upstream.StreamIdleTimeoutSeconds = n
		}
	}
}

func (c *Config) normalize() error {
	var err error
	if c.PlanCreditDur, err = time.ParseDuration(c.Cooldown.PlanCredit); err != nil {
		return fmt.Errorf("cooldown.plan_credit: %w", err)
	}
	if c.SoftRateDur, err = time.ParseDuration(c.Cooldown.SoftRate); err != nil {
		return fmt.Errorf("cooldown.soft_rate: %w", err)
	}
	if c.ErrCooldownDur, err = time.ParseDuration(c.Cooldown.ErrCooldown); err != nil {
		return fmt.Errorf("cooldown.err_cooldown: %w", err)
	}
	if c.Cooldown.ErrThresh <= 0 {
		c.Cooldown.ErrThresh = 3
	}
	if c.Upstream.TimeoutSeconds <= 0 {
		c.Upstream.TimeoutSeconds = 300
	}
	if c.Upstream.StreamIdleTimeoutSeconds <= 0 {
		c.Upstream.StreamIdleTimeoutSeconds = 120
	}
	if c.LogRetentionDays < 0 {
		c.LogRetentionDays = 0
	}
	if c.CallRetentionMB < 0 {
		c.CallRetentionMB = 0
	}
	if c.MaxBodyMB <= 0 {
		c.MaxBodyMB = 48
	}
	if c.DefaultModel == "" {
		c.DefaultModel = "glm-5.2"
	}
	if c.Listen == "" {
		c.Listen = ":7864"
	}
	if !strings.HasPrefix(c.Listen, ":") && !strings.Contains(c.Listen, ":") {
		c.Listen = ":" + c.Listen
	}
	// CallbackPort：空/未设 → 默认 18080；显式 "0" → 不起回调 server（纯手动粘贴模式）
	if c.CallbackPort == "" {
		c.CallbackPort = "18080"
	}
	return nil
}
