// Package server 暴露 OpenAI 兼容 HTTP 接口，内部驱动 pool 挑号 + upstream 转发。
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"trae2api-web/internal/pool"
	"trae2api-web/internal/scheduler"
	"trae2api-web/internal/upstream"
)

// 流式守护参数：
//   - heartbeatInterval：上游静默期间向客户端发 SSE 注释心跳的间隔（防中间代理/
//     客户端读超时）。注释行不进入 JSON 事件流，OpenAI 兼容 SDK 一律忽略。
//   - rotateBudget：流式请求「等上游首字节」阶段的轮换预算——预算内允许逐号轮换，
//     超出直接给流内 error 终态（历史上慢首字节集中爆发时曾出现逐号 ×120s 的
//     无限串行悬挂，客户端全程无字节）。
//
// 预算与单次首字节超时的关系（2026-12-11 修正，review 指出）：
// 上游单次首字节超时 = cfg.Upstream.TimeoutSeconds。旧版把 rotateBudget 也设成
// 5min，与单次超时(300s)相等 → **第一跳就把预算烧光**：单次等满 300s 后，
// 循环进入下一轮时 `time.Now().After(rotateDeadline)` 已成立 → 直接 break，
// MaxRotate=3 形同虚设，「逐号轮换」根本没机会执行。
// 后把预算提到 12min，又与下游 new-api 的 RELAY_TIMEOUT（http.Client.Timeout，
// 覆盖整个响应读取，2026-12-11 已调到 600s）冲突——最坏 900s 会被下游硬断。
//
// 现改为一套**互相约束**的预算：
//
//	等响应头超时 300s（Transport 层，只管等头）
//	→  总预算 480s（含 body 读取）
//	→  始终 < 下游 new-api 的 RELAY_TIMEOUT(600s)，终态帧一定送得出去。
//
// 为何等头是 300s（2026-12-11 两轮实测修正）：
// 第一版拍脑袋定 150s，理由是「上游成功请求 p99≈219s」。**这是错的**：
//   - p99≈219s 是**总耗时**（docs/RESEARCH.md §8，2026-10 的 3859 次统计），
//     不是首字节耗时；两者不能混用；
//   - 2026-12-11 拉生产实测（519 个带 first_byte_ms 的成功样本）：
//     first_byte_ms p50=4s p75=10s p90=105s p95=163s p99=239s **max=296s**
//     duration_ms  p50=7s p90=85s p95=129s p99=257s max=395s
//     → 150s 会误杀 **p95 以上（约 5%）** 的成功请求；
//     → 280s 也仍然卡在 max(296s) 之下，会误杀那 0.4% 的极慢成功请求，
//     而且**误杀后救不回来**（重试窗口不够覆盖其真实耗时）；
//     → 300s 覆盖实测 max(296s) + 余量，实测 >300s 的样本为 **0 个**。
//     → 2026-10 历史上那「152 次 timeout awaiting response headers」
//     正是 120s 阈值误杀「慢但会成」的记录。
//
// ⚠️ 两个超时的语义必须分开（2026-12-11 review 二次复查 P0#1/#2）：
//
//	① 等响应头超时 = 300s → 由 Transport.ResponseHeaderTimeout 控制
//	   （= TW2A_TIMEOUT_SECONDS），**只管等第一个响应头**。
//	② 整体请求预算 = 480s → 由 attempt ctx deadline 控制，**管整个 body 读取**。
//
// 之前把 ① 直接当作 ② 的 ctx 超时（attemptQuota=280s），导致两个 bug：
//
//   - 一个 duration=395s 的正常长流被等头超时拦腰截断
//     （而 README 写着「不限制流式响应总时长」—— 实现与文档不符）；
//
//   - rotateBudget 曾小于 headerTimeout → 首次等头超时后，
//     下一轮迭代的 `time.Now().After(rotateDeadline)` 立即成立 → 直接 break
//     → **同账号重试根本不会执行**（该分支形同虚设）。
//
//     → **同账号重试根本不会执行**（该分支形同虚设）。
//
// 注意：换号本身对「慢首字节」是负作用（换号 = Trae 提示词缓存冷 = 更慢），
// 所以首字节超时优先走 sticky 同号重试（见 handler 首字节超时分支），
// 轮换只作为出口真死时的兜底。
//
// ⚠️ 实际生效的首字节超时 = cfg.Upstream.TimeoutSeconds（可被环境变量覆盖），
// 而**不是**下面的编译期常量。所以 NewHandler 必须做**运行期**校验
// （见 validateBudgets），否则线上注入了 300s 就会让这套预算失效。
const (
	heartbeatInterval = 5 * time.Second
	// headerTimeout：上游**等响应头**超时的**参考值**。
	// 实际值由 cmd/server/config.go 的 Upstream.TimeoutSeconds（默认 300s）控制，
	// 经 main.go 注入 upstream.Client.HeaderTimeout → Transport.ResponseHeaderTimeout。
	// 该超时**只管等第一个响应头**，不限制拿到头之后的流式响应总时长。
	//
	// 为何是 300s 而非 280s（2026-12-11 线上复盘）：
	// 实测首字节 max=296s，280s 阈值会误杀那 0.4% 的极慢成功请求
	// （首字节落在 280~296s 的区间）——而且这些请求误杀后**救不回来**：
	// 同号重试的窗口只有 (总预算 - 280s)，不够覆盖它们的真实耗时。
	// 300s 覆盖实测 max(296s)，>300s 样本为 0。
	headerTimeout = 300 * time.Second
	// relayBudget：一个请求允许的总耗时上限（含所有尝试、含 body 读取）。
	//
	// 取值依据（2026-12-11 review 三次复查 + 线上复盘）：生产实测 duration
	// p99=257s / **max=395s**。取 480s：完整覆盖实测 max 并留 85s 余量；
	// 且 480 - 300(等头) = **180s 重试窗口** > 实测首字节 p95(163s)，
	// 慢首字节的重试能成。
	//
	// ⚠️ 跨进程耦合：relayBudget 必须 < 下游 new-api 的 RELAY_TIMEOUT，
	// 否则 new-api 先断连、终态帧送不出去。new-api 的墙当前是 600s
	// （2026-12-11 已从 400s 调大）。
	relayBudget = 480 * time.Second
	// rotateBudget：流式请求「等上游首字节」阶段的轮换预算。
	//
	// ⚠️ 必须 **> headerTimeout**（2026-12-11 review 二次复查 P0#1）：
	// 若 rotateBudget <= headerTimeout，首次等头超时（300s）后，下一轮迭代的
	// `time.Now().After(rotateDeadline)` 立即成立 → 直接 break →
	// **同账号重试根本不会执行**（该分支形同虚设）。
	// 取 470s：> headerTimeout(300s) 让同号重试有机会跑，
	// 且 <= relayBudget(480s)，留 10s 给终态帧写出。
	rotateBudget = 470 * time.Second
	// minRetryWindow 重试窗口的**最低要求**（总预算 − 等头超时）。
	//
	// 依据：实测首字节 p95=163s，留余量取 180s。
	// 线上实拍那笔失败（首字节 162s）落在窗口内 → 能救回来。
	//
	// 这个下限也用来**拒绝过时的配置组合**：旧的 280/450 窗口只有 170s，
	// 虽然数学上自洽，但覆盖不到 p95 —— validateBudgets 会拒绝启动。
	minRetryWindow = 180 * time.Second
	// maxStickyRetries：首字节超时后同账号重试上限（保 Trae 提示词缓存）。
	// 1 次即可盖住 CDN 边缘节点的瞬时排队；再多次只会把客户端挂在原地。
	maxStickyRetries = 1
	// maxServerErrorRetries：上游 5xx（服务端过载）后同账号重试上限。
	// 5xx 是服务端容量问题，换号无用（同源站），同号重试才有意义。
	maxServerErrorRetries = 2
)

// init 预算体系自洽性断言（2026-12-11）。
//
// 这套预算是**跨进程耦合**的：trae2api 的 relayBudget 必须小于下游 new-api 的
// RELAY_TIMEOUT（http.Client.Timeout，覆盖整个响应读取）。一旦配错，症状是
// 「客户端等不到终态帧就断连」——极难排查（上游日志一切正常）。
//
// 所以在编译期/启动期就把不合法组合挡下来，并给出可操作的修正提示。
func init() {
	// 1) 单次等头超时必须 < 总预算，否则「同号重试」永远没有时间执行。
	if headerTimeout >= relayBudget {
		panic(fmt.Sprintf("trae2api: headerTimeout(%v) 必须 < relayBudget(%v)",
			headerTimeout, relayBudget))
	}
	// 2) 轮换预算不应超过总预算。
	if rotateBudget > relayBudget {
		panic(fmt.Sprintf("trae2api: rotateBudget(%v) 不应 > relayBudget(%v)",
			rotateBudget, relayBudget))
	}
	// 3) ⚠️ 轮换预算必须 **> 等头超时**，否则首次等头超时后，
	//    下一轮迭代的 `time.Now().After(rotateDeadline)` 立即成立 → 直接 break
	//    → **同账号重试根本不会执行**（该分支形同虚设）。
	//    2026-12-11 review 二次复查 P0#1：rotateBudget(240s) < headerTimeout(280s)
	//    正是这个坑。
	if rotateBudget <= headerTimeout {
		panic(fmt.Sprintf("trae2api: rotateBudget(%v) 必须 > headerTimeout(%v)——"+
			"否则首次等头超时后轮换预算已耗尽，同账号重试不会执行",
			rotateBudget, headerTimeout))
	}
	// 4) 重试窗口（relayBudget - headerTimeout）必须 ≥ minRetryWindow，
	//    否则慢首字节的重试会再次失败（review P0#3 + 2026-12-11 线上复盘）。
	//
	//    2026-12-11 线上实拍：attempts=2 / fbm=162s —— 首字节 162s 那次失败后，
	//    重试窗口不够覆盖它的真实耗时，最终变成用户可见的失败。
	//    现取 180s > p95(163s)，这类请求能救回来。
	if relayBudget-headerTimeout < minRetryWindow {
		panic(fmt.Sprintf("trae2api: 重试窗口 relayBudget(%v)-headerTimeout(%v)=%v 必须 ≥%v"+
			"（实测首字节 p95=163s），否则慢首字节的重试会再次失败",
			relayBudget, headerTimeout, relayBudget-headerTimeout, minRetryWindow))
	}
}

// attemptTimeout 本次尝试的 ctx 超时上界。
//
// ⚠️ 2026-12-11 review 二次复查 P0#2：这里**只能**由总预算剩余决定，
// **绝不能**再用 headerTimeout 夹取。
//
// 因为 attempt ctx 覆盖的是**整个 body 读取**（不只是等响应头）：
//   - 等响应头由 Transport.ResponseHeaderTimeout 单独管（= headerTimeout）；
//   - 若这里也用 headerTimeout 夹取，一个 duration=395s 的正常长流
//     会被 280s 拦腰截断（而 README 写着「不限制流式响应总时长」）。
//
// 抽成独立函数是为了让「长流不被等头超时截断」这条语义**可测**。
func attemptTimeout(remaining time.Duration) time.Duration {
	if remaining <= 0 {
		return 0
	}
	return remaining
}

// validateBudgets 用**实际配置**校验预算体系。
//
// 2026-12-11（review P1#2 + 三次复查）：init() 里的断言只校验编译期常量，
// 而真正生效的值来自环境变量（TW2A_TIMEOUT_SECONDS / TW2A_RELAY_BUDGET_SECONDS）。
// 线上若注入不一致的值，init() 照样通过，但这套预算已经失效：
// 单次尝试就能烧光预算 → 重试没时间 → 终态帧送不出去（下游墙，当前 600s）。
//
// 所以启动期必须用实际值再校验一次，不合法就**拒绝启动**（而不是带病上线）。
//
// 四个必须成立的约束：
//  1. 等头超时 < 总预算；
//  2. 等头超时 < 轮换预算（否则首次等头超时后同账号重试不会执行）；
//  3. 重试窗口（总预算 − 等头超时）≥ minRetryWindow(180s)（覆盖实测首字节 p95=163s）；
//  4. 总预算 < 下游 new-api 的 RELAY_TIMEOUT（跨进程耦合）。
func validateBudgets(actualHeaderTimeout, actualRelayBudget, actualRotateBudget, downstreamRelayTimeout time.Duration) error {
	if actualHeaderTimeout <= 0 {
		return nil // 未注入（如测试）→ 跳过
	}
	if actualRelayBudget <= 0 {
		actualRelayBudget = relayBudget
	}
	if actualRotateBudget <= 0 {
		actualRotateBudget = actualRelayBudget - 10*time.Second
	}
	if actualHeaderTimeout >= actualRelayBudget {
		return fmt.Errorf("上游等头超时(%v) 必须 < 总预算(%v)；请调小 TW2A_TIMEOUT_SECONDS",
			actualHeaderTimeout, actualRelayBudget)
	}
	// ⚠️ 等头超时必须 < 轮换预算，否则同账号重试不会执行
	// （首次等头超时后轮换预算已耗尽 → 直接 break）。
	if actualHeaderTimeout >= actualRotateBudget {
		return fmt.Errorf("上游等头超时(%v) 必须 < 轮换预算(%v)——"+
			"否则首次等头超时后轮换预算已耗尽，同账号重试不会执行；"+
			"请调小 TW2A_TIMEOUT_SECONDS 或调大轮换预算",
			actualHeaderTimeout, actualRotateBudget)
	}
	if actualRotateBudget > actualRelayBudget {
		return fmt.Errorf("轮换预算(%v) 不应 > 总预算(%v)", actualRotateBudget, actualRelayBudget)
	}
	// 重试窗口要覆盖实测首字节 p95(163s)。
	if actualRelayBudget-actualHeaderTimeout < minRetryWindow {
		return fmt.Errorf("重试窗口 总预算(%v)-等头超时(%v)=%v 必须 ≥%v"+
			"（实测首字节 p95=163s），请调小 TW2A_TIMEOUT_SECONDS 或调大总预算",
			actualRelayBudget, actualHeaderTimeout, actualRelayBudget-actualHeaderTimeout, minRetryWindow)
	}
	// 跨进程耦合：总预算必须 < 下游 new-api 的 RELAY_TIMEOUT。
	if downstreamRelayTimeout > 0 && actualRelayBudget >= downstreamRelayTimeout {
		return fmt.Errorf("总预算(%v) 必须 < 下游 new-api 的 RELAY_TIMEOUT(%v)——"+
			"否则 new-api 会先断连、终态帧发不出去。请同步调大 new-api 的 RELAY_TIMEOUT"+
			"（或调小本服务的 TW2A_RELAY_BUDGET_SECONDS）",
			actualRelayBudget, downstreamRelayTimeout)
	}
	return nil
}

// Config handler 依赖。
type Config struct {
	Pool         *pool.Pool
	Upstream     *upstream.Client
	APIKey       string        // 空 = 不鉴权
	AuthDir      string        // auths/ 目录，用于 import/delete 落盘 trae-*.json
	DataDir      string        // data/ 目录：使用日志 + 模型倍率落盘；空 = "data"
	MaxRotate    int           // 单请求最多换号次数，默认 3
	PlanCooldown time.Duration // 1005 冷却，默认 12h
	SoftCooldown time.Duration // 429 冷却，默认 60s
	ErrThreshold int           // 连续错误阈值，默认 3
	ErrCooldown  time.Duration // 错误冷却，默认 10m
	RefreshSkew  time.Duration // token 预刷新窗口，默认 24h
	DefaultModel string        // 默认 glm-5.2
	// Sched 定时调度器：/admin 手动签到/刷新接口的执行体；nil 时对应接口返回 501。
	Sched *scheduler.Scheduler
	// TransportCooldown 出口/网络故障（代理不可达等）的临时隔离时长，默认 5m。
	// 这类错误不累计 errCount，只把该出口从选号中短暂摘掉。
	TransportCooldown time.Duration
	// StreamIdleTimeout 上游 SSE 流「读空闲看门狗」：连续这么久从上游读不到任何
	// 新字节 → 主动断掉该条上游连接并按「流内中断」记 error 终态（2026-10-22：
	// 生产拍到 code=2001 流内挂 44 分钟、空心流最长 1256s——头已到但内容层一层
	// 不吐，ResponseHeaderTimeout 管不到中段）。大 context 预填正常只需 ≤30s
	// 出首事件，默认 120s 只切挂死不误杀慢响应；<=0 = 默认 120s。
	StreamIdleTimeout time.Duration
	// HeaderTimeout **实际生效**的上游首字节超时（等响应头）。
	//
	// 2026-12-11（review P1#2）：之前的自洽性断言只校验**编译期常量**，
	// 而真正生效的值来自 cfg.Upstream.TimeoutSeconds（可被 TW2A_TIMEOUT_SECONDS
	// 覆盖）。线上若注入了 300s，init() 的断言照样通过，但 280/450/440 这套
	// 预算设计已经失效（单次就会烧掉 300s，重试没时间、终态送不出去）。
	// 所以这里必须把**实际配置值**带进来做运行期校验。
	//
	// <=0 = 不额外校验（测试用；生产由 main.go 注入）。
	HeaderTimeout time.Duration
	// RelayBudget **实际生效**的请求总耗时上限（含 body 读取）。
	//
	// <=0 = 用编译期默认值（relayBudget）。
	// 可被 TW2A_RELAY_BUDGET_SECONDS 覆盖——**必须与下游 new-api 的
	// RELAY_TIMEOUT 同步调整**（见 DownstreamRelayTimeout）。
	RelayBudget time.Duration
	// RotateBudget **实际生效**的轮换预算（等上游首字节阶段）。
	//
	// <=0 = 自动取 RelayBudget-10s（且必须 > HeaderTimeout）。
	// ⚠️ 必须 > HeaderTimeout，否则首次等头超时后同账号重试不会执行。
	RotateBudget time.Duration
	// DownstreamRelayTimeout **下游 new-api 的 RELAY_TIMEOUT**（秒）。
	//
	// 跨进程耦合：trae2api 的总预算必须 < 下游的墙，否则 new-api 先断连、
	// 终态帧发不出去（症状极难排查：上游日志一切正常）。
	//
	// <=0 = 不校验（未知下游值时不拦启动，但会在日志里告警）。
	// 建议在生产 compose 里显式配上，配了就在**启动期**硬校验。
	DownstreamRelayTimeout time.Duration
	// CallbackBase 登录回调 base URL（远程部署/反代场景，如 http://1.2.3.4:18080）；
	// 空 = 沿用旧行为 http://127.0.0.1:<port>/authorize。
	CallbackBase string
	// AdminPassword 面板登录密码（env TW2A_ADMIN_PASSWORD）；非空时 /admin/api/* 需登录
	// 或带 Bearer API Key。内置登录页，可替代 Nginx Basic Auth。
	AdminPassword string
	// AdminSessionDays 面板会话有效期（天，env TW2A_ADMIN_SESSION_DAYS）；
	// <=0 = 默认 7 天。
	AdminSessionDays int
	// LogRetentionDays 日志保留天数；0 = 关闭自动清理。
	LogRetentionDays int
	// CallRetentionMB 调用明细目录容量上限（MB）；0 = 不限量。
	CallRetentionMB int
	// Prompt 系统提示词策略：Mode "demote"（默认，system 恒定固定提示词 + 调用方
	// system 降级为对话首条 user 消息）/"replace"（调用方 system 丢弃）/"auto"
	// （有 system 透传）/ "trae"（合并注入）/ "off"（透传）；
	// File 自定义提示词文件（相对 data/ 或绝对路径），非空时覆盖内置提示词。
	Prompt PromptConfig
	// SanitizeFingerprints 出站请求体黑名单指纹清洗开关（默认 true）。
	SanitizeFingerprints bool
	// AgentV3Mode agent-v3（create_agent_task）通道策略："auto"（默认）| "always" | "off"。
	AgentV3Mode string
	// MaxBodyMB 聊天请求体大小上限（MB），超过返回 413；<=0 = 默认 48。
	MaxBodyMB int
}

// defaultMaxBodyMB 请求体大小上限默认值（MB）。2026-11-12 由 8MB 提升：
// 长上下文/大工具返回的请求体常见 10~40MB，8MB 在 trae2api 层先被 413。
const defaultMaxBodyMB = 48

// Handler 主路由。
type Handler struct {
	cfg Config
	mux *http.ServeMux

	// relayBudget / rotateBudget：**实际生效**的预算（启动期已用实际配置校验）。
	// 之所以存成字段而不直接用常量：这些值可被环境变量覆盖
	// （TW2A_RELAY_BUDGET_SECONDS 等），常量只作默认值。
	relayBudget  time.Duration
	rotateBudget time.Duration

	usage   *UsageStore  // 使用日志（每笔模型请求）
	details *DetailStore // 调用明细存档（请求/返回/提示词，保留 30 天）
	proxies *ProxyPool   // 代理池（账号按名称选用）

	// Web 登录 pending 态：pendingID → 登录进行中的临时上下文。
	// 回调 /authorize 捕获后标记成功；面板轮询 result 取结果。
	loginMu sync.Mutex
	logins  map[string]*pendingLogin

	// admin 面板登录失败节流（仅设了密码时使用）。
	admin adminAuth

	// logs 数据维护状态（最近一次日志清理）。
	logs logMaintenance

	// charts 日粒度聚合缓存：call-details 增量摘要（侧车 data/chartdaily/<day>.json）。
	chartMu    sync.Mutex
	chartCache map[string]*dailySum

	// 模型级挂死熔断（fast-fail，2026-10-22 事故复盘）：同一模型窗内 N 次「出口/
	// 网络故障」（上游 chat 管道黑溺、缓冲不吐首字节）→ 熔断保持期内该模型请求
	// 立即 503，不再让客户端干等 2~4 分钟的 transport 超时（上游问题，账号轮换
	// 无解；换模型即可恢复，提示词放错误消息）。成功一次即清零观察窗。
	hangMu    sync.Mutex
	hangHits  map[string][]time.Time // 按 config_name 记录出口故障时刻序列
	hangUntil map[string]time.Time   // 熔断持有期截止（零值=不熔断）

	// agent-v3（create_agent_task）账号级路由记忆：uid → 优先走 v3 的截止时刻（1 小时）。
	v3Mu   sync.Mutex
	v3Hold map[string]time.Time
}

// NewHandler 构建 handler。
func NewHandler(cfg Config) *Handler {
	// 启动期用**实际配置**校验预算体系（2026-12-11 review P1#2 + 三次复查）。
	// 不合法直接拒绝启动——带病上线会导致「单次尝试烧光预算 → 终态帧送不出去」。
	//
	// 这里用**实际生效值**（环境变量覆盖后的）而不是编译期常量，
	// 否则 TW2A_TIMEOUT_SECONDS / TW2A_RELAY_BUDGET_SECONDS 配错时照样放行。
	if err := validateBudgets(cfg.HeaderTimeout, cfg.RelayBudget, cfg.RotateBudget, cfg.DownstreamRelayTimeout); err != nil {
		panic("trae2api: 预算配置不合法: " + err.Error())
	}
	// 实际生效的预算（供请求路径使用）。
	effectiveRelayBudget := cfg.RelayBudget
	if effectiveRelayBudget <= 0 {
		effectiveRelayBudget = relayBudget
	}
	effectiveRotateBudget := cfg.RotateBudget
	if effectiveRotateBudget <= 0 {
		effectiveRotateBudget = effectiveRelayBudget - 10*time.Second
	}
	// 下游 new-api 的墙未知时（未配 TW2A_DOWNSTREAM_RELAY_TIMEOUT_SECONDS）
	// 不拦启动，但**必须告警**：否则总预算超过下游墙时，new-api 会先断连、
	// 终态帧送不出去（症状极难排查）。
	if cfg.DownstreamRelayTimeout <= 0 {
		log.Printf("[budget] ⚠️ 未配置 TW2A_DOWNSTREAM_RELAY_TIMEOUT_SECONDS——"+
			"无法校验下游 new-api 的 RELAY_TIMEOUT。本服务总预算=%v；"+
			"请确认 new-api 的 RELAY_TIMEOUT > %v（否则 new-api 会先断连、终态帧发不出去）",
			effectiveRelayBudget, effectiveRelayBudget)
	}
	if cfg.MaxRotate <= 0 {
		cfg.MaxRotate = 3
	}
	if cfg.PlanCooldown <= 0 {
		cfg.PlanCooldown = 12 * time.Hour
	}
	if cfg.SoftCooldown <= 0 {
		cfg.SoftCooldown = 60 * time.Second
	}
	if cfg.ErrThreshold <= 0 {
		cfg.ErrThreshold = 3
	}
	if cfg.ErrCooldown <= 0 {
		cfg.ErrCooldown = 10 * time.Minute
	}
	if cfg.RefreshSkew <= 0 {
		cfg.RefreshSkew = 24 * time.Hour
	}
	if cfg.DefaultModel == "" {
		cfg.DefaultModel = upstream.DefaultConfigName
	}
	if cfg.TransportCooldown <= 0 {
		cfg.TransportCooldown = 5 * time.Minute
	}
	if cfg.StreamIdleTimeout <= 0 {
		cfg.StreamIdleTimeout = 2 * time.Minute // 流内空闲看门狗默认 120s（不误杀大 context 预填 ≤30s 的正常首事件）
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "data"
	}
	if cfg.MaxBodyMB <= 0 {
		cfg.MaxBodyMB = defaultMaxBodyMB
	}
	if strings.TrimSpace(cfg.Prompt.Mode) == "" {
		cfg.Prompt.Mode = "auto"
	}
	h := &Handler{
		cfg:       cfg,
		mux:       http.NewServeMux(),
		logins:    map[string]*pendingLogin{},
		admin:     adminAuth{fails: map[string][]time.Time{}},
		hangHits:  map[string][]time.Time{},
		hangUntil: map[string]time.Time{},
		v3Hold:    map[string]time.Time{},
		usage:     NewUsageStore(filepath.Join(cfg.DataDir, "usage.jsonl")),
		details:   NewDetailStore(filepath.Join(cfg.DataDir, "call-details"), int64(cfg.CallRetentionMB)*1024*1024),
		proxies:   NewProxyPool(filepath.Join(cfg.DataDir, "proxies.json")),

		relayBudget:  effectiveRelayBudget,
		rotateBudget: effectiveRotateBudget,
	}
	h.mux.HandleFunc("POST /v1/chat/completions", h.withAuth(h.chatCompletions))
	h.mux.HandleFunc("GET /v1/models", h.withAuth(h.models))
	h.mux.HandleFunc("GET /status", h.withAuth(h.status))
	h.mux.HandleFunc("GET /healthz", h.healthz)
	// 管理面板：本地面板
	// 读接口无鉴权（局域网内只读）；写接口（accounts 写/login/refresh/authorize）
	// 经 withAdminAuth 校验 Bearer = TW2A_API_KEY（见 §4 安全设计）。
	h.mux.HandleFunc("GET /admin", h.adminPage)
	// 面板登录（可选：TW2A_ADMIN_PASSWORD）
	h.mux.HandleFunc("GET /admin/session", h.adminSessionGet)
	h.mux.HandleFunc("POST /admin/login", h.adminLogin)
	h.mux.HandleFunc("POST /admin/logout", h.adminLogout)
	h.mux.HandleFunc("GET /admin/api/credits", h.adminCredits)
	// 账号 CRUD
	h.mux.HandleFunc("GET /admin/api/accounts", h.adminAccounts)
	h.mux.HandleFunc("POST /admin/api/accounts/import", h.withAdminAuth(h.adminImportAccount))
	h.mux.HandleFunc("DELETE /admin/api/accounts/{uid}", h.withAdminAuth(h.adminDeleteAccount))
	h.mux.HandleFunc("PATCH /admin/api/accounts/{uid}", h.withAdminAuth(h.adminPatchAccount))
	h.mux.HandleFunc("POST /admin/api/accounts/{uid}/refresh", h.withAdminAuth(h.adminRefreshAccount))
	h.mux.HandleFunc("POST /admin/api/accounts/{uid}/proxy_test", h.withAdminAuth(h.adminProxyTest))
	h.mux.HandleFunc("POST /admin/api/accounts/{uid}/device_register", h.withAdminAuth(h.adminRegisterDevice))
	h.mux.HandleFunc("GET /admin/api/accounts/{uid}/json", h.adminAccountJSON)
	// Web 登录闭环
	h.mux.HandleFunc("POST /admin/api/login", h.withAdminAuth(h.adminLoginStart))
	h.mux.HandleFunc("GET /admin/api/login/result", h.adminLoginResult)
	h.mux.HandleFunc("POST /admin/api/login/cancel", h.withAdminAuth(h.adminLoginCancel))
	// TRAE 回调落点（/authorize）：无需 Bearer（TRAE 浏览器 302 不带 key），
	// 仅捕获 query 写 pending 队列，不直接落盘 token。
	h.mux.HandleFunc("GET /authorize", h.authorizeCallback)
	// 手动触发定时任务（带鉴权；Sched 未装配返回 501）
	h.mux.HandleFunc("POST /admin/api/checkin_all", h.withAdminAuth(h.adminCheckinAll))
	h.mux.HandleFunc("POST /admin/api/refresh_all", h.withAdminAuth(h.adminRefreshAll))
	h.mux.HandleFunc("POST /admin/api/accounts/{uid}/checkin", h.withAdminAuth(h.adminCheckinOne))
	// 签到看板 / 数据维护
	h.mux.HandleFunc("GET /admin/api/checkin", h.adminCheckinBoard)
	h.mux.HandleFunc("GET /admin/api/logs", h.adminLogsGet)
	h.mux.HandleFunc("POST /admin/api/logs/prune", h.withAdminAuth(h.adminLogsPrune))
	// 使用日志 + 官方模型倍率 + 代理池
	h.mux.HandleFunc("GET /admin/api/usage", h.adminUsage)
	h.mux.HandleFunc("GET /admin/api/usage/detail", h.withAdminAuth(h.adminUsageDetail))
	h.mux.HandleFunc("GET /admin/api/charts", h.adminCharts)
	h.mux.HandleFunc("GET /admin/api/rates", h.adminRatesGet)
	// 模型菜单手动刷新（自动刷新：启动立即拉取 + 每轮询周期 + /v1/models 过期触发）。
	h.mux.HandleFunc("POST /admin/api/models/refresh", h.withAdminAuth(h.adminModelsRefresh))
	h.mux.HandleFunc("GET /admin/api/proxies", h.withAdminAuth(h.adminProxiesGet))
	h.mux.HandleFunc("POST /admin/api/proxies", h.withAdminAuth(h.adminProxiesAdd))
	h.mux.HandleFunc("POST /admin/api/proxies/bulk", h.withAdminAuth(h.adminProxiesAddBulk))
	h.mux.HandleFunc("GET /admin/api/proxies/{name}/url", h.withAdminAuth(h.adminProxyURLGet))
	h.mux.HandleFunc("PUT /admin/api/proxies/{name}", h.withAdminAuth(h.adminProxiesUpdate))
	h.mux.HandleFunc("DELETE /admin/api/proxies/{name}", h.withAdminAuth(h.adminProxiesDelete))
	h.mux.HandleFunc("POST /admin/api/proxies/test", h.withAdminAuth(h.adminProxiesTest))
	h.mux.HandleFunc("POST /admin/api/proxies/test_all", h.withAdminAuth(h.adminProxiesTestAll))
	return h
}

// withAdminAuth 写操作鉴权：**有效会话 Cookie** 或 Bearer API Key 任一即可。
// 面板登录一次后写操作不再需要手动填 key（key 通道保留给脚本/curl）。
// 密码与 key 都没配时（本地裸用）不鉴权——保持历史行为。
func (h *Handler) withAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.authDisabled() || h.adminAuthorized(r) {
			next(w, r)
			return
		}
		writeOpenAIError(w, http.StatusUnauthorized, "invalid_api_key", "需要登录（或携带 Bearer API Key）")
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 配了面板密码时，/admin/api/* 一律要求登录（读接口也一样）；
	// 未配密码则保持历史行为（只读开放、写接口要 key）。
	if !h.adminGate(r) {
		writeOpenAIError(w, http.StatusUnauthorized, "unauthorized", "需要登录面板（/admin）")
		return
	}
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.cfg.APIKey != "" {
			authz := r.Header.Get("Authorization")
			const prefix = "Bearer "
			if len(authz) < len(prefix) || !strings.EqualFold(authz[:len(prefix)], prefix) {
				writeOpenAIError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
				return
			}
			key := authz[len(prefix):]
			// 常量时间比较，防时序攻击（本地代理但按规范）。
			if subtle.ConstantTimeCompare([]byte(key), []byte(h.cfg.APIKey)) != 1 {
				writeOpenAIError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
				return
			}
		}
		next(w, r)
	}
}

func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version":  Version,
		"accounts": h.cfg.Pool.List(),
	})
}

// ---------------------------------------------------------------------------
// 模型映射
// ---------------------------------------------------------------------------

// mapModel 将客户端传入的 model 映射为 config_name（SPEC §4.5）：
//
//	"glm-5.2"（config_name）        → 直接转发
//	"glm-5.2__dev"（内部名）        → 去掉后缀映射回 config_name
//	"auto" / ""                     → 默认模型
//	其他未知                        → 400
func (h *Handler) mapModel(model string) (string, error) {
	model = strings.TrimSpace(model)
	if model == "" || model == "auto" {
		return h.cfg.DefaultModel, nil
	}
	// 去掉内部名后缀（__dev / __max 等）
	base := model
	if i := strings.Index(model, "__"); i >= 0 {
		base = model[:i]
	}
	if h.knownModel(base) {
		return base, nil
	}
	// 宽松匹配：下划线 → 横线，大小写不敏感（deepseek_v4_pro → DeepSeek-V4-Pro）
	norm := normalizeModelName(base)
	if h.knownModel(norm) {
		return norm, nil
	}
	return "", fmt.Errorf("unknown model %q", model)
}

// normalizeModelName 将下划线命名的内部名归一化为 config_name 风格（横线分隔）。
func normalizeModelName(s string) string {
	parts := strings.Split(s, "_")
	for i, p := range parts {
		if p == "" {
			continue
		}
		parts[i] = strings.ToUpper(p[:1]) + strings.ToLower(p[1:])
	}
	return strings.Join(parts, "-")
}

// namespace 内部名 → config_name 归一化映射（下划线 → 横线）。

// knownModel 判断 model 是否在动态/静态模型表中。
//
// 禁止任何网络 IO：菜单拉取已移入后台定时任务（RunModelsRefresher）与
// /v1/models 的过期触发。聊天热路径只读内存，1.5.9（2026-10-22 事故复盘）：
// 此前每 1h TTL 过期后的首个聊天请求会同步拉一次菜单，出口抖动时全体卡
// ~10 秒、失败还临时回退静态表（缺 glm 家族别名）→ 秒回 400 unknown model。
func (h *Handler) knownModel(model string) bool {
	for _, m := range h.acceptListNoFetch() {
		if m["id"] == model {
			return true
		}
	}
	return false
}

// 静态 SOLO 模型表（仅用户可见官方/别名兜底，不含自定义与内部模型；动态拉取失败时回退）。
//
// 2026-10-22 追加：OpenAI 风格别名 5 条（ll 上 ch18 渠道投放的稳定名单）。
// 上游 SOLO 接受这些：历史 roster 长期成员；冷启动/菜单空时兜底表若缺它们，
// glm/mimo/deepseek 系请求会被 mapModel 秒拒（unknow model）——1.5.8 事故
// （出口抖动窗口）就是静态兜底表缺名造成的。别名最终是否可用仍由上游裁决，
// 这里只决定「要不要把请求送出去」。
var staticModels = []map[string]any{
	// ---- Trae CN 3.4.46 (1.107.1) 内置模型清单（按 solo_agent / agent / solo_coder 实测对齐）----
	{"id": "doubao-seed-2.2-turbo", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 1000000},
	{"id": "Doubao-Seed-2.1-Turbo", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "Doubao-Seed-2.1-Pro", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "Doubao-Seed-Code", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "Doubao-Seed-2.0-Code", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "seed-code-pro-0430", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "Kuka-T", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072}, // Coze-2.2-Turbo
	{"id": "deepseek-v4.1-flash-1214", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "deepseek-v4.1-flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "DeepSeek-V4-Pro-Official", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "DeepSeek-V4-Flash-Official", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "DeepSeek-V4-Pro", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "DeepSeek-V4-Flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "DeepSeek-V3.1", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k3.2-flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k3.1-pro-highspeed", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k3.1-pro", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k3", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k2.7-code", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k2.6", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "kimi-k2.5", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5.4", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5.3", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5.3-flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5.3-flashx", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5.2", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5.1", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5v-turbo", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5-turbo", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "glm-5", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "minimax-m4-highspeed", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "minimax-m4", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "minimax-m3.1-flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "minimax-m3", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "minimax-m2.7", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "minimax-m2.5", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "mimo-v2.6-pro", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "mimo-v2.6-flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "step-5-preview", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "qwen4-max", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "qwen3.8-flash", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "qwen3.8-max", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "qwen-3.7-plus", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "qwen-3.6-plus", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "qwen-3.5", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "seed-2.1-pro-evolving", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
	{"id": "Doubao-Seed-Evolving", "object": "model", "created": 1753600000, "owned_by": "trae-solo", "context_length": 131072},
}

const (
	modelMenuFreshFor        = 30 * time.Second
	modelMenuPollInterval    = time.Minute
	modelMenuRefreshTimeout  = 60 * time.Second
	modelMenuOnDemandTimeout = 10 * time.Second
)

var dynamicModelsCache struct {
	sync.RWMutex
	ids     []upstream.ModelInfo
	fetched time.Time
}

type modelRefreshFlight struct {
	done chan struct{}
	n    int
	err  error
}

type modelRefreshGate struct {
	mu       sync.Mutex
	inFlight *modelRefreshFlight
}

var modelsRefreshGate modelRefreshGate

func (g *modelRefreshGate) start() (*modelRefreshFlight, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.inFlight != nil {
		return g.inFlight, false
	}
	f := &modelRefreshFlight{done: make(chan struct{})}
	g.inFlight = f
	return f, true
}

func (g *modelRefreshGate) finish(f *modelRefreshFlight, n int, err error) {
	f.n = n
	f.err = err
	g.mu.Lock()
	if g.inFlight == f {
		g.inFlight = nil
	}
	g.mu.Unlock()
	close(f.done)
}

func (f *modelRefreshFlight) wait(ctx context.Context) (int, error) {
	select {
	case <-f.done:
		return f.n, f.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// cachedModelInfos 读缓存里的动态菜单（只读，无 IO）。
func cachedModelInfos() []upstream.ModelInfo {
	dynamicModelsCache.RLock()
	out := dynamicModelsCache.ids
	dynamicModelsCache.RUnlock()
	return out
}

func modelMenuFresh(now time.Time) bool {
	dynamicModelsCache.RLock()
	defer dynamicModelsCache.RUnlock()
	return len(dynamicModelsCache.ids) > 0 &&
		!dynamicModelsCache.fetched.IsZero() &&
		now.Sub(dynamicModelsCache.fetched) < modelMenuFreshFor
}

// acceptListNoFetch 当前可接受模型（OpenAI 格式）：缓存菜单优先；冷启动缓存为空
// → staticModels 静态兜底（含 glm 家族 OpenAI 别名，见该表头注释）。
func (h *Handler) acceptListNoFetch() []map[string]any {
	if infos := cachedModelInfos(); len(infos) > 0 {
		out := make([]map[string]any, 0, len(infos))
		for _, mi := range infos {
			entry := map[string]any{
				"id":             mi.ID,
				"object":         "model",
				"created":        1753600000,
				"owned_by":       "trae-solo",
				"context_length": mi.ContextWindow,
			}
			if entry["context_length"] == 0 {
				entry["context_length"] = 131072
			}
			out = append(out, entry)
		}
		return out
	}
	return staticModels
}

func (h *Handler) models(w http.ResponseWriter, r *http.Request) {
	h.ensureModelsFresh(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   h.acceptListNoFetch(),
	})
}

func (h *Handler) ensureModelsFresh(ctx context.Context) {
	if modelMenuFresh(time.Now()) || ctx.Err() != nil {
		return
	}
	rctx, cancel := context.WithTimeout(ctx, modelMenuOnDemandTimeout)
	defer cancel()
	if _, err := h.refreshModelMenuContext(rctx); err != nil {
		log.Printf("models menu on-demand refresh failed (keep serving stale/static menu): %v", err)
	}
}

func (h *Handler) doRefreshModelMenu(ctx context.Context) (int, error) {
	acct := h.cfg.Pool.Pick()
	if acct == nil {
		return 0, fmt.Errorf("no healthy account to fetch the model menu")
	}
	infos, err := h.cfg.Upstream.FetchModelsContext(ctx, acct)
	if err != nil {
		return 0, fmt.Errorf("fetch models: %w", err)
	}
	if len(infos) == 0 {
		return 0, fmt.Errorf("fetch models: empty roster from upstream")
	}
	dynamicModelsCache.Lock()
	old := dynamicModelsCache.ids
	dynamicModelsCache.ids = infos
	dynamicModelsCache.fetched = time.Now()
	dynamicModelsCache.Unlock()
	if len(infos) != len(old) {
		log.Printf("models menu refreshed: %d model(s) (was %d)", len(infos), len(old))
	} else {
		log.Printf("models menu refreshed: %d model(s)", len(infos))
	}
	return len(infos), nil
}

// refreshModelMenu 同步拉一次菜单；已有一轮在飞时等待其结果。
func (h *Handler) refreshModelMenu() (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), modelMenuRefreshTimeout)
	defer cancel()
	return h.refreshModelMenuContext(ctx)
}

func (h *Handler) refreshModelMenuContext(ctx context.Context) (int, error) {
	f, owner := modelsRefreshGate.start()
	if !owner {
		return f.wait(ctx)
	}
	n, err := h.doRefreshModelMenu(ctx)
	modelsRefreshGate.finish(f, n, err)
	return n, err
}

func (h *Handler) tryRefreshModelMenu(ctx context.Context) (bool, int, error) {
	f, owner := modelsRefreshGate.start()
	if !owner {
		return false, 0, nil
	}
	n, err := h.doRefreshModelMenu(ctx)
	modelsRefreshGate.finish(f, n, err)
	return true, n, err
}

// RunModelsRefresher 启动立即拉取一次，之后每分钟刷新；聊天热路径保持零菜单 IO。
func (h *Handler) RunModelsRefresher(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	log.Printf("models menu refresher: initial refresh, then every %v", modelMenuPollInterval)
	run := func() {
		rctx, cancel := context.WithTimeout(ctx, modelMenuRefreshTimeout)
		defer cancel()
		if _, err := h.refreshModelMenuContext(rctx); err != nil && ctx.Err() == nil {
			log.Printf("models menu refresh failed (keep serving stale menu): %v", err)
		}
	}
	run()
	ticker := time.NewTicker(modelMenuPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
		}
	}
}

// modelRate 返回模型的官方消耗倍率（get_detail_param 的 consumption_rate）；
// 上游未下发（0）或模型未知时返回 1。只读菜单缓存（零网络 IO；菜单由后台定时
// /面板手动刷新维护）。旧口径的「查不到就现拉一次」在聊天热路径上会卡请求，
// 已随 1.5.9 菜单架构改版移除。
func (h *Handler) modelRate(model string) float64 {
	for _, mi := range cachedModelInfos() {
		if mi.ID == model {
			if mi.Rate > 0 {
				return mi.Rate
			}
			return 1
		}
	}
	return 1
}

// ---------------------------------------------------------------------------
// chat
// ---------------------------------------------------------------------------

// modelFunction 返回模型所属的上游聊天 function；未知模型回落默认 solo_work_lite。
func modelFunction(model string) string {
	for _, mi := range cachedModelInfos() {
		if mi.ID == model && strings.TrimSpace(mi.Function) != "" {
			return mi.Function
		}
	}
	return upstream.Function
}

// setModelInBody 将 body 中 model/function 字段替换为路由目标，并返回改写后的 body。
func setModelInBody(body []byte, configName, function string) []byte {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body
	}
	obj["model"] = configName
	if strings.TrimSpace(function) == "" {
		function = upstream.Function
	}
	obj["function"] = function
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}

// modelSupportsThinking 模型是否支持思考（batch 菜单 reasoning_effort_config）；
// 模型未知/菜单未下发 → true（保守透传，不误剥）。
func modelSupportsThinking(model string) bool {
	for _, mi := range cachedModelInfos() {
		if mi.ID == model {
			return mi.SupportThinking
		}
	}
	return true
}

// stripReasoningParams 对不支持思考的模型剥掉 reasoning_effort / reasoning_effort_level，
// 防上游 400 把调用方参数问题记成账号错误（2026-10-25 门控）。
func stripReasoningParams(body []byte) []byte {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body
	}
	changed := false
	for _, k := range []string{"reasoning_effort", "reasoning_effort_level", "reasoning"} {
		if _, ok := obj[k]; ok {
			delete(obj, k)
			changed = true
		}
	}
	if !changed {
		return body
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}

func (h *Handler) chatCompletions(w http.ResponseWriter, r *http.Request) {
	maxBody := int64(h.cfg.MaxBodyMB) << 20
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", "read body: "+err.Error())
		return
	}
	if int64(len(body)) > maxBody {
		writeOpenAIError(w, http.StatusRequestEntityTooLarge, "request_too_large",
			fmt.Sprintf("request body exceeds %dMB limit", h.cfg.MaxBodyMB))
		return
	}
	var peek struct {
		Stream   bool          `json:"stream"`
		Model    string        `json:"model"`
		User     string        `json:"user"`
		Messages []peekMessage `json:"messages"`
	}
	_ = json.Unmarshal(body, &peek)

	configName, err := h.mapModel(peek.Model)
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	// 会话粘性键：同一会话固定同一账号，上游提示词缓存才能跨轮命中。
	// new-api 不透传 X-Token-Name，只能从请求内容派生（见 sticky.go）。
	stickyKey := conversationKey(configName, peek.User, peek.Messages)
	// 模型级挂死熔断（fast-fail）：该模型最近反复「出口故障/上游黑溺」时，
	// 直接 503 让调用方秒切模型/渠道，不再陪上游黑洞干等 2~4 分钟 transport 超时。
	if h.hangBlocked(configName) {
		log.Printf("chat fast-fail: %s in hang hold", configName)
		writeOpenAIError(w, http.StatusServiceUnavailable, "model_temporarily_down",
			"model "+configName+" is currently unstable upstream (repeated stalls); retry later or switch model")
		return
	}
	if !modelSupportsThinking(configName) {
		body = stripReasoningParams(body)
	}
	body = setModelInBody(body, configName, modelFunction(configName))
	// 系统提示词策略：统一注入固定的 Trae 风格提示词（单一 system，不叠加），
	// 让上游看到的请求前缀稳定 → 提示词缓存可跨请求命中 + 指纹一致。
	body = applyPromptPolicy(body, h.cfg.Prompt, h.cfg.DataDir)
	// 第二层：黑名单指纹清洗（demote 降级块/对话内容里的已知模板句），默认开启。
	if h.cfg.SanitizeFingerprints {
		body = SanitizeRequestBody(body)
	}

	// 使用日志：每笔请求一条（成功/失败都记），官方倍率 → 相对消耗
	start := time.Now()
	rate := h.modelRate(configName)
	var recUID string
	var recUsage map[string]any
	var recContent, recReasoning strings.Builder
	// 可观测性（2026-12-11）：终态原因 / 首字节耗时 / 尝试次数。
	// 以前只能靠 error 文本反推故障类型，无法按 prompt 规模或终态原因告警。
	var recTerminalReason string
	var recFirstByteMs int64
	recUpstreamURL := h.cfg.Upstream.AgentHost + upstream.EpChat
	recAttempts := 0
	// transientErrs 收集本次请求的**瞬时故障**（传输错误等中间态）。
	//
	// 2026-12-11（review P1#4）：之前中间态就直接 record()，而重试成功后
	// 终态又 record() 一次 → **一次请求写两行 usage.jsonl**，
	// usage/图表/attempts 统计全部失真（且与「一次请求一行」的声明不符）。
	//
	// 现在：中间态只累积到这里，最终那一行 record() 时合并进去
	//（保留「出口/网络故障」分类词，面板 errs 透视仍能筛到，不丢可观测性）。
	var transientErrs []string
	// lastFailReason 本次请求**最后一次尝试失败**的原因（header_timeout /
	// transport_error / rate_limited / upstream_5xx …）。
	//
	// 2026-12-11 review 四次复查：之前轮换预算耗尽时**重新推断**原因
	// （只对 lastErr 做 isHeaderTimeout），但线上第二次重试失败的实际错误是
	// `context deadline exceeded`（ctx 先于 ResponseHeaderTimeout 掐断）——
	// 匹配不到 → 真实原因仍被覆盖成 rotate_exhausted。
	//
	// 正确做法：**失败时就记下来**，break 时直接用，不再猜。
	var lastFailReason string
	noteFail := func(reason string) {
		recTerminalReason = reason
		lastFailReason = reason
	}
	record := func(status, errMsg string) {
		if len(transientErrs) > 0 {
			joined := strings.Join(transientErrs, "; ")
			if errMsg != "" {
				errMsg = joined + " | 最终: " + errMsg
			} else {
				errMsg = joined
			}
		}
		p, comp, total, cRead, cCreate := parseTokenUsage(recUsage)
		h.usage.Add(UsageEntry{
			TS:               time.Now().UnixMilli(),
			UID:              recUID,
			Model:            configName,
			Stream:           peek.Stream,
			Status:           status,
			Error:            errMsg,
			PromptTokens:     p,
			CompletionTokens: comp,
			TotalTokens:      total,
			CacheRead:        cRead,
			CacheCreation:    cCreate,
			Rate:             rate,
			Cost:             round2(float64(total) * rate),
			DurationMs:       time.Since(start).Milliseconds(),
			TerminalReason:   recTerminalReason,
			FirstByteMs:      recFirstByteMs,
			Attempts:         recAttempts,
		})
		// 调用明细存档（30 天）：上游请求参数（保结构截断）+ 返回内容 + 系统提示词
		respUsage := recUsage
		if respUsage != nil {
			respUsage = upstream.NormalizeUsage(respUsage)
		}
		// 归档字段截断（2026-10-18 收紧）：明细均行曾经 ~200KB、单日 510MB；
		// 明细演化成「图表数据源」后有全扫暴行风险，正文/推理/系统词改保守上限。
		h.details.Add(CallDetail{
			TS:                time.Now().UnixMilli(),
			UID:               recUID,
			Model:             configName,
			UpstreamURL:       recUpstreamURL,
			RequestBody:       archiveBody(upstream.PrepareBody(body)),
			SystemPrompt:      truncateStr(extractSystemPrompt(body), 8<<10),
			ResponseContent:   truncateStr(recContent.String(), 16<<10),
			ResponseReasoning: truncateStr(recReasoning.String(), 6<<10),
			Usage:             respUsage,
			Status:            status,
			Error:             errMsg,
			DurationMs:        time.Since(start).Milliseconds(),
		})
	}

	tried := map[string]bool{}
	var lastErr error
	var hangNoted bool           // 本请求是否已给模型挂死观察窗记过一笔（双账号同轮失败只计一次）
	var canceled bool            // 下游客户端已断开（context canceled）：不是出口故障，不惩罚账号/不熔断
	var headerTimeoutRetries int // 首字节超时后的同账号重试次数（保缓存不换号）
	var serverErrorRetries int   // 上游 5xx 后的同账号重试次数（服务端过载，换号无用）

	// 流式请求：先把 SSE 头 + 首个心跳注释发给客户端，再进轮换。
	// 之后上游首字节慢（120s 头等待悬挂）时客户端已拿 200 且线上有心跳流动，
	// 不再空等/断连；轮换与重试对客户端不可见，终态失败走流内 error 事件。
	// sw != nil 即「头已提交」，此后不得再发非 SSE 响应（401/413 等早校验在此前已完成）。
	var sw *heartbeatWriter
	var heartbeatDone chan struct{}
	if peek.Stream {
		if fl, ok := w.(http.Flusher); ok && fl != nil {
			h := w.Header()
			h.Set("Content-Type", "text/event-stream")
			h.Set("Cache-Control", "no-cache")
			h.Set("Connection", "keep-alive")
			h.Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			sw = &heartbeatWriter{w: w, fl: fl}
			_, _ = sw.Write([]byte(": ping\n\n"))
			sw.Flush()
			heartbeatDone = make(chan struct{})
			var hbWG sync.WaitGroup
			hbWG.Add(1)
			go func() {
				defer hbWG.Done()
				runHeartbeat(sw, heartbeatDone)
			}()
			defer func() {
				close(heartbeatDone)
				hbWG.Wait()
			}()
		}
	}
	var rotateDeadline time.Time
	if sw != nil {
		rotateDeadline = time.Now().Add(h.rotateBudget)
	}
	// relayDeadline：**所有尝试共享**的总耗时上限（非流式也适用）。
	// 之前非流式路径完全没有预算约束，会无限轮换；流式也只有 rotateBudget
	// （且 rotateBudget 曾与下游 new-api 的 RELAY_TIMEOUT 冲突）。
	// relayBudget 必须 < 下游 new-api 的 RELAY_TIMEOUT，否则下游先断、
	// 终态帧发不出去（2026-12-11 review）。
	relayDeadline := time.Now().Add(h.relayBudget)

	for i := 0; i < h.cfg.MaxRotate; i++ {
		if clientGone(r) {
			// 客户端在轮换间隙断开：立即止损，后面的尝试只会拿着已取消的 ctx 秒失败。
			lastErr = r.Context().Err()
			canceled = true
			break
		}
		if !rotateDeadline.IsZero() && time.Now().After(rotateDeadline) {
			// ⚠️ 2026-12-11 线上实拍：这里原本**直接覆盖** lastErr →
			// 客户端只看到「rotation budget exhausted」，把真正的「上游等头超时」
			// 掩盖了。实拍数据：attempts=2 fbm=162s dur=480s，实际是
			// 「首次等头超时(280s) + 同号重试也超时(162s)」。
			//
			// 现在：**保留真实原因**（放前面），只把预算耗尽作为补充信息。
			// 且原因**直接用 lastFailReason**（失败时已记下），不再从 lastErr
			// 字符串推断 —— ctx deadline 超时（重试时常见）与 ResponseHeaderTimeout
			// 是两种不同的错误文本，字符串匹配必漏。
			if lastErr == nil {
				lastErr = fmt.Errorf("upstream slow episode: rotation budget (%v) exhausted before any upstream data", h.rotateBudget)
				recTerminalReason = "rotate_exhausted"
			} else {
				lastErr = fmt.Errorf("%w（轮换预算 %v 已耗尽，仍未拿到任何上游数据）", lastErr, h.rotateBudget)
				// 主因是上一次尝试失败的原因；预算耗尽只是结果。
				if lastFailReason != "" {
					recTerminalReason = lastFailReason
				} else {
					recTerminalReason = "rotate_exhausted"
				}
			}
			log.Printf("chat rotation: budget exhausted (%.0fs), stop rotating; lastErr=%v", h.rotateBudget.Seconds(), lastErr)
			break
		}
		acct := h.cfg.Pool.PickSticky(stickyKey, tried)
		if acct == nil {
			// 注意：只在**还没记录过原因**时写 no_account——
			// 限流/5xx 等已在各自分支设过更精确的原因，不应被这里覆盖
			//（2026-12-11 review P1#6）。
			if recTerminalReason == "" {
				recTerminalReason = "no_account"
			}
			break
		}
		tried[acct.UID] = true
		recUID = acct.UID
		// stickyRetry：首字节超时后对**同一账号**重试的次数（见下方首字节超时分支）。
		// 重试前把该账号从 tried 里摘掉，使 PickSticky 能再次选中它（换号会丢缓存）。
		retrySameAcct := false

		// token 临近过期 → 先 refresh（持锁重查，避免并发重复轮换；失败冷却换号）
		refreshed, err := h.cfg.Upstream.RefreshTokenIfNeeded(acct, h.cfg.RefreshSkew)
		if err != nil {
			lastErr = err
			var ue *upstream.Error
			switch {
			case errors.As(err, &ue) && ue.Kind == upstream.ErrSessionDead:
				// 2026-12-11 review 六次复查：refresh 失败分支也必须记原因，
				// 否则全部账号 refresh 失败时 recTerminalReason 留空
				// → 最终被 no_account 兜底覆盖成 no_healthy_account（错误原因）。
				noteFail("session_dead")
				h.cfg.Pool.Disable(acct.UID, "refresh session dead")
			case upstream.IsTransportError(err):
				// 刷新走同一个出口，传输层失败同样不算账号错误。
				noteFail("transport_error")
				log.Printf("refresh uid=%s: 出口/网络故障（不计账号错误）: %v", acct.UID, shortErr(err))
				h.cfg.Pool.NoteTransportError(acct.UID, h.cfg.TransportCooldown, "刷新 token 出口故障: "+shortErr(err))
				// 瞬时故障：累积到 transientErrs（**不单独落 usage 行**，
				// 否则重试成功后会有两行；见 record() 的说明）。
				transientErrs = append(transientErrs, "出口/网络故障（刷新token）: "+shortErr(err))
				log.Printf("chat_stream uid=%s: 出口/网络故障（刷新token）: %v", acct.UID, shortErr(err))
			default:
				noteFail("token_refresh_failed")
				h.cfg.Pool.Cooldown(acct.UID, pool.CoolErr, h.cfg.ErrCooldown, "refresh: "+err.Error())
			}
			continue
		}
		if refreshed {
			_ = acct.SaveAtomic()
		}

		// 首字节耗时测量点：从发起上游请求到拿到响应头（或超时）。
		// ChatStream 内部已完成建连+首字节等待，这里取调用前后的差值即可。
		// 每次尝试用**剩余总预算**做 ctx deadline：保证「单次尝试 + 全部轮换」
		// 不会超过 relayBudget，也就不会超过下游 new-api 的 RELAY_TIMEOUT
		// （2026-12-11 review：之前最坏 900s 会被下游硬断，终态发不出去）。
		attemptCtx := r.Context()
		var cancelAttempt context.CancelFunc
		// 每次尝试的 ctx 超时 = **剩余总预算**（不再用 headerTimeout 夹取！）。
		//
		// ⚠️ 2026-12-11 review 二次复查 P0#2：
		// 之前这里写的是 `attemptQuota = headerTimeout(280s)`，
		// 而 attempt ctx 覆盖的是**整个 body 读取**（不只是等响应头），
		// 于是：
		//   - 一个 duration=395s 的正常长流被等头超时拦腰截断
		//     （README 写着「不限制流式响应总时长」—— 实现与文档不符）；
		//   - 「等响应头超时」与「整体请求预算」被混成一个语义。
		//
		// 正确的分工：
		//   - **等响应头**由 Transport.ResponseHeaderTimeout 管（300s，只管等头）；
		//   - **整体**（含 body 读取）由本 ctx 管，上界 = 剩余总预算（≤480s）。
		//
		// 重试窗口 = relayBudget - headerTimeout = 480-300 = 180s，
		// 覆盖实测首字节 p95=163s（review P0#3：之前统一 60s 太短，
		// 慢首字节的重试会再次失败）。
		if rem := time.Until(relayDeadline); rem > 0 {
			attemptCtx, cancelAttempt = context.WithTimeout(r.Context(), attemptTimeout(rem))
		} else {
			// 预算已尽：不再发起上游请求。
			lastErr = fmt.Errorf("relay budget (%v) exhausted before attempt", h.relayBudget)
			noteFail("relay_budget_exhausted")
			break
		}
		if cancelAttempt != nil {
			// ⚠️ 绝不能在 ChatStreamWithRateLimit 返回后立刻 cancel()！
			//
			// Go 的 request context 控制**整个 body 生命周期**（不只是建连与响应头）：
			// 提前 cancel 会让真实上游流在首块缓冲后报 `context canceled`，
			// 非流式 Aggregate 同理。2026-12-11 用**真实 httptest.Server** 复现：
			// 上游返回了 3 个 chunk，客户端收到的却是「上游流中断: context canceled」。
			// （fake RoundTripper 不模拟 ctx→body 的传导，所以之前测不出来。）
			//
			// 正确时机：body 被**读完**之后（流式 StreamWithHooks / 非流式 Aggregate
			// 都是同步消费）→ 即本次迭代结束时。Go 1.22+ 的 per-iteration defer
			// 正好在迭代结束执行，能覆盖 continue / break / return 所有路径。
			defer cancelAttempt()
		}
		// finalizeV3 统一收尾 agent-v3 响应（成功或已写入流式终态）。
		finalizeV3 := func(v3 v3AttemptOutcome, setHold bool) {
			recUpstreamURL = h.v3EndpointURL()
			if v3.firstByteMs > 0 {
				recFirstByteMs = v3.firstByteMs
			}
			recUsage = v3.usage
			if v3.content != "" {
				recContent.Reset()
				recContent.WriteString(v3.content)
			}
			if v3.reasoning != "" {
				recReasoning.Reset()
				recReasoning.WriteString(v3.reasoning)
			}
			if peek.Stream {
				if v3.canceled {
					recTerminalReason = "client_gone"
					record("canceled", "客户端断开（下游取消）: "+shortErr(v3.err))
				} else if v3.soloErr != nil && v3.soloErr.TerminalWritten {
					switch v3.soloErr.Kind() {
					case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
						recTerminalReason = "rate_limited"
					case upstream.ErrPlanLimit:
						recTerminalReason = "plan_limit"
					default:
						recTerminalReason = "upstream_business_error"
					}
					record("error", v3.streamErrMsg)
				} else if v3.err != nil {
					msg := "agent-v3 上游流中断: " + shortErr(v3.err)
					if v3.idleKilled {
						recTerminalReason = "idle_kill"
						msg = fmt.Sprintf("上游流内冻结（%v 无新事件，看门狗断流）: %v", h.cfg.StreamIdleTimeout, shortErr(v3.err))
					} else if v3.budgetHit {
						recTerminalReason = "relay_budget_exhausted"
						msg = fmt.Sprintf("请求总预算耗尽（%v）：上游流被截断: %v", h.relayBudget, shortErr(v3.err))
					} else {
						recTerminalReason = "stream_error"
					}
					record("error", msg)
					if sw != nil {
						writeSSETerminalError(sw, msg, configName, terminalErrorCode(recTerminalReason))
					}
				} else {
					if setHold {
						h.setV3Hold(acct.UID, time.Now())
					}
					recTerminalReason = "ok"
					h.cfg.Pool.NoteSuccess(acct.UID)
					record("ok", "")
				}
				h.noteModelOK(configName)
				return
			}
			if setHold {
				h.setV3Hold(acct.UID, time.Now())
			}
			recTerminalReason = "ok"
			h.cfg.Pool.NoteSuccess(acct.UID)
			record("ok", "")
			h.noteModelOK(configName)
			writeJSON(w, http.StatusOK, v3.respJSON)
		}

		writeV3RequestRefusal := func(v3 v3AttemptOutcome) {
			recUpstreamURL = h.v3EndpointURL()
			recTerminalReason = "upstream_business_error"
			msg := fmt.Sprintf("agent-v3 request rejected (http %d): %s", v3.status, strings.TrimSpace(string(v3.body)))
			record("error", msg)
			if sw != nil {
				writeSSETerminalError(sw, msg, configName, "invalid_request")
			} else {
				writeOpenAIError(w, v3.status, "invalid_request", msg)
			}
		}

		v3RetryBeforeOutput := func(se *upstream.SOLOStreamError) bool {
			switch se.Kind() {
			case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
			default:
				return false
			}
			if i+1 >= h.cfg.MaxRotate {
				return false
			}
			if !rotateDeadline.IsZero() && time.Now().After(rotateDeadline) {
				return false
			}
			return h.cfg.Pool.HasAvailable(tried)
		}

		// 若配置为 always 或该账号仍处于 1 小时 v3_hold 期，优先走 create_agent_task。
		if h.isOnV3(acct.UID, time.Now()) {
			v3 := h.attemptAgentV3(attemptCtx, r, acct, body, configName, peek.Stream, sw, w, v3RetryBeforeOutput)
			recAttempts++
			if v3.firstByteMs > 0 {
				recFirstByteMs = v3.firstByteMs
			}
			if v3.handled {
				finalizeV3(v3, true)
				return
			}
			if v3.requestRefused {
				writeV3RequestRefusal(v3)
				return
			}
			if v3.canceled {
				canceled = true
				lastErr = v3.err
				break
			}
			if !v3.skipped {
				lastErr = v3.err
				if v3.err != nil && upstream.IsTransportError(v3.err) {
					noteFail("transport_error")
					h.cfg.Pool.NoteTransportError(acct.UID, h.cfg.TransportCooldown, "agent-v3 出口故障: "+shortErr(v3.err))
				} else if v3.status >= 400 {
					kind := upstream.Classify(v3.status, string(v3.body))
					switch kind {
					case upstream.ErrPlanLimit:
						noteFail("plan_limit")
						h.cfg.Pool.Cooldown(acct.UID, pool.CoolPlan, h.cfg.PlanCooldown, "plan 权益不足")
					case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
						noteFail("rate_limited")
						h.cfg.Pool.Cooldown(acct.UID, pool.CoolErr, h.cfg.SoftCooldown, fmt.Sprintf("agent-v3 限流 %d", v3.status))
					case upstream.ErrSessionDead:
						noteFail("session_dead")
						h.cfg.Pool.Disable(acct.UID, "session dead")
					case upstream.ErrServer:
						noteFail("upstream_5xx")
						h.cfg.Pool.NoteUpstreamOverload(acct.UID, h.cfg.SoftCooldown, fmt.Sprintf("agent-v3 %d", v3.status))
					default:
						h.cfg.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
					}
				} else if v3.soloErr != nil {
					noteFail("rate_limited")
					h.handleStreamError(acct.UID, v3.soloErr, "")
				}
				continue
			}
			// v3.skipped（如外链图片或上传失败）：保持 v3Hold 不变，仅本轮回落 llm_utils_chat。
		}

		upstreamStart := time.Now()
		rc, status, respBody, terr, rl := h.cfg.Upstream.ChatStreamWithRateLimit(attemptCtx, acct, body)
		recFirstByteMs = time.Since(upstreamStart).Milliseconds()
		recAttempts++
		if terr != nil {
			lastErr = terr
			if clientGone(r) {
				// 下游断开（客户端超时/主动取消）→ context canceled 不是出口故障：
				// 不隔离账号、不轮换、不计模型挂死熔断（2026-11-12 误熔断实证）。
				canceled = true
				break
			}
			if upstream.IsTransportError(terr) {
				// 出口/网络故障（代理不可达、连接被重置、畸形响应…）不是账号的问题：
				// 不累计 errCount（否则出口抖一下就把好账号冷却甚至禁用），只把该出口临时隔离，
				// 本次请求靠 tried 换号继续。
				// 例外：等待响应头超时。它发生在上游已建连、正在预填大上下文时，
				// 是「上游慢」而非「出口坏」；隔离出口会让超时风暴把全部账号摘掉，
				// 直接变成 all accounts unavailable（2026-11-13 实证）。
				//
				// 「等头超时」有两种形态（2026-12-11 review 二次复查）：
				//   ① Transport.ResponseHeaderTimeout → "awaiting response headers"；
				//   ② attempt ctx 的 deadline —— 重试时剩余预算(≈180s) < 等头超时(300s)，
				//      ctx 会先掐 → "context deadline exceeded"。
				// 两者语义一致（上游没在预算内给出响应头），都要走「可重试、
				// 不隔离出口」的分支；否则重试时的预算耗尽会被误判成出口坏了，
				// 把账号的出口隔离 5 分钟（雪上加霜）。
				ctxHeaderTimeout := attemptCtx.Err() == context.DeadlineExceeded
				if isHeaderTimeout(terr) || ctxHeaderTimeout {
					noteFail("header_timeout")
					// 首字节超时 = 上游在预填大上下文时慢（不是出口坏、不是账号坏）。
					//
					// 关键：换号在这里是**负作用**——Trae 的提示词缓存按账号隔离，
					// 换号 = 缓存全冷 = 下一个账号要全量预填 = 更慢 = 更容易再超时。
					// 所以首字节超时优先**同账号重试**（缓存仍在，可能直接命中）。
					//
					// 同号重试上限 1 次：第一次 300s 没拿到首字节，第二次大概率同样；
					// 再给一次机会是为了盖住「CDN 边缘节点偶发排队」这种瞬时抖动
					// （实测上游 volc-dcdn 在繁忙时会对同一请求先吐 504，CDN 抖动是随机的）。
					// 第二次仍超时 → 放弃同号重试，交给轮换换号（换号至少能躲开死出口）。
					if stickyKey != "" && headerTimeoutRetries < maxStickyRetries {
						headerTimeoutRetries++
						retrySameAcct = true
						// 从 tried 摘除 → PickSticky 会再次优先返回这个 sticky 账号
						delete(tried, acct.UID)
						log.Printf("chat_stream uid=%s: 首字节超时，**同账号重试**（%d/%d，保 Trae 提示词缓存，不换号）: %v",
							acct.UID, headerTimeoutRetries, maxStickyRetries, shortErr(terr))
					} else {
						log.Printf("chat_stream uid=%s: 首字节超时（上游预填慢，不隔离出口）: %v", acct.UID, shortErr(terr))
					}
				} else {
					noteFail("transport_error")
					log.Printf("chat_stream uid=%s: 出口/网络故障（不计账号错误）: %v", acct.UID, shortErr(terr))
					h.cfg.Pool.NoteTransportError(acct.UID, h.cfg.TransportCooldown, "出口/网络故障: "+shortErr(terr))
				}
				// 瞬时故障：累积到 transientErrs（不单独落 usage 行，见 record() 说明）。
				//
				// 注：等头超时也计入（粗分类沿用既有行为，面板 errs 透视按
				// 「出口/网络故障」筛传输类问题）；精确区分靠 terminal_reason
				// （header_timeout vs transport_error），面板可据此细分。
				transientErrs = append(transientErrs, "出口/网络故障: "+shortErr(terr))
				log.Printf("chat_stream uid=%s: 出口/网络故障: %v", acct.UID, shortErr(terr))
				// 模型级挂死观察窗：每请求记一笔（传输故障按请求去重，避免双账号
				// 同轮双计；账号轮换对「上游管道黑溺」无解，跨请求累计到阈值即熔断）。
				// 只收「挂死型」故障（超时/等首字节超时）：握手 EOF、连接被拒这类
				// 快速失败由轮换即时消化，不该把整模型 503 五分钟（2026-11-12 实证）。
				if !hangNoted && isStallErr(terr) {
					hangNoted = true
					h.noteModelHang(configName)
				}
			} else {
				h.cfg.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
			}
			if retrySameAcct {
				continue
			}
			continue
		}
		if status >= 400 {
			kind := upstream.Classify(status, string(respBody))
			// 限流信息（Retry-After / 业务码 4011·4008 / 解析出的冷却时长）。
			// 2026-12-11：限流类错误与「服务端过载（5xx）」必须分开处理：
			//   - 5xx：服务端过载 → 保留粘性 + 同号重试（换号=缓存冷=更慢）；
			//   - 429/4011/4008：**账号级不可用** → 硬冷却到恢复时刻，
			//     期间不得选中（否则其他会话会继续打到被限流的账号）。
			switch kind {
			case upstream.ErrPlanLimit:
				noteFail("plan_limit")
				h.cfg.Pool.Cooldown(acct.UID, pool.CoolPlan, h.cfg.PlanCooldown, "plan 权益不足")
				lastErr = &upstream.Error{Kind: kind, Status: status, Msg: string(respBody)}
				continue
			case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
				// Trae CN 自 2026-12-21 起对 llm_utils_chat 返回端点级 4011/U002（常为 HTTP 403），
				// 自动切同一账号的 agent-v3（create_agent_task）重试，成功后保持 1 小时优先路由。
				if h.agentV3Enabled() && is4011Refusal(status, string(respBody)) {
					log.Printf("chat_stream uid=%s: llm_utils_chat 4011/access_rejected (http %d)，尝试切换 agent-v3 (create_agent_task)", acct.UID, status)
					v3 := h.attemptAgentV3(attemptCtx, r, acct, body, configName, peek.Stream, sw, w, v3RetryBeforeOutput)
					if !v3.skipped {
						recAttempts++
					}
					if v3.handled {
						finalizeV3(v3, true)
						return
					}
					if v3.requestRefused {
						writeV3RequestRefusal(v3)
						return
					}
					if v3.canceled {
						canceled = true
						lastErr = v3.err
						break
					}
					if !v3.skipped && v3.err != nil {
						log.Printf("chat_stream uid=%s: agent-v3 fallback failed (status=%d): %v", acct.UID, v3.status, v3.err)
					}
				}
				// 限流：按上游告知的时长冷却（解析不出则兜底 1 分钟）。
				// 冷却期间该账号**不可用**（不是软冷却）——用户要求「429 就是不可用」。
				cooldown := time.Duration(rl.CooldownSec) * time.Second
				if cooldown <= 0 {
					cooldown = time.Duration(upstream.RateLimitDefaultSec) * time.Second
				}
				noteFail("rate_limited")
				reason := fmt.Sprintf("限流 %d（冷却 %s）", status, cooldown.Round(time.Second))
				if is4011Refusal(status, string(respBody)) {
					reason = fmt.Sprintf("端点拦截/4011 %d（冷却 %s）", status, cooldown.Round(time.Second))
				}
				log.Printf("chat_stream uid=%s: %s body=%s", acct.UID, reason,
					truncateStr(strings.TrimSpace(string(respBody)), 200))
				// 硬冷却（until）→ 该账号在恢复前不会被选中（含粘性）。
				h.cfg.Pool.Cooldown(acct.UID, pool.CoolErr, cooldown, reason)
				lastErr = &upstream.Error{
					Kind: kind, Status: status, Msg: string(respBody),
					RetryAfterSec: rl.RetrySec, ResetAtUnixSec: rl.ResetAtUnixSec,
				}
				continue
			case upstream.ErrSessionDead:
				noteFail("session_dead")
				h.cfg.Pool.Disable(acct.UID, "session dead")
				lastErr = &upstream.Error{Kind: kind, Status: status, Msg: string(respBody)}
				continue
			case upstream.ErrNotFound:
				// 404 短冷却不累计 errCount（防雪崩）；同样按「账号级不可用」处理。
				noteFail("upstream_404")
				h.cfg.Pool.Cooldown(acct.UID, pool.CoolErr, h.cfg.SoftCooldown, "upstream 404")
				lastErr = &upstream.Error{Kind: kind, Status: status, Msg: string(respBody)}
				continue
			default:
				// 上游 5xx（ErrServer）是**上游服务端过载**，不是账号的问题。
				//
				// 2026-12-11 线上实测：上游前置是火山 CDN（volc-dcdn），源站繁忙时
				// 直接吐 504 HTML 错误页。这是 Trae 侧的容量问题，与账号健康度无关。
				//
				// 原实现在这里 NoteError（连续 3 次 → 账号冷却 10min）会造成正反馈：
				//   上游 504 → NoteError → 账号冷却 → healthy() 判否 → PickSticky 丢失
				//   → 会话粘性断链 → 换号 → Trae 提示词缓存全冷 → 预填更慢
				//   → 更容易 504 → 账号再被 NoteError …
				// 结果是偶发的上游抖动被放大成成片的「all accounts unavailable」，
				// 而账号本身完全健康（只是被误伤）。
				//
				// 修法：5xx 走 NoteTransportError（只把该出口/账号短暂摘除，不累计
				// errCount、不触发 10min 硬冷却），保住粘性 → 保住缓存 → 预填快 →
				// 自然少超时。errCount 只留给「账号真的坏了」的场景（会话失效/权益不足）。
				if kind == upstream.ErrServer {
					noteFail("upstream_5xx")
					log.Printf("chat_stream uid=%s: 上游 5xx (%d，服务端过载，**同账号重试**保缓存): %s",
						acct.UID, status, truncateStr(strings.TrimSpace(string(respBody)), 200))
					h.cfg.Pool.NoteUpstreamOverload(acct.UID, h.cfg.SoftCooldown,
						fmt.Sprintf("upstream %d（服务端过载）", status))
					// 关键（2026-12-11 review）：选号后 handler 立即 tried[uid]=true，
					// 而 PickSticky/pickBy 都会跳过 tried 里的账号 → 软冷却账号根本
					// 不会被重新选中 → **单账号时直接 503**。
					// 所以重试前必须 delete(tried, uid)，让 PickSticky 再次选中它。
					//
					// 为何重试而不是换号：5xx 是服务端过载，换账号绕不开（同源站），
					// 且换号 = Trae 提示词缓存全冷 = 预填更慢 = 更容易再 504。
					if serverErrorRetries < maxServerErrorRetries {
						serverErrorRetries++
						delete(tried, acct.UID)
					}
				} else {
					h.cfg.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
				}
				lastErr = &upstream.Error{Kind: kind, Status: status, Msg: string(respBody)}
				continue
			}
		}
		// 上游流内「读空闲看门狗」：大 context / 后端劣化会进入头已到、SSE 无事件的
		// 冻结态（生产实测 code=2001 挂 44 分钟、空心流 1256s）。120s 无字节即断流
		// 记 error，不给它挂到天荒地老（正常长响应逐字节重置计时，不受影响）。
		var idleW *idleWatchReader
		if h.cfg.StreamIdleTimeout > 0 {
			idleW = newIdleWatchReader(rc, h.cfg.StreamIdleTimeout)
			rc = idleW
		}
		if peek.Stream {
			// 流内业务错误（1005 plan/5xx 等）→ 冷却账号，错误信息注入 SSE。
			// sw（互斥包装）同时被心跳 goroutine 使用，避免与 chunk 写交错。
			var streamErrMsg string
			// soloErr 捕获上游业务错误结构体指针：upstream 层写完终态帧后会把
			// TerminalWritten 置真（回调在写帧**之前**触发，所以只能在
			// StreamWithHooks 返回后读这个字段）。
			// 为真时 handler **不得再写**终态，否则下游收到两帧错误 + 两个 [DONE]
			// （2026-12-11 实测复现）。
			var soloErr *upstream.SOLOStreamError
			// 4011/4008 若在写出任何正文 chunk 前到达：
			//   - 若为 4011 且启用了 agent-v3，优先抑制终态帧并在同账号上切 create_agent_task 重试；
			//   - 否则若仍有健康账号与轮换预算，抑制终态帧并换号重试。
			retryBeforeOutput := func(se *upstream.SOLOStreamError) bool {
				switch se.Kind() {
				case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
				default:
					return false
				}
				if se.Code == 4011 && h.agentV3Enabled() {
					return true
				}
				if i+1 >= h.cfg.MaxRotate {
					return false
				}
				if !rotateDeadline.IsZero() && time.Now().After(rotateDeadline) {
					return false
				}
				return h.cfg.Pool.HasAvailable(tried)
			}
			var capturedStreamErr *upstream.SOLOStreamError
			streamErr := upstream.StreamWithHooksRetry(sw, rc, configName, func(se *upstream.SOLOStreamError) {
				capturedStreamErr = se
				if se.Code == 4011 && h.agentV3Enabled() {
					soloErr = se
					streamErrMsg = fmt.Sprintf("code=%d %s", se.Code, se.Msg)
					return
				}
				h.handleStreamError(acct.UID, se, rl.RetryAfterHeader)
				soloErr = se
				streamErrMsg = fmt.Sprintf("code=%d %s", se.Code, se.Msg)
			}, func(m map[string]any) { recUsage = m }, func(delta map[string]any) {
				if c, ok := delta["content"].(string); ok {
					recContent.WriteString(c)
				}
				if r, ok := delta["reasoning_content"].(string); ok {
					recReasoning.WriteString(r)
				}
			}, retryBeforeOutput)
			rc.Close()
			var retryErr *upstream.SOLOStreamError
			if streamErr != nil && errors.As(streamErr, &retryErr) && !retryErr.TerminalWritten {
				if retryErr.Code == 4011 && h.agentV3Enabled() {
					log.Printf("chat_stream uid=%s: 流内 4011（未输出正文），同账号尝试 agent-v3 (create_agent_task)", acct.UID)
					v3 := h.attemptAgentV3(attemptCtx, r, acct, body, configName, true, sw, w, v3RetryBeforeOutput)
					if !v3.skipped {
						recAttempts++
					}
					if v3.handled {
						finalizeV3(v3, true)
						return
					}
					if v3.requestRefused {
						writeV3RequestRefusal(v3)
						return
					}
					if v3.canceled {
						canceled = true
						lastErr = v3.err
						break
					}
					// agent-v3 未成功接管：补记原有 4011 硬冷却。
					h.handleStreamError(acct.UID, capturedStreamErr, rl.RetryAfterHeader)
				}
				// 未写任何 chunk、也未写终态：丢弃本号残留的尝试级产出，换号续跑。
				noteFail("rate_limited")
				lastErr = retryErr
				recContent.Reset()
				recReasoning.Reset()
				recUsage = nil
				log.Printf("chat_stream uid=%s: 流内限流 %s（未输出正文），换号重试（attempt %d/%d）",
					acct.UID, streamErrMsg, i+1, h.cfg.MaxRotate)
				if cancelAttempt != nil {
					cancelAttempt()
				}
				continue
			}
			// 若已输出过正文后才遇到 4011（未走 retryBeforeOutput），补记冷却。
			if soloErr != nil && soloErr.TerminalWritten && soloErr.Code == 4011 && h.agentV3Enabled() {
				h.handleStreamError(acct.UID, soloErr, rl.RetryAfterHeader)
			}
			// 流读取中断要落账并给终态（此前 err 被丢弃：上游冻结/断连会静默记成
			// "ok" + 0 token——「空心流」假阳性，正是 2026-10-22 复盘的实证之一）。
			canceledStream := false
			switch {
			case streamErr != nil && clientGone(r):
				// 下游断开导致的读/写失败：不是上游流故障，单独记「客户端取消」。
				canceledStream = true
				recTerminalReason = "client_gone"
				record("canceled", "客户端断开（下游取消）: "+shortErr(streamErr))
			case idleW != nil && idleW.Killed() && streamErr != nil:
				recTerminalReason = "idle_kill"
				streamErrMsg = fmt.Sprintf("上游流内冻结（%v 无新事件，看门狗断流）: %v", h.cfg.StreamIdleTimeout, shortErr(streamErr))
			case streamErr != nil:
				// 读 body 阶段的 ctx 超时 = **总预算耗尽**（不是上游流中断）。
				//
				// 2026-12-11 review 二次复查 P0#2：attempt ctx 的 deadline 现在管的是
				// **整个 body 读取**（不再只管等响应头）。所以流中途的 ctx 超时
				// 意味着「本请求用完了总预算」，应报 relay_budget_exhausted，
				// 而不是含糊的「上游流中断」（后者会被误归类为上游故障）。
				if attemptCtx.Err() == context.DeadlineExceeded {
					recTerminalReason = "relay_budget_exhausted"
					streamErrMsg = fmt.Sprintf("请求总预算耗尽（%v）：上游流被截断: %v",
						h.relayBudget, shortErr(streamErr))
				} else {
					recTerminalReason = "stream_error"
					streamErrMsg = "上游流中断: " + shortErr(streamErr)
				}
			}
			if canceledStream {
				// 连接已死，终态写不出去，直接收尾。
			} else if soloErr != nil && soloErr.TerminalWritten {
				// 上游业务错误帧的终态已由 upstream 层写入（标准 chunk + error 对象 +
				// [DONE]）。这里只落账，**不再写**终态（否则下游收到重复终态）。
				//
				// 终态原因要区分限流（2026-12-11 review P0#3）：
				// 4011（频率超限）/4008（配额耗尽）是**限流**，不是泛泛的「业务错误」，
				// 否则面板/告警无法把限流与 1005 权益不足分开统计。
				switch soloErr.Kind() {
				case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
					recTerminalReason = "rate_limited"
				case upstream.ErrPlanLimit:
					recTerminalReason = "plan_limit"
				default:
					recTerminalReason = "upstream_business_error"
				}
				record("error", streamErrMsg)
			} else if streamErrMsg != "" {
				record("error", streamErrMsg)
				if sw != nil {
					// 流头已提交：终态以流内 error 事件 + [DONE] 收尾（客户端可见失败）。
					// code 用真实原因（recTerminalReason），不从文本推断。
					writeSSETerminalError(sw, streamErrMsg, configName, terminalErrorCode(recTerminalReason))
				}
			} else {
				recTerminalReason = "ok"
				h.cfg.Pool.NoteSuccess(acct.UID)
				record("ok", "")
			}
			h.noteModelOK(configName)
			return
		}
		resp, err := upstream.Aggregate(rc, configName)
		rc.Close() // 已完全消费，立即释放上游连接（防轮转 continue 泄漏 body）
		if err != nil {
			if clientGone(r) {
				record("canceled", "客户端断开（下游取消）: "+shortErr(err))
				return
			}
			// 看门狗断流（非流式大响应中途冻结）→ 视作出口故障：换号重试不受
			// 「业务流错误不轮换」限制，且不累计账号错误。
			if idleW != nil && idleW.Killed() {
				// 非流式大响应中途冻结 → 同样要记原因（否则落到 no_account）。
				noteFail("idle_kill")
				lastErr = fmt.Errorf("上游流内冻结（看门狗断流，%v 无新数据）", h.cfg.StreamIdleTimeout)
				h.cfg.Pool.NoteTransportError(acct.UID, h.cfg.TransportCooldown, "上游流内冻结: "+shortErr(lastErr))
				continue
			}
			// 流内业务错误（如 1005 plan 权益不足）→ 冷却账号并轮转下一账号。
			var se *upstream.SOLOStreamError
			if errors.As(err, &se) {
				lastErr = err
				switch se.Kind() {
				case upstream.ErrPlanLimit:
					noteFail("plan_limit")
					h.cfg.Pool.Cooldown(acct.UID, pool.CoolPlan, h.cfg.PlanCooldown, "plan 权益不足")
				case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
					// 非流式路径遇到 4011 时同样先同账号切 agent-v3 重试，成功后记住 1 小时。
					if se.Code == 4011 && h.agentV3Enabled() {
						log.Printf("chat uid=%s: 非流式 4011，同账号尝试 agent-v3 (create_agent_task)", acct.UID)
						v3 := h.attemptAgentV3(attemptCtx, r, acct, body, configName, false, nil, w, nil)
						if !v3.skipped {
							recAttempts++
						}
						if v3.handled {
							finalizeV3(v3, true)
							return
						}
						if v3.requestRefused {
							writeV3RequestRefusal(v3)
							return
						}
						if v3.canceled {
							canceled = true
							lastErr = v3.err
							break
						}
					}
					// 非流式路径也会遇到 4011/4008（上游用 200 + event:error 回）。
					noteFail("rate_limited")
					rl := upstream.RateLimitForBizCode(se.Code, "", time.Now())
					cd := time.Duration(rl.CooldownSec) * time.Second
					if cd <= 0 {
						cd = time.Duration(upstream.RateLimitDefaultSec) * time.Second
					}
					h.cfg.Pool.Cooldown(acct.UID, pool.CoolErr, cd,
						fmt.Sprintf("限流 %d（冷却 %s）", se.Code, cd.Round(time.Second)))
				default:
					noteFail("upstream_business_error")
					h.cfg.Pool.NoteError(acct.UID, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
				}
				continue
			}
			writeOpenAIError(w, http.StatusBadGateway, "upstream_parse", err.Error())
			return
		}
		h.cfg.Pool.NoteSuccess(acct.UID)
		if u, ok := resp["usage"].(map[string]any); ok {
			recUsage = u
		}
		// 非流式：抓返回正文供调用明细存档
		if choices, ok := resp["choices"].([]any); ok && len(choices) > 0 {
			if ch, ok := choices[0].(map[string]any); ok {
				if msg, ok := ch["message"].(map[string]any); ok {
					if c, ok := msg["content"].(string); ok {
						recContent.WriteString(c)
					}
					if r, ok := msg["reasoning_content"].(string); ok {
						recReasoning.WriteString(r)
					}
				}
			}
		}
		recTerminalReason = "ok" // 与流式成功路径保持一致（此前非流式漏设 → usage 里 reason=null）
		record("ok", "")
		h.noteModelOK(configName)
		writeJSON(w, http.StatusOK, resp)
		return
	}
	if canceled {
		record("canceled", "客户端断开（下游取消）: "+shortErr(lastErr))
		return
	}
	// 终态消息前缀按**真实原因**给。
	//
	// 2026-12-11 review 六次复查：之前一律写
	// 「all accounts unavailable (cooling/disabled)」，但 header_timeout /
	// transport_error 时账号其实是**健康的**（没被冷却/禁用），
	// 那句话会把排障引向「账号池」而不是「上游慢/出口故障」——
	// 线上 7m20s 那次误导就是这么来的。
	var msg string
	switch recTerminalReason {
	case "header_timeout":
		msg = "upstream slow: no response header within budget"
	case "transport_error":
		msg = "upstream unreachable (transport error)"
	case "upstream_5xx":
		msg = "upstream server error (5xx)"
	case "rate_limited":
		msg = "upstream rate limited"
	case "no_account", "":
		msg = "all accounts unavailable (cooling/disabled)"
	default:
		msg = "upstream request failed"
	}
	if lastErr != nil {
		msg += ": " + lastErr.Error()
	}
	record("error", msg)
	// 写给客户端的消息与 usage 保持一致（都含瞬时故障链路）。
	//
	// 2026-12-11：之前只 merge 在 record() 内部（usage.jsonl 有），
	// 而写给客户端的 msg 不含 → 客户端看到的只有笼统的最终原因。
	//
	// 注意不能直接改 msg 再 record()——record() 内部也会合并 transientErrs，
	// 那样会**合并两次**（usage 里出现两遍「| 最终:」）。
	clientMsg := msg
	if len(transientErrs) > 0 {
		clientMsg = strings.Join(transientErrs, "; ") + " | 最终: " + msg
	}
	if sw != nil {
		// SSE 头已提交：终态以流内 error 事件 + [DONE] 收尾（客户端全程保持在线）。
		writeSSETerminalError(sw, clientMsg, configName, terminalErrorCode(recTerminalReason))
		return
	}
	// 非流式：错误码同样按真实原因给，不再固定 no_healthy_account
	// （2026-12-11 review 四次复查：固定值会把 header_timeout / rate_limited
	// 全报成「无账号可用」，客户端无法分流处理）。
	code := terminalErrorCode(recTerminalReason)
	if code == "upstream_error" && recTerminalReason == "" {
		code = "no_healthy_account" // 真正无号可用且没有更精确原因时的兼容值
	}
	writeOpenAIError(w, http.StatusServiceUnavailable, code, clientMsg)
}

const (
	hangWindow    = 10 * time.Minute // 出口故障计窗
	hangThreshold = 2                // 窗内两笔**独立请求**都挂死 → 熔断（单次抖动不熔断，下一笔成功即清零）
	hangHold      = 5 * time.Minute  // 熔断保持时长（到期自动放行试恢复）
)

// noteModelHang 该模型发生一笔出口/网络故障（每请求至多记一笔）。窗内达到阈值 →
// 熔断保持期开启（后续该模型请求入口快速失败，不再陪上游黑洞干等 transport 超时）。
func (h *Handler) noteModelHang(model string) {
	h.hangMu.Lock()
	defer h.hangMu.Unlock()
	now := time.Now()
	hits := h.hangHits[model][:0]
	for _, t := range h.hangHits[model] {
		if now.Sub(t) < hangWindow {
			hits = append(hits, t)
		}
	}
	hits = append(hits, now)
	h.hangHits[model] = hits
	if len(hits) >= hangThreshold {
		h.hangUntil[model] = now.Add(hangHold)
		if len(hits) == hangThreshold { // 只在跨阈值瞬打一行，保持期内不刷屏
			log.Printf("chat hang guard: %s fast-fail engaged for %v (%d upstream stalls within %v)",
				model, hangHold, len(hits), hangWindow)
		}
	}
}

// noteModelOK 模型成功一笔 → 清观察窗与熔断（恢复信号）。
func (h *Handler) noteModelOK(model string) {
	h.hangMu.Lock()
	defer h.hangMu.Unlock()
	delete(h.hangHits, model)
	delete(h.hangUntil, model)
}

// hangBlocked 该模型是否处于挂死熔断保持期。
func (h *Handler) hangBlocked(model string) bool {
	h.hangMu.Lock()
	defer h.hangMu.Unlock()
	until, ok := h.hangUntil[model]
	return ok && !until.IsZero() && time.Now().Before(until)
}

// adminModelsRefresh POST /admin/api/models/refresh：面板「立即刷新」按钮。
// 同步拉一次菜单；并发已在飞 → 202 busy（前台秒回，不打断正在进行的拉取）。
func (h *Handler) adminModelsRefresh(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), modelMenuRefreshTimeout)
	defer cancel()
	started, n, err := h.tryRefreshModelMenu(ctx)
	if !started {
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "busy", "message": "menu refresh already in progress"})
		return
	}
	if err != nil {
		log.Printf("admin models refresh failed (keep serving stale menu): %v", err)
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"status":  "error",
			"message": "菜单拉取失败（原菜单继续生效）: " + err.Error(),
			"count":   len(cachedModelInfos()),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "ok",
		"count":       n,
		"fetched_at":  time.Now().Format(time.RFC3339),
		"menu_source": menuSourceLabel(),
	})
}

// menuSourceLabel 当前菜单来源：dynamic（后台/手动拉取过）或 static（冷启动兜底）。
func menuSourceLabel() string {
	if len(cachedModelInfos()) > 0 {
		return "dynamic"
	}
	return "static"
}

// handleStreamError 流式响应中的上游业务错误 → pool 冷却状态机。
// 1005 plan 权益不足 → 长冷却；其余（5xx/参数错误等）→ 累计错误冷却。
// handleStreamError 处理上游**流内**业务错误（event:error）的账号侧策略。
//
// 2026-12-11（review P0#3）：之前只区分 plan 权益不足，其余一律 NoteError
// （连续 3 次才硬冷却 10min）。这让**流内的 4011/4008 限流几乎无效**：
//   - SOLO 的限流错误是 **HTTP 200 + event:error**（不是 4xx），
//     走不到 handler 里 `status >= 400` 的限流分支；
//   - 4011（频率超限）/4008（配额耗尽）只被 NoteError 记一笔，
//     账号仍会被粘性选中继续打 → 限流正反馈。
//
// 现在：4011/4008 按上游告知的时长**硬冷却**（恢复前不可用，含粘性）。
//
// retryAfterHeader：HTTP 响应头的 Retry-After 原文（流内错误只有头里有恢复时长）。
func (h *Handler) handleStreamError(uid string, se *upstream.SOLOStreamError, retryAfterHeader string) {
	switch se.Kind() {
	case upstream.ErrPlanLimit:
		h.cfg.Pool.Cooldown(uid, pool.CoolPlan, h.cfg.PlanCooldown, "plan 权益不足")
	case upstream.ErrSoftRate, upstream.ErrQuotaExhausted:
		// 限流（4011 频率超限 / 4008 配额耗尽）：按上游给的时长硬冷却。
		rl := upstream.RateLimitForBizCode(se.Code, retryAfterHeader, time.Now())
		cooldown := time.Duration(rl.CooldownSec) * time.Second
		if cooldown <= 0 {
			cooldown = time.Duration(upstream.RateLimitDefaultSec) * time.Second
		}
		reason := fmt.Sprintf("限流 %d（冷却 %s）", se.Code, cooldown.Round(time.Second))
		log.Printf("chat_stream uid=%s: 流内限流 → %s", uid, reason)
		h.cfg.Pool.Cooldown(uid, pool.CoolErr, cooldown, reason)
	default:
		h.cfg.Pool.NoteError(uid, h.cfg.ErrThreshold, h.cfg.ErrCooldown)
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// openAIErrorType 按状态码映射 OpenAI 错误 type（规范枚举）：
// 400/401/404 类请求问题 → invalid_request_error；429 → rate_limit_error；
// 5xx/其余 → api_error。恒为 api_error 会让按 error.type 分流的 SDK 误判类别。
func openAIErrorType(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusNotFound,
		http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return "invalid_request_error"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	default:
		return "api_error"
	}
}

func writeOpenAIError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    openAIErrorType(status),
			"code":    code,
		},
	})
}

// clientGone 下游客户端是否已断开（请求上下文取消/超时）。
// 用户主动停止、客户端超时、nginx/服务端关停都会让 r.Context() 进入 Done 态；
// 由此产生的 context canceled 必须与「出口/网络故障」区分开，否则会把好账号
// 连续隔离、甚至把模型熔断 5 分钟（2026-11-12 生产误熔断复盘）。
func clientGone(r *http.Request) bool {
	return r.Context().Err() != nil
}

// isHeaderTimeout 是否为「等待上游响应头超时」（Transport.ResponseHeaderTimeout）。
// 这类错误说明连接已建立、上游正在预填；账号/出口本身没坏，不应做出口隔离。
func isHeaderTimeout(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "awaiting headers") || strings.Contains(msg, "awaiting response headers")
}

// isStallErr 传输故障是否属于「挂死型」（等首字节超时、读写超时、上下文超时）。
// 握手 EOF / 连接被拒这类快速失败会由轮换即时消化，不参与模型级挂死熔断，
// 否则一阵出口抖动（如 TLS 握手 EOF）就会把整模型 503 五分钟。
func isStallErr(err error) bool {
	if err == nil {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, m := range []string{"timeout", "deadline exceeded", "awaiting response headers"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}
