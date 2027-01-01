// headers.go SOLO 三类请求头：对话（SOLOHeaders）/ ug（UgHeaders）/ oauth（OAuthHeaders）。
package upstream

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"os"
	"strings"

	"trae2api-web/internal/auth"
)

const clientUA = "Trae/" + IdeVersion

// ugUserAgent UG 通道 UA。真实客户端 UG 请求走 Electron net.fetch（iCubeBaseTTNetService），
// UA 是 Chromium 形态（Electron 39.2.7 / Chromium 142，aha manifest appVersion=0.1.64），
// 而非 SOLO 通道的 Trae/x 短 UA——旧实现发 Trae/0.1.52 与真实客户端指纹不符。
const ugUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
	"(KHTML, like Gecko) TRAE SOLO CN/" + AppVersion + " Chrome/142.0.0.0 Electron/39.2.7 Safari/537.36"

// SOLOHeaders 设置 llm_utils_chat / get_detail_param 所需的 SOLO 专属头。
// 规则来自 SPEC §1 SOLO headers（实测必须）。
func SOLOHeaders(req *http.Request, a *auth.Auth, stream bool) {
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	req.Header.Set("User-Agent", "TraeClient/TTNet")
	at := a.JWT() // 读锁快照，防与 RefreshToken 写并发竞态
	req.Header.Set("Authorization", "Cloud-IDE-JWT "+at)
	req.Header.Set("X-Cloudide-Token", at)
	req.Header.Set("X-Ide-Token", at)
	if a.UID != "" {
		req.Header.Set("X-Uid", a.UID)
	}
	req.Header.Set("X-App-Id", AppID)
	req.Header.Set("X-App-Version", SoloAppVersion)
	req.Header.Set("X-Ide-Version", SoloAppVersion)
	req.Header.Set("X-Ide-Version-Code", SoloVersionCode)
	req.Header.Set("X-App-Version-Code", SoloVersionCode)
	req.Header.Set("X-Ide-Version-Type", "stable")
	req.Header.Set("X-Plugin-Channel", "stable_cn")
	req.Header.Set("X-Device-Type", "windows")
	req.Header.Set("X-OS-Version", OSVersion)
	req.Header.Set("X-Device-Brand", DeviceBrand)
	req.Header.Set("X-Device-Cpu", DeviceCPU)
	req.Header.Set("Request-Traffic-Type", "prod")
	req.Header.Set("X-User-Region", "CN")
	req.Header.Set("X-Harness", "1")
	req.Header.Set("X-Bridge-Transport", "aha")
	// 追踪头（2026-10-25 真机原生日志 add_header 实录对齐）：
	//   x-custom-trace-id: <hex32>（trace 值本体）
	//   x-flow-traceparent: 04-<trace32>-<span16>-01（真机版本前缀是 04，非 W3C 标准 00）
	// 真机不发标准 traceparent / x-request-id，这里同样只发真机形态。
	// 生成失败就省略，不阻塞请求。
	if tb := make([]byte, 16); fillRand(tb) == nil {
		trace := hex.EncodeToString(tb)
		sb := make([]byte, 8)
		if fillRand(sb) == nil {
			req.Header.Set("X-Custom-Trace-Id", trace)
			req.Header.Set("X-Flow-Traceparent", "04-"+trace+"-"+hex.EncodeToString(sb)+"-01")
		}
	}
	if a.MachineID != "" {
		req.Header.Set("X-Machine-Id", a.MachineID)
	}
	if a.DeviceID != "" {
		req.Header.Set("X-Device-Id", a.DeviceID)
	}
}

// ugDeviceIDOverride TW2A_UG_DEVICE_ID：强制 UG 通道（签到/积分）使用的 x-device-id。
// 背景（2026-10-01 实测）：上游 claim 校验「设备须已注册 + 每设备每日一次（跨账号）」；
// 随机 hex32 设备号必被 9074「当前参与用户太多」（通用反滥用文案）拒绝，
// 换真实客户端注册过的设备号（16 位纯数字）即通过（code=0）。
// 共用一个注册设备号时，当日首个 claim 成功，其余账号返回 9095
// 「当前设备今日已经签到」（调度器按已签到处理）。优先级高于 auth 文件的 deviceId。
func ugDeviceIDOverride() string {
	return strings.TrimSpace(os.Getenv("TW2A_UG_DEVICE_ID"))
}

// fillRand rand.Read 的错误折叠封装（追踪头属锦上添花，失败即省略）。
func fillRand(b []byte) error {
	_, err := rand.Read(b)
	return err
}

// uuidV4 从 16 随机字节构造 UUID v4 字符串。
func uuidV4(b []byte) string {
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// ExchangeV3Headers ExchangeToken v3 的请求头（2026-10-25 真机抓包实录对齐）：
// UA 为 Chromium 形态（同 UG 通道，非 SOLO 短 UA）；携带当前（旧）access token 于
// X-Cloudide-Token；附 x-request-id（UUID v4）与 x-tt-trace-id（TTNet 00- 形态）。
// accessToken 由调用方直接传字段值——本函数只在 refreshLocked 写锁语境下调用，
// 禁止在此取 a.mu（锁升级死锁，2026-10-25 实测）。
// 真机另有 x-helios/x-medusa 反滥用签名（MSSdk 生成，无法复刻）——实测缺失不阻断
// 请求（合成探针与 legacy 同样错误码），失败由 v3→legacy 兜底覆盖。
func ExchangeV3Headers(req *http.Request, accessToken string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", ugUserAgent)
	if accessToken != "" {
		req.Header.Set("X-Cloudide-Token", accessToken)
	}
	if b := make([]byte, 16); fillRand(b) == nil {
		req.Header.Set("X-Request-Id", uuidV4(b))
		if tb := make([]byte, 16); fillRand(tb) == nil {
			if sb := make([]byte, 8); fillRand(sb) == nil {
				req.Header.Set("X-Tt-Trace-Id", "00-"+hex.EncodeToString(tb)+"-"+hex.EncodeToString(sb)+"-01")
			}
		}
	}
}

// UgHeaders 设置签到/积分（api.trae.cn）所需头。
// 协议逆向自 TRAE SOLO CN 0.1.64 主进程（resources/app/out/main.js）：
// UG 请求的应用层头 = cb()（Content-Type + Authorization）+ fb()（5 个设备头），
// 共 7 个，经 Electron net.fetch 原样透传。真实客户端不发 X-Machine-Id /
// X-User-Region / X-Cloudide-Token，这里不再多发（v1.1.3 及之前多发头属指纹偏离）。
// X-Device-Id 优先取 TW2A_UG_DEVICE_ID（注册设备号），否则用 auth 文件的
// deviceId（登录流程生成，未在上游注册——claim 会被 9074 拒绝）。
func UgHeaders(req *http.Request, a *auth.Auth) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Cloud-IDE-JWT "+a.JWT()) // 读锁快照
	did := ugDeviceIDOverride()
	if did == "" {
		did = a.DeviceID
	}
	if did != "" {
		req.Header.Set("X-Device-Id", did)
	}
	req.Header.Set("X-Device-Brand", DeviceBrand) // commonParams.device_model
	req.Header.Set("X-Device-Type", DeviceOSName) // commonParams.os_name
	req.Header.Set("X-OS-Version", OSVersion)     // commonParams.os_version
	req.Header.Set("X-App-Version", AppVersion)   // commonParams.app_version
	req.Header.Set("User-Agent", ugUserAgent)
}

// OAuthHeaders 设置 ExchangeToken / GetUserInfo 所需头（无签名，仅 UA）。
func OAuthHeaders(req *http.Request) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", clientUA)
}
