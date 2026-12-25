<div align="center">

<img src="./docs/logo.svg" alt="trae2api-web logo" width="110" height="110" />


# trae2api-web

**TRAE SOLO 逆向工程服务 · OpenAI 兼容 API · 可视化账号管理面板**

[![Go Version](https://img.shields.io/badge/Go-1.22+-00ADD8?style=flat-square&logo=go&logoColor=white)](https://golang.org/)
[![Docker Ready](https://img.shields.io/badge/Docker-Ready-2496ED?style=flat-square&logo=docker&logoColor=white)](https://www.docker.com/)
[![OpenAI Compatible](https://img.shields.io/badge/API-OpenAI%20Compatible-412991?style=flat-square&logo=openai&logoColor=white)](https://platform.openai.com/)
[![Web Admin](https://img.shields.io/badge/Web%20Admin-Built--in-10b981?style=flat-square)](http://localhost:7864/admin)
[![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

</div>

---

> 基于上游 [https://github.com/Sliverkiss/traework2api](https://github.com/Sliverkiss/traework2api) 改进。
> 
## 概述

`trae2api-web` 是一个将 TRAE SOLO 对话通道包装为标准 OpenAI 协议（`/v1/chat/completions` 与 `/v1/models`）的高性能反向代理服务。基于纯 Go 标准库构建，具备极低资源消耗与高并发处理能力。

本项目内置了轻量级 Web 控制台，支持多账号凭证管理、额度监控、自动化轮换保活以及开箱即用的一键网页登录闭环。

## 核心特性

- **OpenAI 协议兼容**：提供标准 `/v1/chat/completions`（支持流式 Streaming 与非流式）与 `/v1/models` 端点，无缝接入 NextChat、Chatbox、Claude Code、Cline 等客户端。
- **可视化 Web 管理控制台**：内置轻量 Web 界面（`GET /admin`），实时展示账号配额（剩余/已用/总量）、签到状态与健康度，支持多账号并发查询与自动刷新。
- **凭证全生命周期管理**：提供 Web 凭证导入、软启停开关、昵称修改、删除及一键 Web 登录闭环（无需手动抓包或提取 Token）。
- **多账号智能调度池**：基于账号可用积分降序挑选，自动处理 1005、429、401、5xx 等异常状态，支持动态冷却与故障自动轮转。
- **自动化运维与保活**：每日定时自动签到，并在 Token 过期前 24 小时自动预刷新与原子落盘，保障长周期稳定可用。
- **新模型支持**：同步支持 glm-5.3、glm-5.2 等新版模型调度，适配最新协议版本。
- **多 function 模型菜单与路由**（v1.7.8 起）：按 Trae 客户端真实 11 个 function 分组拉取并去重合并（加锁/需升级模型保留），`/v1/models` 30 秒内直接返回、过期同步刷新，后台每分钟刷新；聊天按模型所属 function 路由，不再统一写死 `solo_work_lite`。v1.7.10 起按上游字段动态过滤，仅保留用户可见官方聊天模型，`/v1/models` 与面板倍率表同源。
- **内置登录页（可选）**：设 `TW2A_ADMIN_PASSWORD` 后，控制台先出登录页（会话 Cookie 7 天），`/admin/api/*` 读写全部要登录；Bearer API Key 通道保留给脚本。不设则保持原有行为。
- **控制台 UI/UX 全面重构**（v1.7.11 起）：账号列表前置为核心视图，顶部提供 4 项全局 KPI 概览、待处理签到提醒条与搜索/状态筛选；行内高频操作与「更多 ▾」菜单分离，支持直接修改备注昵称与点击复制 UID；顶部 API Key 抽屉按需折叠，全局改用非阻塞 Toast 通知与二次确认弹窗；额度卡片新增可用比例进度条与排序筛选；使用分析修复 SVG 图例裁切、排行榜扩为全宽展示、「使用明细」默认展示全部并保留翻页折叠状态、支持 Tab 化调用详情与一键复制。
- **agent-v3 自动回退通道**（v1.8.0 起）：针对 Trae CN 对旧端点 `llm_utils_chat` 的端点级 `4011` / `access_rejected [U002]` 拦截（`magpie-community/plugins#2836`），默认开启 `TW2A_AGENT_V3=auto`：遇到 `4011`（HTTP 403/429/200 SSE）不立即冷却账号，自动加密切换至官方 `POST /api/agent/v3/create_agent_task`（支持流式/非流式、MCP 工具解包、多步 usage 合并、三步图片上传与 1 小时缓存），成功后为该账号记住 1 小时优先路由；新登录设备指纹对齐 15 位数字 `device_id` + 64 位 hex `machine_id`；控制台标题旁与登录页底部同步显示版本号（构建参数 `-ldflags` 注入，`/admin/session` 与 `/status` 返回）。
- **自动签到看板**：面板首页顶部实时展示今日进度、待处理警报与一键补签，点击「签到日志」弹窗可查看近 7 天日报与逐条明细（区分自动/手动）；可配 webhook 在失败时推送（企业微信/钉钉/飞书）。
- **日志保留与清理**：`usage.jsonl` / `checkin.jsonl` 默认只保留 90 天（可配），启动与每天自动裁剪；面板「使用记录 → 数据维护」可查看大小/条数/时间范围并手动清理（30 天 / 90 天 / 180 天 / 清空）。
- **每账号独立出口代理池**：集中管理若干代理（`http/https/socks5/socks5h`），账号在面板从池中选择出口；新账号自动均衡分配，重新导入/重登保留原有出口。内置「检测出口 IP / 延迟」与启动自检，出口故障只临时隔离、不惩罚账号。
- **纯净轻量**：纯 Go 标准库开发，零第三方运行时依赖，静态编译产物小巧，内存占用极低。

## 快速开始

### Docker Compose 部署（推荐）

1. **准备目录与配置文件**

```bash
mkdir -p auths data
cp .env.example .env
```

编辑 `.env` 文件，配置自定义的管理鉴权密钥：

```env
TW2A_API_KEY=your_secure_api_key
```

2. **构建并启动服务**

```bash
docker compose up -d --build
```

3. **接口健康检查与模型验证**

```bash
# 健康检查
curl http://127.0.0.1:7864/healthz

# 查看可用模型列表
curl http://127.0.0.1:7864/v1/models

# 查看账号池状态
curl http://127.0.0.1:7864/status
```

### 本地直接运行

环境要求：Go 1.22+

```bash
# 设置访问密钥
export TW2A_API_KEY="your_secure_api_key"

# 编译并启动服务
go build -o trae2api-web ./cmd/server
./trae2api-web
```

## Web 管理面板

服务启动后，访问 `http://127.0.0.1:7864/admin` 即可进入可视化管理后台：

- **账号总览**：实时查看各账号的剩余积分、配额总量、已用积分、权益包数及签到状态。
- **Web 登录闭环**：在面板点击发起登录，浏览器完成验证后回调自动回传至服务并完成 Token 换取与热加载，无需手动复制凭证。
- **凭证管理**：支持粘贴 JSON 凭证或回调链接直接导入账号，支持随时启停软开关、修改备注昵称或删除失效账号。
- **安全脱敏**：前端展示严格脱敏（仅显示前缀与长度），写操作（导入、删除、修改）均受 `TW2A_API_KEY` 保护。
- **成功/取消/失败三态**（v1.7.7 起）：客户端主动断开（用户点停止、关页面、下游 new-api 超时取消）记为 `canceled`，单独计数、**不计入失败率与错误透视**，明细里仍完整保留错误原文供排查。

### 模型菜单与 function 路由（v1.7.8 起；v1.7.9 修复大响应截断，v1.7.10 动态过滤）

- **按真实 function 拉取**：`batch_get_detail_param` 一次请求 11 个客户端 function；响应按 `function_configs[].function` 分组解析，单模型可用 `raw_chat_function` 覆盖所属分组。模型清单响应读取上限 16MB（11 分组实测约 3MB，旧 1MB 上限会截断导致整单回退）。
- **动态过滤**（v1.7.10 起）：按上游条目字段 `usage=chat_completion`、`config_switch`、`is_custom_model` / `display_config.is_custom_model`、`custom_models`、`custom_model_type`、`is_invisible_to_user` 与 `display_config.display_name` 非空筛选，不再硬编码排除名单或 `custom_model_` 前缀；`/admin/api/rates` 与 `/v1/models` 共用同一份过滤后的缓存。
- **去重与保留**：同一模型出现在多个 function 时按 `solo_work_lite > solo_agent > solo_agent_lite > solo_coder > builder > ...` 保留一个；`restricted` / `upgrade_required` 等加锁模型不丢弃。
- **实时刷新**：启动立即拉取，后台每分钟刷新；`/v1/models` 缓存超过 30s 时同步刷新（单次最多 10s），失败保留旧菜单或静态兜底。
- **聊天路由**：按模型缓存中的 function 写入上游请求，并覆盖客户端传入值；未知模型回落 `solo_work_lite`。聊天热路径仍零菜单 IO。

## 代理池（每账号独立出口）

面板「代理池」页集中管理出口代理，账号在「代理」弹窗里按名称选用（不同账号用不同出口 IP，降低风控关联）。

| 操作 | 位置 | 说明 |
|---|---|---|
| 添加 | 代理池页 | 支持 `http(s)://`、`socks5://`、`socks5h://`；添加后立即探测一次，表格马上有出口 IP |
| 批量添加 | 代理池页 | 每行一条：`名称 地址` / `名称,地址` / `名称=地址`，也可只写地址（自动命名 `代理N`）；`#` 开头为注释，失败的行走行单独报错 |
| 编辑 | 每行「编辑」 | 改**名称 / 地址 / 启用状态**；勾选「同步更新引用此代理的账号」会一并改写账号文件（不勾则那些账号继续用旧地址）。编辑时会**按需回显当前完整地址**（含凭据，仅带 API Key 可用），不用重新手打 |
| 停用 / 启用 | 每行「停用」 | 停用后**不再参与新账号自动分配**，但已在用的账号不受影响（比直接删除安全） |
| 检测 / 全部检测 | 代理池页 | 走**与真实请求完全相同的客户端构造**（`upstream.ProbeProxy`），显示真实出口 IP、延迟、健康；启动时自动自检一次，结果落盘 `proxies.json`，重启后仍可见 |
| 删除 | 每行「删除」 | 确认框会提示有多少账号在引用；已引用账号仍继续用原地址 |
| 指定账号出口 | 账号行「代理」 | 选池内名称（含出口 IP、已停用标记），或填自定义地址；留空 = 直连 |
| 自动分配 | 导入 / 网页登录时 | 未指定出口时从池里挑**被引用最少的已启用**代理；同一账号重新导入/重登会**保留**原出口 |

面板「账号」页还会直接显示每个账号的**出口代理名**与**最近签到结果**（哪个号今天没签一目了然）。

行为细节：

- 设备注册（`device_register`）与后续请求走**同一个出口 IP**，避免「注册 IP ≠ 使用 IP」被风控。
- 出口/网络故障（代理不可达、连接被重置、畸形响应等）**不会**累计账号错误次数，只把该出口临时隔离 5 分钟并从选号中摘掉；任一成功请求立即恢复。
- 下游客户端断开（主动取消 / 客户端超时）按「客户端取消」**单独落账**：不隔离账号、不计模型挂死熔断、不再按出口故障重复轮换（2026-11-12 生产复盘：巨型 prompt 预填被客户端 120s 超时打断，曾连锁把 4 个账号全部隔离并触发整模型 5 分钟 503）。
- 代理地址 scheme 的校验规则与传输层完全一致（`upstream.ValidProxyScheme`），不会出现「保存成功但实际静默直连」。
- 全局兜底：环境变量 `TW2A_PROXY_URL`（账号未配 `proxyUrl` 时生效，优先级低于账号自身配置）。

### 会话粘性与大上下文超时（v1.7.3 起）

- **会话粘性选号**：同一会话（`model` + `user` + 首条非 system 消息指纹）在 30 分钟空闲窗口内
  固定复用同一账号；账号冷却/禁用/出口隔离/本轮已重试时自动换号并更新绑定。目的：让上游
  提示词缓存跨轮命中。2026-11-13 复盘：Trae 通道 65% 的连续调用在换号，`cache_read` 全为 0，
  400K+ 上下文每轮全量预填，是 121s 首字节超时的主要来源（WB 粘性 91%，p90 仅 11-15s）。
  （v1.7.4：粘性窗口 30min → 4h；且**仅软冷却**的账号仍可被粘性选中，见下。）
- **首字节超时默认 300s**：`TW2A_TIMEOUT_SECONDS` 现在对**直连和代理账号同时生效**
  （此前代理路径重建 transport 时写死 120s，配置被静默忽略）。该值只限制「等响应头」
  （`Transport.ResponseHeaderTimeout`），**不限制拿到响应头之后的流式响应总时长**。
  （v1.7.4 一度改成 150s，v1.7.5 改回 280s、1.7.6 再调到 300s——150s 引用的是**总耗时** p99 而不是
  首字节耗时，会误杀 p95 以上的成功请求；详见下节「预算与超时」的生产实测数据。）
- **首字节超时不再隔离出口**：等待响应头超时说明连接已建立、上游正在预填，属于「上游慢」
  而非「出口坏」；仍落错误账，但不把账号移出选号池，避免超时风暴导致全部账号不可用。
  连接被拒、TLS 握手失败等真正的出口故障仍按 5 分钟隔离处理。

### 上游过载与流式终态（v1.7.5 起）

针对 2026-12-11 线上「new-api 报 `json: cannot unmarshal string into Go value of type
dto.ChatCompletionsStreamResponse`」的完整修复（根源在本项目，new-api 侧**不改**）：

- **终态帧不再发裸字符串**：SSE 终态发**两帧**：
  1. 一个**标准 `chat.completion.chunk`**，错误信息放 `delta.content`、`finish_reason` 置 `stop`；
  2. 一个 OpenAI **error 对象**；
  3. 末帧 `data: [DONE]`（**唯一**，不重复）。
  原因：下游 new-api 的流扫描器对每行 `data:` 无条件反序列化进
  `dto.ChatCompletionsStreamResponse`（该结构体**无 error 字段**），
  裸字符串必然解析失败并把真实原因掩盖成二次错误；而 error 对象虽能解析，
  new-api **不认它是错误**（只看 choices），会把失败记成「空回复成功」。
  加一帧标准 chunk 后：new-api 正常解析、客户端**必定看到错误文字**、
  `finish_reason` 非空 → new-api 标记为已完成，状态自洽。
- **上游 5xx 不再惩罚账号**：上游前置 CDN（volc-dcdn）繁忙时返回 504 HTML 错误页，
  这是**服务端过载**而非账号问题。5xx 走软冷却（仅降优先级）+ **同账号重试**
  （换号 = Trae 提示词缓存冷 = 预填更慢，是负作用）。
  注意：重试前必须 `delete(tried, uid)`，否则 `tried` 会先把该账号排除，
  单账号池将直接 503。
- **限流（429 / 4011 / 4008）视同不可用**：按上游告知的恢复时长**硬冷却**，
  不到时间不得使用（含会话粘性）。时长解析自 `Retry-After` 响应头
  或 body 里的 `retry_after` / `reset_at` 等字段；解析不出用兜底 **1 分钟**；
  4008（配额耗尽）等每日重置。
  **4011/4008 在 SOLO 里是 HTTP 200 + `event:error`**（不是 4xx），所以除了
  `status >= 400` 分支，流内错误也要走限流分类并硬冷却账号——否则限流账号
  仍会被粘性选中继续打（形成正反馈）。
- **软冷却与硬冷却分离**：新增 `softUntil`/`softReason`。软冷却（上游 5xx）只降优先级，
  **账号仍可用、粘性仍能选中**；硬冷却（连续错误/plan 权益不足/**限流**）才真正排除。
  面板可分别看到 `cooling` 与 `soft_cooling`。
- **预算与超时（v1.7.5 按生产实测修正）**：

  | 项 | 值 | 作用范围 | 依据 |
  |---|---|---|---|
  | 等响应头超时 | 300s | **只管等响应头** | 实测首字节 p99=239s / max=296s |
  | 总预算 relayBudget | 480s | **整个请求（含 body 读取）** | 实测 duration max=395s |
  | 轮换预算 rotateBudget | 470s | 等首字节阶段的轮换 | 必须 > 等头超时（见下） |

  - **两个超时的语义必须分开**：
    ① **等响应头**由 `Transport.ResponseHeaderTimeout` 管（= `TW2A_TIMEOUT_SECONDS`），
    只管等第一个响应头；② **整体请求**（含 body 读取）由 attempt ctx 管，上界 = 总预算。
    之前把 ① 直接当作 ② 的 ctx 上限（`min(剩余预算, 等头超时)`），导致
    **duration=395s 的正常长流被等头超时拦腰截断**（而本文档写的是「不限制流式响应总时长」——
    实现与文档不符）。
  - **`rotateBudget` 必须 > 等头超时**：`rotateBudget <= headerTimeout` 时，
    首次等头超时后下一轮迭代的 `time.Now().After(rotateDeadline)` 立即成立 → 直接 break
    → **同账号重试根本不会执行**（该分支形同虚设）。
    现在 470s > 300s，重试能跑；且 470s ≤ 480s 总预算。
  - **重试窗口 = 总预算 − 等头超时 = 180s**，覆盖实测首字节 **p95=163s**
    （之前统一给 60s → 慢首字节的重试会**再次失败**）。
    这是 1.7.6 修线上报错的关键：实拍那笔请求首字节 162s，180s 窗口恰好能救回来。
  - **轮换预算耗尽时必须保留真实原因**（2026-12-11 线上实拍修复）：
    之前 break 时直接覆盖 `lastErr`，客户端只看到
    「rotation budget exhausted」，把真正的「上游等头超时」掩盖了
    （实拍：attempts=2 / fbm=162s / dur=480s，实际是「首次等头超时 + 重试也超时」）。
    现在错误消息是 `真实原因（轮换预算 470s 已耗尽，仍未拿到任何上游数据）`，
    且 `terminal_reason` 取真实原因（`header_timeout`）。
  - **为何等头是 300s 而不是 150s**：v1.7.4 一度改成 150s，理由写的是「上游成功请求
    p99≈219s」——但那是**总耗时**（2026-10 的 3859 次统计），不是首字节耗时。
    2026-12-11 拉生产实测（519 个带 `first_byte_ms` 的成功样本）：
    `first_byte_ms p50=4s p75=10s p90=105s p95=163s p99=239s max=296s`、
    `duration_ms p50=7s p90=85s p95=129s p99=257s max=395s`。
    150s 会把 **p95 以上的成功请求（约 5%）全部误杀**；历史上那
    「152 次 `timeout awaiting response headers`」正是 120s 阈值误杀「慢但会成」的记录。
  - **为何等头是 300s 而不是 280s**（1.7.6 修正）：280s 刚好卡在实测 max(296s) 之下，
    会误杀那 **0.4%** 的极慢成功请求，而且**误杀后救不回来**
    （重试窗口不够覆盖它们的真实耗时）。300s 覆盖实测 max(296s)，
    实测 >300s 的样本为 **0 个**。
  - **总预算 480s 覆盖实测 duration max=395s**（并留 85s 余量）。

  #### ⚠️ 跨进程耦合：必须同步调大 new-api 的 `RELAY_TIMEOUT`

  trae2api 的总预算必须 **< 下游 new-api 的 `RELAY_TIMEOUT`**，否则 **new-api 先断连、
  终态帧送不出去**——症状极难排查（上游日志一切正常，客户端只看到连接被切断）。

  已核对 new-api 源码（`projects/new-api`）：
  - `RELAY_TIMEOUT` → `service/http_client.go:129` `client.Timeout`（`http.Client.Timeout`），
    **覆盖整个响应读取（含流式）**。new-api 自己的注释也写明：
    「http.Client.Timeout, which covers the whole response read and therefore
    breaks legitimate long streaming calls」。
  - `STREAMING_TIMEOUT` → `relay/helper/stream_scanner.go:88` 是**流内空闲看门狗**
    （每收到任意一行就 `ticker.Reset`），**不是总时长限制**。
    trae2api 每 5s 发 `: ping` 心跳，所以它不会误杀，**无需调整**。

  当前生产 new-api：`RELAY_TIMEOUT=400` / `STREAMING_TIMEOUT=600`
  → **400s 小于本项目 480s 的总预算**，上线本版本前**必须**先把 new-api 调大：

  ```yaml
  # new-api 的 compose（1Panel 环境变量）
  RELAY_TIMEOUT: "600"        # 原来 400 → 必须 > trae2api 的 480s 总预算
  STREAMING_TIMEOUT: "600"    # 流内空闲看门狗，不用改
  ```

  为避免「调了一边忘了另一边」，本项目支持：

  | 环境变量 | 作用 | 默认 |
  |---|---|---|
  | `TW2A_TIMEOUT_SECONDS` | 等响应头超时（秒） | 300 |
  | `TW2A_RELAY_BUDGET_SECONDS` | 请求总预算（秒） | 480 |
  | `TW2A_DOWNSTREAM_RELAY_TIMEOUT_SECONDS` | **下游 new-api 的 `RELAY_TIMEOUT`（秒）**，仅用于启动期一致性校验 | 0（不校验） |

  配上第三个变量后，启动期会**硬校验**总预算 < 下游墙，不满足直接**拒绝启动**
  （而不是带病上线、下游静默断连）。
  - **启动期用实际配置校验**：所有预算值都可被环境变量覆盖，
    所以 `NewHandler` 会拿**实际值**再校验一遍（`validateBudgets`）。
  - 未配下游墙时（=0）不拦启动，但启动日志会告警提示。


- **attempt ctx 的取消时机**：Go 的 request context 控制**整个 body 生命周期**。
  拿到上游响应体后**不能**立刻 cancel（否则真实上游流在首块缓冲后报
  `context canceled`，客户端一个 token 都收不到）——必须等 body 读完（流式
  `StreamWithHooks` / 非流式 `Aggregate` 都是同步消费）再取消。
  另：ctx 在**等响应头阶段**超时也算「等头超时」（可重试、**不**隔离出口）；
  在**读 body 阶段**超时则报 `relay_budget_exhausted`（总预算耗尽）。
- **非流式也纳入总预算**：此前非流式路径无预算约束、会无限轮换。
- **粘性窗口 30min → 4h**：一个工作日的 agent 会话基本全程命中同一账号。
- **可观测性**：`terminal_reason`（header_timeout / upstream_5xx / rate_limited /
  plan_limit / upstream_business_error / client_gone / idle_kill / stream_error /
  rotate_exhausted / relay_budget_exhausted / no_account / ok）、
  `first_byte_ms`（首字节耗时）、`attempts`（尝试账号数）。
  **一次请求只写一行 usage**（中间态的瞬时故障合并进最终那一行，不丢可观测性）。

### 选号均衡与流式守护（v1.4.0 起）

针对 2026-10 第 2 周生产问题做的三项加固：

- **选号不再粘死**：过期比较从秒级改为 UTC 日分桶（两个同日过期账号只差几分几秒不再决定胜负），
  同日比「近 1h 成功笔数降权后」的积分（每笔除以 1+0.25，笔数封顶 16）——近 1h 用得多的号让位，
  流量摊到同期到期包之间；不同过期日之间仍严格按「最近过期日优先」，资源效率不受影响。
- **流式首字节防护**：stream 请求立即回 200 + SSE 头，之后每 5s 发 `: ping` 注释心跳，
  「等上游首字节」期间的轮换对客户端不可见；轮换预算 5 分钟，耗尽后以流内
  `event: error` + OpenAI 错误对象 + `[DONE]` 收尾（不再出现长达 600s+ 的无字节悬挂，
  也不再因客户端先断线而丢失整次轮换）。非流式行为不变（仍可回真实状态码）。
- **签到瞬时故障重试**：checkin status / claim 遇到超时、TLS 握手失败、连接被重置等传输层
  瞬时故障时按 3s→6s 退避各重试一次（claim 幂等）；业务拒绝（9074 设备未注册等）不重试。

配套可观测性：

- 新增 `data/credits.jsonl`：积分每次变化记一行 `{ts,uid,credits,delta,source}`（source=checkin/refresh），
  与 usage/checkin 共用 `TW2A_LOG_RETENTION_DAYS` 自动清理。
- `usage.jsonl` 环形容量 2000 → 5000 条（面板图表需要更长窗口）。
- 面板新增「使用图表」页（零依赖内联 SVG）：近 14 天调用量堆叠柱状图（含当日最慢单笔耗时）、
  各账号积分余额轨迹折线、权益包到期倒计时表；数据接口 `GET /admin/api/charts`。

### TLS 指纹复刻（v1.3.8 起，默认开启）

出站 ClientHello 复刻真实 Trae 客户端（ahaNet 栈）形态：TLS 1.2 封顶、18 cipher、7 扩展、无 ALPN，
消除 Go 默认栈在 JA3/JA4 层的可识别性（参数为 2026-10-02 真机透明中继字节级抓包，见
`internal/tlsfp`）。直连与 SOCKS5/HTTP 代理出口均生效（代理隧道内做指纹握手，出口 IP 与指纹一致呈现）。

- 回退开关：环境变量 `TW2A_TLS_FINGERPRINT=off` + 重启，即恢复历史传输行为（直连自动 h2 / 代理强制 h1.1）。
- 也可以回退镜像版本（上一 tag 的镜像保留在 GHCR）。
- https 代理出口不做指纹（TLS-to-proxy 双层握手），自动回退标准传输并打日志。

## 面板登录（可选，替代 Nginx Basic Auth）

在 1Panel 的环境变量里加一条即可（只在 env 读，不落盘、不进日志）：

```env
TW2A_ADMIN_PASSWORD=你的面板密码
```

- `/admin` 打开先是登录页；登录后 7 天免登录（HMAC 签名的 HttpOnly Cookie，重启后仍有效）。
- `/admin/api/*` 的**读和写**都要登录；`Authorization: Bearer <TW2A_API_KEY>` 依然可用（curl/脚本不受影响）。
- 顶栏会显示「已登录（会话）」和「退出登录」按钮；密码错误会延迟 400ms，同一来源 10 分钟内失败 10 次后返回 429。
- **不设这个变量 = 与旧版完全一致**（只读开放、写操作要 API Key），可随时回退。
- 建议仍放在 HTTPS/反代之后；登录页只做访问门槛，不替代传输加密。

## 自动签到看板

面板「账号管理」页顶部汇总栏与「签到日志」弹窗用来回答「每天的自动签到到底正常吗」：

| 展示项 | 含义 |
|---|---|
| 今日已签到 x / y | 按账号统计今日最终结果（领取 / 今日已签 / 失败 / 未执行） |
| 需要关注 | 失败 + 今日无任何记录的账号，直接在下面列出账号名与原因 |
| 自动成功率 | 今日**定时任务**的成功率（手动签到单独统计，避免掩盖定时失败） |
| 下次自动签到 | 下一个签到时点 + 抖动窗口（如 21:00，每号随机 0-60 分钟） |
| 近 7 天 | 每天的 成功/总数，含上游未开放等状态 |
| 明细 | 最近 40 条：时间 / 账号 / 结果 / 触发（自动 or 手动）/ 原因 |

与「额度监控」页的分工：额度卡片的「**上游：已签到 / 未签到**」读的是 TRAE 上游真实状态（**结果**）；本看板记录**我们做过什么**（自动/手动/跳过/失败原因）。两边对不上时以**上游状态**为准。看板里「未执行 / 失败」的账号可直接点「**补签**」；额度卡片右上也有「签到」按钮。

> `runCheckinNow` / 定时窗口里因「没有 refreshToken」等原因被跳过的账号，现在也会写进签到日志（状态 `skipped` + 原因），不会再出现「等了一天却毫无记录」的情况。

数据落盘 `data/checkin.jsonl`，重启不丢；可用 webhook 在**有失败或未执行**时推送：

```env
TW2A_CHECKIN_WEBHOOK=https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=xxx   # 或钉钉/飞书机器人
TW2A_CHECKIN_NOTIFY=fail    # fail（默认，仅在有问题时推）/ always（每个窗口都推）/ never
```

## 数据维护（日志保留与清理）

面板「使用记录」页底部「数据维护」：显示两个日志文件的大小 / 条数 / 最早最新时间，并可一键清理。

```env
TW2A_LOG_RETENTION_DAYS=90   # 默认 90 天；启动与每 24h 自动裁剪；0 = 关闭自动清理
```

- 自动裁剪：启动时一次 + 每天一次，`usage.jsonl`、`checkin.jsonl` 及其轮转文件 `.1` 一起处理。
- 手动清理：「保留 30 天 / 90 天 / 180 天 / 清空全部」；清理不可恢复，请按需操作。

## API 调用示例

### 对话补全 (Chat Completions)

```bash
curl -X POST http://127.0.0.1:7864/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${TW2A_API_KEY}" \
  -d '{
    "model": "glm-5.2",
    "messages": [
      {
        "role": "user",
        "content": "请用简短的一句话介绍你自己。"
      }
    ],
    "stream": false
  }'
```

## 运维脚本

项目根目录下提供了便捷的 CLI 运维工具：

```bash
# 全账号批量签到与 Token 保活
./signin.sh

# 账号积分与使用情况报表
./credit.sh

# 输出 JSON 格式报表
./credit.sh -json

# 查看指定 UID 账号
./credit.sh <UID>
```

## 配置项参考

所有配置项均可通过环境变量或 `config.json` 进行调整：

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `TW2A_API_KEY` | (必填) | 服务鉴权密钥，用于 API 调用与控制台写操作 |
| `TW2A_LISTEN` | `:7864` | 主服务监听地址及端口 |
| `TW2A_AUTH_DIR` | `./auths` | 账号凭证存储目录 |
| `TW2A_STATE_FILE` | `./data/state.json` | 账号池状态持久化文件 |
| `TW2A_DEFAULT_MODEL` | `glm-5.2` | 默认回退请求模型 |
| `TW2A_CALLBACK_PORT` | `18080` | 本地 OAuth 回调端口（设为 0 可关闭） |
| `TW2A_CALLBACK_BASE` | (空) | 登录回调 base URL（远程部署用，如 `http://1.2.3.4:18080`）；空 = `http://127.0.0.1:<port>/authorize` |
| `TW2A_ADMIN_PASSWORD` | (空) | 面板登录密码；设置后 `/admin/api/*` 需登录（或 Bearer Key），空 = 不启用登录页 |
| `TW2A_LOG_RETENTION_DAYS` | `90` | 日志保留天数（usage.jsonl / checkin.jsonl）；`0` = 关闭自动清理 |
| `TW2A_CHECKIN_WEBHOOK` | (空) | 签到结果推送地址（企业微信/钉钉/飞书机器人）；空 = 不推送 |
| `TW2A_CHECKIN_NOTIFY` | `fail` | 推送策略：`fail` / `always` / `never` |
| `TW2A_TIMEOUT_SECONDS` | `300` | 上游等待响应头上限（秒），直连与代理账号同时生效；不限制流式响应总时长 |
| `TW2A_ERR_THRESHOLD` | `3` | 触发冷却前的连续错误次数 |
| `TW2A_ERR_COOLDOWN` | `300` | 错误冷却时长（秒） |
| `TW2A_EXCHANGE_V3` | (空) | ExchangeToken v3 开关（`1`/`true` 开启）：走 `/trae/api/v3/oauth/ExchangeToken` + 设备证明（EC P-256 签名，密钥落盘 `data/device-key.json`）。旧端点当前仍工作，默认关；开启后如设备密钥缺失自动回退旧端点 |
| `TW2A_TLS_FINGERPRINT` | `1` | 出站 TLS 指纹复刻开关；`0`/`false` 关闭回退 Go 标准栈（诊断用） |
| `TW2A_AGENT_V3` | `auto` | `create_agent_task` 通道策略：`auto`（遇 4011/U002 自动切并记 1 小时）/ `always` / `off` |
| `TW2A_PROXY_URL` | (空) | 全局兜底代理（账号 `proxyUrl` 优先）；支持 http/https/socks5(h) |

## 常见问题排查

**① 走代理的账号签到/额度查询失败：`malformed HTTP response "\x00\x00\x12\x04..."`**

v1.2.8 起已修复：Go 的 `Transport.Clone()` 会把带 `h2` 的 ALPN 配置复制给代理客户端，却不复制 `TLSNextProto`，导致该客户端「宣告 HTTP/2 却没有 HTTP/2 实现」，把上游的 HTTP/2 SETTINGS 帧按 HTTP/1.1 解析。现在**走代理的出口一律只用 HTTP/1.1**（直连仍用 HTTP/2）。若在老版本遇到：先升级镜像，或在容器加 `GODEBUG=http2client=0` 应急。

**② 面板「测试」通过，但账号请求仍失败**

v1.2.9 起代理池「检测」直接复用真实请求的客户端构造（`upstream.ProbeProxy`），并给出**真实出口 IP**，「测试通过 ≠ 真实可用」的情况已被消除。请以账号行「代理 → 用该账号测试连通」与「全部检测」的结果为准。

**③ 面板账号列表的「出口代理」显示为「直连」**

说明该账号没有配 `proxyUrl`（例如旧版本通过「粘贴回调链接导入」或网页登录添加的账号）。在新版重新导入该账号即可自动分配；也可以直接在「代理」弹窗里选择池内代理。

**④ 网页登录（一键登录）在远程部署下收不到回调**

回调地址默认是 `http://127.0.0.1:18080/authorize`，只在浏览器与服务器同机时可用。远程部署请：发布回调端口（`docker-compose.yml` 增加 `- "18081:18080"`）+ 设置 `TW2A_CALLBACK_BASE`；或直接把回调链接粘贴到面板的导入框（服务端解析，同样能落盘）。

**⑤ 某个出口挂了，会不会把好账号禁用？**

不会。出口/网络类错误（`upstream.IsTransportError`）不累计 `err_count`、不触发冷却/禁用，只做 5 分钟出口隔离；只有上游真正返回业务错误（401/1005/429 等）才影响账号状态。

**⑥ 面板显示大量「客户端断开（下游取消）」——这是错误吗？**

不是。`context canceled` 表示**客户端或下游主动断开**（用户点停止、关掉页面、new-api 的 `RELAY_TIMEOUT` 到点取消），请求本身没有失败，只是没人收结果了。

v1.7.7 起这类记录归为 `status=canceled`：

- 单独统计为「取消」，**不计入失败数**、**不进错误透视**、**不进成功率分母**
- 明细行标为琥珀色「取消」而非红色「失败」，仍保留完整错误原文
- 趋势图中用琥珀色段区分，不与红色失败柱混在一起

> 修正前生产实测：`ok` 5077 / `canceled` 85 / `error` 34 —— 取消是真实错误的 2.5 倍，却和错误混在一起，把真正的故障埋掉了。
>
> 若某条取消记录的 `terminal_reason` 是 `header_timeout` 或 `upstream_5xx`，说明**上游确实失败了，只是客户端先断**；这类仍算取消（结果没送达），但原因如实保留在明细里。

## 安全声明

- **本地存储与脱敏**：所有账号凭证仅保存于本地 `auths/` 目录，控制台及日志中所有 Token 均严格脱敏输出。
- **环境隔离**：凭证文件、状态数据及环境配置文件默认加入 `.gitignore`，防止误提交泄漏。

## 开源协议

本项目基于 [MIT License](LICENSE) 许可发布。
