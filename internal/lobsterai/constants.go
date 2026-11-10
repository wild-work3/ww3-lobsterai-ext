// Package lobsterai 实现 LobsterAI（有道龙虾）渠道的上游协议：
// 三主机拆分、keyfrom 身份载荷、OpenAI 兼容 SSE 透传、积分/签到、loopback 登录。
//
// 协议细节以旧版 `dev/internal/lobsterai` + `dev/internal/login_lobsterai` 为准，
// 本包是它们的插件化移植（provider.Upstream 的方法改为插件内部方法）。
package lobsterai

import (
	"net/url"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// 三个主机（**必须分开，不许互相顶替**）
// ---------------------------------------------------------------------------

const (
	// APIBase 是数据面主机：对话 / 模型目录 / 积分 / 签到 / 续期。
	APIBase = "https://lobsterai-server.youdao.com"

	// PortalBase 是登录 portal 主机。
	//
	// ⚠️ 它与 APIBase **同 IP、同 CNAME 目标**（pub-g1-gz.alb.ntes53.netease.com），
	// 但上游把两者拆成两个字段：登录页在 portal 上，数据面在 server 上。
	// 不要因为「解析到同一个 IP」就合并成一个 base_url——一旦上游按 host 分流，
	// 合并会让登录页或数据面其中之一 404。
	PortalBase = "https://lobsterai.youdao.com"

	// VersionURL 是客户端版本号查询接口（第三方域 api-overmind）。
	// GET 即可，**不需要 Authorization**，也不需要能力头。
	VersionURL = "https://api-overmind.youdao.com/openapi/get/luna/hardware/lobsterai/prod/update"
)

// ---------------------------------------------------------------------------
// 能力头 / UA / 版本号
// ---------------------------------------------------------------------------

const (
	// Capabilities 是 X-LobsterAI-Client-Capabilities 的固定值。
	//
	// 两个能力位都是**准入条件**，缺一个就少一批功能：
	//   - kimi-k3-agentic-v1：模型列表准入。不带 → /api/models/available 只返回
	//     25 个模型且**没有 kimi-k3**；带上 → 26 个（实测计数差就是这一个模型）；
	//   - thinking-level-control-v1：思考档位准入。不带 → 下发
	//     reasoning_effort:"off" 时服务端直接 HTTP 500。
	Capabilities = "kimi-k3-agentic-v1,thinking-level-control-v1"

	// UserAgent 是**固定** UA（不是版本号载体）。
	// 真实版本走 X-LobsterAI-Client-Version 头，UA 恒为 "LobsterAI/0.1.0"。
	UserAgent = "LobsterAI/0.1.0"

	// FallbackClientVersion 是版本号查询失败时的兜底值。
	// 失败**不缓存**（否则接口长期不可用时会一直发一个过期版本号）。
	FallbackClientVersion = "2026.9.4"

	// HeaderCapabilities / HeaderClientVersion 是两个客户端元信息头。
	// 对话与模型列表**必需**；积分/签到**不要**带（见 getJSON 的注释）。
	HeaderCapabilities  = "X-LobsterAI-Client-Capabilities"
	HeaderClientVersion = "X-LobsterAI-Client-Version"
)

// ---------------------------------------------------------------------------
// 端点
// ---------------------------------------------------------------------------

const (
	// EpAuthExchange 是授权码换 token（**不带 Authorization**，凭据在请求体里）。
	EpAuthExchange = "/api/auth/exchange"
	// EpAuthRefresh 是续期（同样**不带 Authorization**）。
	EpAuthRefresh = "/api/auth/refresh"

	EpChatCompletions = "/api/proxy/v1/chat/completions"
	EpModelsAvailable = "/api/models/available"

	// EpProfileSummary 是积分/额度接口。
	//
	// ⚠️ **不要**用 /api/user/quota：那个接口只显示 freeCreditsTotal（实测 300），
	// 与真实余额差一个数量级（同账号 profile-summary 实测 5297.72）。
	EpProfileSummary = "/api/user/profile-summary"

	EpActivitySlot = "/api/client-activities/slot"
	activityBase   = "/api/client-activities/"
)

// ActivityContextPath 是活动上下文路径（code 必须转义：它来自上游，可能含特殊字符）。
func ActivityContextPath(code string) string {
	return activityBase + url.PathEscape(strings.TrimSpace(code)) + "/context"
}

// ActivityCheckInPath 是签到动作路径。
func ActivityCheckInPath(code string) string {
	return activityBase + url.PathEscape(strings.TrimSpace(code)) + "/actions/" + ActivityCheckInAction
}

// ---------------------------------------------------------------------------
// 活动（签到）固定参数
// ---------------------------------------------------------------------------

const (
	// ActivityPlacement 是槽位查询的固定摆放位置。
	ActivityPlacement = "desktop_sidebar"
	// ActivityContainerAPIVersion 是容器 API 版本（固定 "2"）。
	ActivityContainerAPIVersion = "2"
	// ActivityPlatform 是**伪装**的客户端平台：即使跑在 mac/Linux 上也发 win32
	// （上游按平台下发不同的活动配置，win32 是本渠道桌面客户端的形态）。
	ActivityPlatform = "win32"
	// ActivityCheckInAction 是签到动作名（活动 actions 数组里的字面量）。
	ActivityCheckInAction = "check_in"
)

// ---------------------------------------------------------------------------
// 凭据 Extra 键名（keyfrom 四元组）
// ---------------------------------------------------------------------------

// 四个键名是**协议原文的 snake_case**（与 query/body 里的驼峰是两套命名，别混）。
// 它们是续期请求体与模型列表 query 的必需载荷，丢了账号直接不可用。
const (
	ExtraUUID          = "uuid"
	ExtraFirstKeyfrom  = "first_keyfrom"
	ExtraLatestKeyfrom = "latest_keyfrom"
	ExtraUserID        = "user_id"
)

// ---------------------------------------------------------------------------
// 超时（除 LoginFlowTTL 外均为本仓工程参数，协议未给）
// ---------------------------------------------------------------------------

const (
	// RequestTimeout 是控制面请求的总超时。
	RequestTimeout = 30 * time.Second
	// VersionTimeout 是版本号查询超时。压到 5s 是因为失败不缓存：
	// 接口长期不可用时每个请求都要白等一个更长的超时。
	VersionTimeout = 5 * time.Second
	// LoginFlowTTL 是**协议事实**（参考实现 10*60*1000 毫秒）：整条登录流程的寿命。
	//
	// 不要改成 5 分钟：app 侧的 loginTimeout 是 5 分钟，直接用 5 分钟会在
	// 「用户还在登录页输入账号」时先放弃并关掉回调口，浏览器随后跳回只会得到
	// 连接被拒或「没有进行中的登录流程」。
	LoginFlowTTL = 10 * time.Minute
	// DefaultIdleTimeout 是流式响应空闲看门狗（不用 idle.DefaultTimeout 的 300s：
	// 本渠道正常出字间隔远小于 90s，卡住 5 分钟才报错等于让客户端干等）。
	DefaultIdleTimeout = 90 * time.Second
	// ClientVersionTTL 是版本号缓存时长（只缓存真值）。
	ClientVersionTTL = 12 * time.Hour
)

// ---------------------------------------------------------------------------
// 命名
// ---------------------------------------------------------------------------

const (
	// ChannelName 是渠道名（stat.Channel 与凭据文件名前缀）。
	ChannelName = "lobsterai"
	// AuthPrefix 是凭据文件名前缀（同 ChannelName，分开命名便于将来分叉）。
	AuthPrefix = "lobsterai"
	// ModelPrefix 是模型命名空间前缀（= 插件 ID）。
	ModelPrefix = "lobsterai"
	// DefaultModel 是 CLI 缺省模型（静态兜底表第一条）。
	DefaultModel = "deepseek-v4-flash"
	// DomainConst 写进凭据的 domain 字段（本工具 auth 格式的一部分，协议无此字段）。
	DomainConst = "lobsterai"
)

// LoginWorkerCmd 是内部子命令名：由 auth.begin 拉起的后台回调进程。
const LoginWorkerCmd = "login-worker"
