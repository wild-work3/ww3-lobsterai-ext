package lobsterai

import (
	"encoding/json"
	"strings"
	"time"
)

// Config 是渠道配置（config.schema 的镜像）。
//
// 三个主机拆成三个字段：
//   - BaseURL 覆盖**数据面**（APIBase，对话/目录/积分/签到/续期）；
//   - PortalURL 覆盖**登录 portal**（PortalBase）；
//   - VersionURL 覆盖**版本号查询**（第三方域）。
//
// 刻意不合并成一个 base_url：上游把它们拆开（同 IP 但不同用途），
// 合并后一旦上游按 host 分流就会有一半端点 404。
type Config struct {
	Proxy      string `json:"proxy,omitempty"`
	Timeout    int    `json:"timeout,omitempty"` // 秒
	BaseURL    string `json:"base_url,omitempty"`
	PortalURL  string `json:"portal_url,omitempty"`
	VersionURL string `json:"version_url,omitempty"`
	Auth       string `json:"auth,omitempty"` // 指定凭据文件名（多账号时用）
}

// ParseConfig 解析 core 下发的渠道配置（空/非法返回零值，不报错）。
func ParseConfig(raw json.RawMessage) Config {
	var c Config
	if len(raw) == 0 {
		return c
	}
	_ = json.Unmarshal(raw, &c)
	return c
}

// APIBaseURL 返回数据面基址（去尾斜杠，空则用常量）。
func (c Config) APIBaseURL() string {
	if v := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/"); v != "" {
		return v
	}
	return APIBase
}

// PortalBaseURL 返回登录 portal 基址（去尾斜杠，空则用常量）。
//
// 注意：**不回落 BaseURL**。两者是不同主机，拿数据面基址去拼登录页会 404。
func (c Config) PortalBaseURL() string {
	if v := strings.TrimRight(strings.TrimSpace(c.PortalURL), "/"); v != "" {
		return v
	}
	return PortalBase
}

// VersionURLOr 返回版本号查询地址（空则用常量）。
func (c Config) VersionURLOr() string {
	if v := strings.TrimSpace(c.VersionURL); v != "" {
		return v
	}
	return VersionURL
}

// TimeoutDur 返回控制面请求超时（<=0 默认 300s：与 config.schema 的 default 一致）。
func (c Config) TimeoutDur() time.Duration {
	if c.Timeout > 0 {
		return time.Duration(c.Timeout) * time.Second
	}
	return 300 * time.Second
}

// Auth 是一个账号的凭据（token 只落插件私有目录，绝不过 IPC）。
type Auth struct {
	AccessToken  string `json:"accessToken"`
	RefreshToken string `json:"refreshToken,omitempty"`
	ExpiresAt    int64  `json:"expiresAt,omitempty"` // Unix 秒；0 = 未知
	Domain       string `json:"domain,omitempty"`
	APIHost      string `json:"apiHost,omitempty"`
	UID          string `json:"uid,omitempty"`
	Nickname     string `json:"nickname,omitempty"`
	// Extra 承载 keyfrom 四元组（uuid / first_keyfrom / latest_keyfrom / user_id）。
	// 它们是续期请求体与模型列表 query 的必需载荷，丢了账号直接不可用。
	Extra    map[string]string `json:"extra,omitempty"`
	AuthFile string            `json:"-"`
}

// ExtraOf 取 Extra 里的键（nil 安全）。
func (a *Auth) ExtraOf(key string) string {
	if a == nil || a.Extra == nil {
		return ""
	}
	return strings.TrimSpace(a.Extra[key])
}

// Token 取 access_token 快照（去空白）。
func (a *Auth) Token() string {
	if a == nil {
		return ""
	}
	return strings.TrimSpace(a.AccessToken)
}

// ExpiresAtText 返回 RFC3339 到期时间（0 = 未知 → 空串）。
func (a *Auth) ExpiresAtText() string {
	if a == nil || a.ExpiresAt <= 0 {
		return ""
	}
	return time.Unix(a.ExpiresAt, 0).Format(time.RFC3339)
}

// Expired 报告凭据是否已过期（预留 60 秒余量）。
// ExpiresAt<=0（未知）恒 false：未知不等于过期，让上游去判。
func (a *Auth) Expired() bool {
	if a == nil || a.ExpiresAt <= 0 {
		return false
	}
	return time.Now().Unix() >= a.ExpiresAt-60
}

// RegionOf 返回账号区域（本渠道只有 lobsterai 一个区）。
func (a *Auth) RegionOf() string { return AuthPrefix }
