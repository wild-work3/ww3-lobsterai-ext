package lobsterai

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/meta"
)

// errKindSessionDead 等是本地别名，避免在 client.go 里到处写 errkind 前缀
// （分类表在 classify.go，这里只用到三个最常用的）。
const (
	errKindSessionDead = errkind.SessionDead
	errKindPassthrough = errkind.Passthrough
)

// f64 把整数额度包成 *float64（meta.ResourceItem 用指针区分「未下发」与「0」）。
func f64(v int64) *float64 {
	x := float64(v)
	return &x
}

// Client 是与上游通信的客户端。
//
// 字段 Base / Version 独立成可覆盖项的唯一目的是让联调与回归测试能指向本机
// httptest 服务（**严禁**把它们指向生产上游做探测）。
type Client struct {
	// HTTP 用于控制面请求（有总超时）。
	HTTP *http.Client
	// StreamHTTP 用于流式对话（**无总超时**：长回答本来就该慢慢出字，
	// 靠空闲看门狗而不是总超时判死）。
	StreamHTTP *http.Client
	// IdleTimeout 是流式响应空闲看门狗（<=0 用 DefaultIdleTimeout）。
	IdleTimeout time.Duration
	// Base 是数据面基址（空 = APIBase）。
	Base string
	// Version 是版本号查询地址（空 = VersionURL）。
	Version string
	// Logf 是可选的日志出口（nil 时静默）。
	Logf func(format string, a ...any)

	cfg Config

	catalogMu   sync.Mutex
	catalogIDs  map[string]bool
	catalogAt   time.Time
	catalogFail bool
}

// NewClient 按渠道配置构造客户端。
func NewClient(cfg Config) *Client {
	tr := newTransport(cfg)
	return &Client{
		HTTP:        &http.Client{Timeout: cfg.TimeoutDur(), Transport: tr},
		StreamHTTP:  &http.Client{Transport: newTransport(cfg)},
		IdleTimeout: DefaultIdleTimeout,
		Base:        cfg.APIBaseURL(),
		Version:     cfg.VersionURLOr(),
		cfg:         cfg,
	}
}

// newTransport 构造 HTTP/1.1 传输（**强制**不走 h2）。
//
// 强制 HTTP/1.1 的理由：SSE 在 h2 下的分帧与缓冲行为在不同网关实现上不一致，
// 曾经出现过「整条流被网关缓冲到结束才吐」的实测问题；h1 的 chunked 行为可预期。
func newTransport(cfg Config) *http.Transport {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 15 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(string, *tls.Conn) http.RoundTripper),
		TLSHandshakeTimeout:   10 * time.Second,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   20,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 120 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if p := strings.TrimSpace(cfg.Proxy); p != "" {
		if u, err := parseProxy(p); err == nil {
			tr.Proxy = http.ProxyURL(u)
		}
	}
	return tr
}

// parseProxy 解析代理串。
//
// 允许省略 scheme：用户从系统设置里抄来的往往是 `127.0.0.1:7890` 这种裸
// host:port 形态（没有 `http://`）。裸形态直接交给 url.Parse 会得到 Path 而
// 不是 Host，代理会静默失效——这是最难查的一类故障（请求成功走直连，用户以为
// 代理生效了）。故这里补全 scheme 再解析。
func parseProxy(raw string) (*url.URL, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, errors.New("代理地址为空")
	}
	if !strings.Contains(s, "://") {
		s = "http://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return nil, err
	}
	if u.Host == "" {
		return nil, fmt.Errorf("代理地址缺少主机: %s", raw)
	}
	return u, nil
}

// base 返回数据面基址（去尾斜杠，空则回落常量）。
func (c *Client) base() string {
	if v := strings.TrimRight(strings.TrimSpace(c.Base), "/"); v != "" {
		return v
	}
	return APIBase
}

// streamClient 返回流式客户端（未配置时回落 HTTP）。
func (c *Client) streamClient() *http.Client {
	if c.StreamHTTP != nil {
		return c.StreamHTTP
	}
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

// idleTimeout 返回空闲看门狗时长（<=0 回落默认）。
func (c *Client) idleTimeout() time.Duration {
	if c.IdleTimeout > 0 {
		return c.IdleTimeout
	}
	return DefaultIdleTimeout
}

// ---------------------------------------------------------------------------
// 请求头
// ---------------------------------------------------------------------------

// authHeaders 装配带 Bearer 的请求头。
//
// withClientMeta 决定是否带两个 X-LobsterAI-Client-* 头：
//   - **对话与模型列表必需**（缺 kimi-k3-agentic-v1 少一个模型，缺
//     thinking-level-control-v1 会让 reasoning_effort:"off" 直接 500）；
//   - 积分/签到**不要带**（业务端点不认这两个头，多带只会让上游多一条未知头）。
func (c *Client) authHeaders(req *http.Request, token, accept string, withClientMeta bool) {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", UserAgent)
	if withClientMeta {
		req.Header.Set(HeaderCapabilities, Capabilities)
		req.Header.Set(HeaderClientVersion, c.ClientVersion())
	}
}

// credentialHeaders 装配**不带 Authorization** 的请求头。
//
// exchange / refresh 都是这种形态：凭据在请求体里，带上 Authorization 反而是
// 上游没见过的形态。
func credentialHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", UserAgent)
}

// ---------------------------------------------------------------------------
// 对话
// ---------------------------------------------------------------------------

// ChatStream 发起一次对话（流式）。
//
// 返回约定（与其它渠道一致）：
//   - 传输层错误 → (nil, 0, nil, err)；
//   - HTTP >= 400 → (nil, status, 错误体, nil)：交给调用方分类后透传原文；
//   - 200 → (带空闲看门狗的响应体, 200, nil, nil)。
//
// **不做换号循环**：换号是 core 的职责（账号级错误 → Rotatable → 换号重试同一请求）。
// 渠道内再套一层循环会造成「双重重试」并把上游错误吞在里面。
func (c *Client) ChatStream(ctx context.Context, a *Auth, body []byte) (io.ReadCloser, int, []byte, error) {
	tok := a.Token()
	if tok == "" {
		// 会话失效语义：类型化返回，调用方用 errors.As 判定自愈。
		return nil, 0, nil, newErr(errKindSessionDead, 0, "lobsterai：账号没有 access_token")
	}
	out, berr := buildChatBody(body)
	if berr != nil {
		// 本地 400 而不是 err：err 会被调用方当成传输层错误去罚健康账号
		// （本地 body 带 code=bad_params，Classify 会归到请求级错误）。
		return nil, http.StatusBadRequest, localErrorBody(berr), nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base()+EpChatCompletions, bytes.NewReader(out))
	if err != nil {
		return nil, 0, nil, err
	}
	c.authHeaders(req, tok, "text/event-stream, application/json", true)

	resp, err := c.streamClient().Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		// 上游错误体含「免费额度已用完，请升级套餐」这类**用户必须看到**的文案，
		// 故原样透传（上限 1MB 防呆）。
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return nil, resp.StatusCode, raw, nil
	}
	return NewIdleReader(resp.Body, c.idleTimeout()), resp.StatusCode, nil, nil
}

// buildChatBody 按协议 §4 改写请求体。
//
// 逐条对应协议表格（多余的字段一律不动——上游接受的字段我们没必要删）：
//   - `stream` **恒为 true**：上游只支持 SSE，`stream:false` 直接返回 500；
//   - `tools` 非空才带：空数组/空值是噪声，删掉；
//   - `tool_choice` **不发送**：参考实现的适配器没有该字段（上游是否接受未确认，
//     透传一个官方客户端从不发的字段风险更大）；
//   - `prompt_cache_key` **不发送**（同上）；
//   - `reasoning_effort` **仅调用方显式传入才透传**，不主动补档。
//
// ⚠️ 协议 §4.1 的坑：wire 取值域是 off|minimal|low|medium|high|xhigh，**没有 max**；
// 直接发 'max' 与不带参数无差异，发 'xhigh' 才触发最高档。本包对外声明的档位表恒为
// wire 值，故正常路径不会传进 'max'。这里**刻意不做 max→xhigh 改写**——那是「透传」
// 的反面；真要修映射，应该修注入侧（面板/配置），不是在渠道层偷偷改客户端的意图。
//
// developer→system 归一：上游对 role 不做白名单校验，而是**内部崩掉**返回
// `500 {"code":500,"message":"服务器内部错误","data":null}`（实测，见下）。
// 主仓 gateway 已在入站做了归一（main/protocol/chat/normalize.go 的 NormalizeRoles），
// 故插件**不再重复**；这里保留取证，避免后来者「清理注释」时把上游的坑重新踩一遍。
//
// 实测证据（2026-10-18，devdump 抓包，同一账号 123905、同一模型 deepseek-flash）：
//
//	role=user      → 200（正常 SSE）
//	role=developer → 500 空体（唯一变量）
//
// 后果：三个健康账号各挨一发 500 → consecutive errors → 冷却 10 分钟 → 渠道 503。
func buildChatBody(body []byte) ([]byte, error) {
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, fmt.Errorf("请求体不是 JSON 对象：%w", err)
	}
	if obj == nil {
		return nil, errors.New("请求体是空对象")
	}
	obj["stream"] = true
	// 缺省补 include_usage：否则末帧无 usage（旧版 D7；客户端显式给了就不覆盖）。
	if _, ok := obj["stream_options"]; !ok {
		obj["stream_options"] = map[string]any{"include_usage": true}
	}
	if v, ok := obj["tools"]; ok && isEmptyList(v) {
		delete(obj, "tools")
	}
	delete(obj, "tool_choice")
	delete(obj, "prompt_cache_key")
	return json.Marshal(obj)
}

// isEmptyList 报告 JSON 值是否为「空的列表」（nil / 空数组）。
func isEmptyList(v any) bool {
	if v == nil {
		return true
	}
	if arr, ok := v.([]any); ok {
		return len(arr) == 0
	}
	return false
}

// localErrorBody 本地拒绝的错误体（OpenAI 风格）。
// code=bad_params 让 Classify 归到请求级错误：不罚号、不轮换、原文透传给客户端。
func localErrorBody(err error) []byte {
	b, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message": "lobsterai：" + err.Error(),
		"type":    "invalid_request_error",
		"code":    "bad_params",
	}})
	return b
}

// ---------------------------------------------------------------------------
// 续期（协议 §3.2）
// ---------------------------------------------------------------------------

// RefreshToken 用 refreshToken 换新的 accessToken，成功后**必须落盘**。
//
// 不变量 20：refresh token 会轮换，刷新后必须紧跟 SaveAtomic 落盘——否则下一次
// 用旧 RT 续期会被上游判为「refresh token was rejected」，账号直接不可用。
// 落盘由调用方（channel 层）用 Store.Save 完成，本方法只负责把结果写回 a。
func (c *Client) RefreshToken(ctx context.Context, a *Auth) error {
	if a == nil {
		return newErr(errKindSessionDead, 0, "lobsterai：没有账号")
	}
	if strings.TrimSpace(a.RefreshToken) == "" {
		return newErr(errKindSessionDead, 0, "lobsterai：账号没有 refresh_token")
	}
	payload := c.keyfromPayload(a)
	payload["refreshToken"] = a.RefreshToken
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	status, body, err := c.postJSON(ctx, c.base()+EpAuthRefresh, "", raw, false)
	if err != nil {
		return err
	}
	if e := businessErr(status, body); e != nil {
		return e
	}
	var env struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return fmt.Errorf("lobsterai：续期响应不是 JSON：%w", err)
	}
	if env.Code != 0 {
		return envelopeError(status, env.Code, env.Msg, body)
	}
	var data struct {
		AccessToken  string          `json:"accessToken"`
		RefreshToken string          `json:"refreshToken"`
		ExpiresIn    json.RawMessage `json:"expiresIn"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return fmt.Errorf("lobsterai：续期响应 data 不是对象：%w", err)
	}
	if strings.TrimSpace(data.AccessToken) == "" {
		return errors.New("lobsterai：续期响应缺 accessToken")
	}
	a.AccessToken = data.AccessToken
	if v := strings.TrimSpace(data.RefreshToken); v != "" {
		a.RefreshToken = v
	}
	if exp := intOfRaw(data.ExpiresIn); exp > 0 {
		a.ExpiresAt = time.Now().Add(time.Duration(exp) * time.Second).Unix()
	} else if exp := jwtExpirySeconds(a.AccessToken); exp > 0 {
		a.ExpiresAt = exp
	}
	// latestKeyfrom **刻意不更新**（协议 §3.2）：参考实现 refresh 时也发凭据里的原值。
	// 别顺手改成 time.Now()：上游按 keyfrom 判定身份，改了等于换了个身份。
	return nil
}

// keyfromPayload 组装 keyfrom 身份载荷（refresh 请求体用）。
//
// 键名是**驼峰**（firstKeyfrom / latestKeyfrom / userId），凭据里存的是 snake_case。
// 空值键**不发送**（发空串等于发一个伪身份）。
func (c *Client) keyfromPayload(a *Auth) map[string]any {
	p := map[string]any{"version": c.ClientVersion()}
	if v := a.ExtraOf(ExtraFirstKeyfrom); v != "" {
		p["firstKeyfrom"] = v
	}
	if v := a.ExtraOf(ExtraLatestKeyfrom); v != "" {
		p["latestKeyfrom"] = v
	}
	if v := a.ExtraOf(ExtraUUID); v != "" {
		p["uuid"] = v
	}
	if v := a.ExtraOf(ExtraUserID); v != "" {
		p["userId"] = v
	}
	return p
}

// jwtExpirySeconds 解出 JWT payload 的 exp（秒）；非 JWT / 无 exp 时返回 0。
// 不校验签名：用途仅是从本地凭据自身读出上游自报的到期时刻。
func jwtExpirySeconds(token string) int64 {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return 0
	}
	p := parts[1]
	// base64url 无填充 → 补到 4 的倍数。注意 Go 的 % 保留被除数符号，
	// 直接写 -len(p)%4 在 len%4!=0 时为负，strings.Repeat 负数会 panic。
	if r := len(p) % 4; r != 0 {
		p += strings.Repeat("=", 4-r)
	}
	raw, err := base64URLDecode(p)
	if err != nil {
		return 0
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var payload struct {
		Exp json.Number `json:"exp"`
	}
	if dec.Decode(&payload) != nil {
		return 0
	}
	f, err := payload.Exp.Float64()
	if err != nil || f <= 0 {
		return 0
	}
	// 秒级 JWT（绝大多数）与毫秒级都认：>=1e12 视为毫秒。
	if f >= 1e12 {
		return int64(f) / 1000
	}
	return int64(f)
}

// ---------------------------------------------------------------------------
// 积分（协议 §7.2）
// ---------------------------------------------------------------------------

// CreditSummary 返回余额与明细条目（口径同源，避免两处各算一遍）。
//
// 明细直接映射上游 creditItems[]：包名优先 label、回退 type、再回退「积分包」；
// 到期时间取 expiresAt 并归一到 UTC+8 墙钟的 **RFC3339 精确时刻**
// （上游没给就留空串，前端隐藏整列，不得用零值冒充「永不过期」）。
func (c *Client) CreditSummary(ctx context.Context, a *Auth) (int64, []meta.ResourceItem, error) {
	tok := a.Token()
	if tok == "" {
		return 0, nil, newErr(errKindSessionDead, 0, "lobsterai：账号没有 access_token")
	}
	// 只发 4 个基础头（协议 §2.1：签到/余额不带客户端能力头）。
	status, raw, err := c.getJSON(ctx, c.base()+EpProfileSummary, tok)
	if err != nil {
		return 0, nil, err
	}
	if e := businessErr(status, raw); e != nil {
		return 0, nil, e
	}
	top, perr := decodeObject(raw)
	if perr != nil {
		return 0, nil, fmt.Errorf("lobsterai：积分响应解析失败：%w", perr)
	}
	if code, msg, ok := envelopeCode(top); ok && code != 0 {
		return 0, nil, envelopeError(status, code, msg, raw)
	}
	data := businessObject(top)
	// 总额：data.totalCreditsRemaining，**负数 clamp 到 0**。
	total := intOfRaw(data["totalCreditsRemaining"])
	if total < 0 {
		total = 0
	}
	items := creditItems(data["creditItems"])
	if total == 0 && len(items) == 0 {
		// 协议 §7.2 的空判据：**「总额 0 且无明细」必须与「余额真的为 0」区分**。
		// 用 Passthrough：它的语义是「请求级、不罚号、不轮转」，恰好是这里需要的
		// （这不是会话失效，也不是账号故障）。面板据此显示「查不到」而不是 0。
		return 0, nil, newErr(errKindPassthrough, status,
			"lobsterai：积分接口未给出可解释的数据（总额 0 且无明细）")
	}
	return total, items, nil
}

// creditPackage 明细条目的中间形态（面值要按组二次聚合，故先收集再产出）。
type creditPackage struct {
	name   string
	remain int64
}

// creditItems 解析 data.creditItems[]。
//
// 面值推断：服务端**没有**面值字段，做法是取「同组（同 label/type）有效包剩余量的
// 最大值」当面值 —— 于是 Used = 面值 − 剩余量。这是**展示口径**，不是真实历史消耗。
func creditItems(raw json.RawMessage) []meta.ResourceItem {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err != nil {
		// 非数组 ⇒ 视作「无明细」而不是失败（缺字段 ≠ 查询失败）。
		return nil
	}
	pkgs := make([]creditPackage, 0, len(list))
	expires := make([]string, 0, len(list))
	face := make(map[string]int64, len(list))
	for _, it := range list {
		obj, err := decodeObject(it)
		if err != nil {
			continue // 坏条目只损失自己
		}
		name := strings.TrimSpace(strOfRaw(obj["label"]))
		if name == "" {
			name = strings.TrimSpace(strOfRaw(obj["type"]))
		}
		if name == "" {
			name = "积分包"
		}
		// creditsRemaining 实测可能给字符串（"100.00"），故用宽松取数。
		remain := intOfRaw(obj["creditsRemaining"])
		if remain < 0 {
			remain = 0
		}
		pkgs = append(pkgs, creditPackage{name: name, remain: remain})
		expires = append(expires, dateOfISO(strOfRaw(obj["expiresAt"])))
		if remain > face[name] {
			face[name] = remain
		}
	}
	out := make([]meta.ResourceItem, 0, len(pkgs))
	for i, p := range pkgs {
		total := face[p.name]
		used := total - p.remain
		if used < 0 {
			used = 0
		}
		out = append(out, meta.ResourceItem{
			Name:     p.name,
			Total:    f64(total),
			Used:     f64(used),
			Remain:   f64(p.remain),
			ExpireAt: expires[i],
			// Usable 恒 true：这些包就是本工具消耗的额度池（协议没有专用池概念）。
			Usable: true,
			// Key 留空：上游条目没有稳定 ID 字段，按约定退回 Name 作伪键。
			// 已知限制：同名不同到期日的条目在 ledger 差分里会并成一条。
		})
	}
	return out
}

// ---------------------------------------------------------------------------
// 签到（协议 §7.1 三步流程）
// ---------------------------------------------------------------------------

// CheckinStatus 是签到结果状态（语义对齐旧版 provider.CheckinStatus）。
type CheckinStatus string

const (
	// CheckinClaimed 本次真正领取成功（金额可能为 0：上游未回填 benefit）。
	CheckinClaimed CheckinStatus = "claimed"
	// CheckinAlready 今日已领取（幂等：不算错误）。
	CheckinAlready CheckinStatus = "already_claimed"
	// CheckinNoCampaign 无可用签到活动：可能是活动尚未创建，属于「可重试」状态。
	CheckinNoCampaign CheckinStatus = "no_campaign"
	// CheckinNoToken 本地无可用凭据（可重试，refresh 后可能恢复）。
	CheckinNoToken CheckinStatus = "no_token"
	// CheckinError 其它失败（可重试）。
	CheckinError CheckinStatus = "error"
)

// CheckinReport 单次签到的结构化结果。
type CheckinReport struct {
	Status CheckinStatus
	Msg    string
	Amount int64
}

// DailyCheckinReport 实现每日签到（协议 §7.1 的三步流程）。
//
// 为什么必须结构化而不是只回 error：error 通道分不清「活动还没上线」与「上游故障」
// ——两者都不是「已签到」，却都需要在当日窗口内继续重试，而 Msg 是面板上唯一能
// 说清差别的字段。
//
// 三步流程（每一步的判据都照抄协议 §7.1）：
//
//	① GET /api/client-activities/slot?placement=…&clientVersion=…&containerApiVersion=2&platform=win32
//	   只有 slotState=="available" 且 activityCode 非空才继续；
//	② GET /api/client-activities/{code}/context?configRevision=…
//	   claimedToday==true → 已领取；actions 不含 check_in → inactive；
//	③ POST /api/client-activities/{code}/actions/check_in
//	   body = {configRevision, idempotencyKey: uuid4, payload: {}}
func (c *Client) DailyCheckinReport(ctx context.Context, a *Auth) (CheckinReport, error) {
	tok := a.Token()
	if tok == "" {
		return CheckinReport{Status: CheckinNoToken, Msg: "无 access_token"}, nil
	}

	// ── 第一步：活动槽位 ────────────────────────────────────────────────────
	status, slotRaw, err := c.getJSON(ctx, c.activitySlotURL(), tok)
	if err != nil {
		return CheckinReport{Status: CheckinError, Msg: err.Error()}, err
	}
	if e := businessErr(status, slotRaw); e != nil {
		return CheckinReport{Status: CheckinError, Msg: e.Error()}, e
	}
	top, perr := decodeObject(slotRaw)
	if perr != nil {
		return CheckinReport{Status: CheckinError, Msg: "槽位响应解析失败"}, nil
	}
	if code, msg, ok := envelopeCode(top); ok && code != 0 {
		e := envelopeError(status, code, msg, slotRaw)
		return CheckinReport{Status: CheckinError, Msg: e.Error()}, e
	}
	slotData := businessObject(top)
	slotState := strings.TrimSpace(strOfRaw(slotData["slotState"]))
	activityCode, revision := activityOf(slotData["activity"])
	if slotState != "available" || activityCode == "" {
		// 「活动还没上线／已下线」是可重试状态，不是故障：返回 NoCampaign 并
		// **把 slotState 透出**，面板才看得出区别。
		return CheckinReport{Status: CheckinNoCampaign,
			Msg: fmt.Sprintf("活动槽位不可用（slotState=%q）", slotState)}, nil
	}

	// ── 第二步：活动上下文 ──────────────────────────────────────────────────
	ctxURL := c.base() + ActivityContextPath(activityCode)
	if rev := revisionQuery(revision); rev != "" {
		ctxURL += "?configRevision=" + urlQueryEscape(rev)
	}
	status, ctxRaw, err := c.getJSON(ctx, ctxURL, tok)
	if err != nil {
		return CheckinReport{Status: CheckinError, Msg: err.Error()}, err
	}
	if e := businessErr(status, ctxRaw); e != nil {
		return CheckinReport{Status: CheckinError, Msg: e.Error()}, e
	}
	ctxTop, perr := decodeObject(ctxRaw)
	if perr != nil {
		return CheckinReport{Status: CheckinError, Msg: "活动上下文解析失败"}, nil
	}
	if code, msg, ok := envelopeCode(ctxTop); ok && code != 0 {
		e := envelopeError(status, code, msg, ctxRaw)
		return CheckinReport{Status: CheckinError, Msg: e.Error()}, e
	}
	ctxData := businessObject(ctxTop)
	if state, derr := decodeObject(ctxData["state"]); derr == nil {
		if claimed, ok := boolOfRaw(state["claimedToday"]); ok && claimed {
			// claimedToday===true → 已领取（幂等：不算错误，也不再发起签到）。
			return CheckinReport{Status: CheckinAlready, Msg: "今日已领取"}, nil
		}
	}
	actions := stringList(ctxData["actions"])
	if !contains(actions, ActivityCheckInAction) {
		// 活动存在但**不提供签到动作**（inactive）：可重试。
		return CheckinReport{Status: CheckinNoCampaign,
			Msg: fmt.Sprintf("活动不含 %s 动作（actions=%v）", ActivityCheckInAction, actions)}, nil
	}

	// ── 第三步：签到 ────────────────────────────────────────────────────────
	reqBody := map[string]any{
		// configRevision **原样**回传（数字/字符串都可能，不转换类型）。
		"idempotencyKey": newUUID4(),
		"payload":        map[string]any{},
	}
	if len(revision) > 0 {
		reqBody["configRevision"] = revision
	}
	bodyRaw, err := json.Marshal(reqBody)
	if err != nil {
		return CheckinReport{Status: CheckinError, Msg: "签到请求体编码失败"}, err
	}
	status, claimRaw, err := c.postJSON(ctx, c.base()+ActivityCheckInPath(activityCode), tok, bodyRaw, false)
	if err != nil {
		return CheckinReport{Status: CheckinError, Msg: err.Error()}, err
	}
	if e := businessErr(status, claimRaw); e != nil {
		return CheckinReport{Status: CheckinError, Msg: e.Error()}, e
	}
	claimTop, perr := decodeObject(claimRaw)
	if perr != nil {
		return CheckinReport{Status: CheckinError, Msg: "签到响应解析失败"}, nil
	}
	if code, msg, ok := envelopeCode(claimTop); ok && code != 0 {
		e := envelopeError(status, code, msg, claimRaw)
		return CheckinReport{Status: CheckinError, Msg: e.Error()}, e
	}
	result, err := decodeObject(businessObject(claimTop)["result"])
	if err != nil {
		result = nil
	}
	// 积分三级回退：creditsGranted → rewardCredits → credits；都没有则为 0。
	// 判据是**键是否存在**（不是值是否 > 0）：给了 0 就是 0，不该继续往下回退。
	granted := firstPresent(result, "creditsGranted", "rewardCredits", "credits")
	msg := "签到成功"
	if granted > 0 {
		msg = fmt.Sprintf("签到成功 +%d", granted)
	}
	// ⚠️ 本渠道签到响应**不含连续天数概念**（参考实现恒置 streakDays=0）。
	return CheckinReport{Status: CheckinClaimed, Amount: granted, Msg: msg}, nil
}

// activitySlotURL 槽位查询 URL（协议 §1.3 的固定四参数）。
func (c *Client) activitySlotURL() string {
	return c.base() + EpActivitySlot + "?" + activitySlotQuery(c.ClientVersion()).Encode()
}

// activityOf 取 slot 的 data.activity.{activityCode,configRevision}。
// configRevision 用 RawMessage 原样保留（数字/字符串都可能，转类型就会发错形状）。
func activityOf(raw json.RawMessage) (activityCode string, revision json.RawMessage) {
	obj, err := decodeObject(raw)
	if err != nil {
		return "", nil
	}
	return strings.TrimSpace(strOfRaw(obj["activityCode"])), obj["configRevision"]
}

// revisionQuery 把 configRevision 渲染成 query 值：JSON 字符串取其值，数字/布尔取原文。
func revisionQuery(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	if s := strOfRaw(raw); s != "" {
		return s
	}
	s := strings.TrimSpace(string(raw))
	if s == "null" {
		return ""
	}
	return s
}

// ---------------------------------------------------------------------------
// HTTP 小工具
// ---------------------------------------------------------------------------

// getJSON 发一个带 Bearer 的 GET（业务端点：积分 / 签到），只带 4 个基础头。
func (c *Client) getJSON(ctx context.Context, url, token string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	c.authHeaders(req, token, "application/json", false)
	return c.do(req, 4<<20)
}

// postJSON 发一个 JSON POST。
//
// token 为空时不带 Authorization：exchange / refresh 都是这种形态——凭据在请求体里，
// 带上 Authorization 反而是上游没见过的形态。
func (c *Client) postJSON(ctx context.Context, url, token string, body []byte, withClientMeta bool) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if token == "" {
		credentialHeaders(req)
	} else {
		c.authHeaders(req, token, "application/json", withClientMeta)
	}
	return c.do(req, 4<<20)
}

// do 执行请求并读取响应体（带大小上限）。
func (c *Client) do(req *http.Request, limit int64) (int, []byte, error) {
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, limit))
	return resp.StatusCode, raw, nil
}

// urlQueryEscape 对 query 值做转义（configRevision 可能含 `/` `+` 等）。
func urlQueryEscape(s string) string { return url.QueryEscape(s) }

// activitySlotQuery 槽位查询的固定四参数（协议 §1.3）。
//
// platform 恒发 win32：这是**伪装**桌面客户端形态，与运行环境无关
// （上游按平台下发不同的活动配置）。
func activitySlotQuery(clientVersion string) url.Values {
	q := url.Values{}
	q.Set("placement", ActivityPlacement)
	q.Set("clientVersion", clientVersion)
	q.Set("containerApiVersion", ActivityContainerAPIVersion)
	q.Set("platform", ActivityPlatform)
	return q
}
