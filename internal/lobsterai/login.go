package lobsterai

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// 登录链路常量（协议事实，勿改）。
const (
	// callbackPath 是本机回调路径。portal 前端（ElectronAuth）对它做**严格**判定：
	// hostname==="127.0.0.1" && protocol==="http:" && pathname==="/auth/callback" && port
	// —— 不满足就丢弃 redirect_uri，改发 `lobsterai://auth/callback?code=…` deep-link
	// （只有装了桌面客户端的机器才认）。2026-10-18 读 portal 前端源码实证。
	callbackPath = "/auth/callback"
	// portalLoginPath 是 portal 登录页的 hash 路由。
	portalLoginPath = "/portal#/login"
	// loginSource 固定 electron。
	loginSource = "electron"
)

// ErrPending 表示授权尚未完成（用户还没在浏览器里登录完）。
var ErrPending = errors.New("login pending")

// LoginResult 是一次成功登录的产物。
type LoginResult struct {
	AccessToken  string
	RefreshToken string // 允许空串
	ExpiresAt    int64  // Unix 秒
	ExpiresIn    int64  // 上游下发的秒数原文（0 = 未给）
	UID          string
	Nickname     string
	Domain       string
	APIHost      string

	// keyfrom 四元组（**必须持久化**：refresh 请求体与模型列表 query 都要它们，
	// 少了账号直接不可用）。
	UUID          string
	FirstKeyfrom  string
	LatestKeyfrom string
	UserID        string
}

// ToAuth 把登录结果转成凭据。
func (r LoginResult) ToAuth() *Auth {
	nick := strings.TrimSpace(r.Nickname)
	if nick == "" {
		nick = r.UID // 上游不下发 nickname 时用 uid 兜底，面板至少有可读标识
	}
	return &Auth{
		AccessToken:  r.AccessToken,
		RefreshToken: r.RefreshToken,
		ExpiresAt:    r.ExpiresAt,
		Domain:       orDefault(r.Domain, DomainConst),
		APIHost:      orDefault(r.APIHost, APIBase),
		UID:          r.UID,
		Nickname:     nick,
		Extra:        keyfromExtra(r),
	}
}

// keyfromExtra 组装落进凭据 Extra 的 keyfrom 四元组（键名用协议原文的 snake_case）。
// 全空返回 nil（别写空 map）。
func keyfromExtra(r LoginResult) map[string]string {
	ex := map[string]string{}
	if v := strings.TrimSpace(r.UUID); v != "" {
		ex[ExtraUUID] = v
	}
	if v := strings.TrimSpace(r.FirstKeyfrom); v != "" {
		ex[ExtraFirstKeyfrom] = v
	}
	if v := strings.TrimSpace(r.LatestKeyfrom); v != "" {
		ex[ExtraLatestKeyfrom] = v
	}
	if v := strings.TrimSpace(r.UserID); v != "" {
		ex[ExtraUserID] = v
	}
	if len(ex) == 0 {
		return nil
	}
	return ex
}

// PrepareFlow 创建一条待执行的登录流程并落盘（不监听端口：端口由 worker 绑）。
//
// 为什么 begin 不自己监听：auth.begin 必须**立即返回** AuthURL（前端 window.open 只在
// 用户点击后的瞬态激活窗口内有效），而监听+等回调是长任务，必须交给独立进程。
func PrepareFlow(fs *FlowStore, cfg Config, port int) (*Flow, error) {
	now := time.Now()
	keyfrom := strconv.FormatInt(now.UnixMilli(), 10)
	f := &Flow{
		ID:               newUUID4(),
		State:            newUUID4(),
		LoginUUID:        newUUID4(),
		FirstKeyfrom:     keyfrom,
		LatestKeyfrom:    keyfrom,
		CallbackPort:     port,
		PortalBase:       cfg.PortalBaseURL(),
		APIBase:          cfg.APIBaseURL(),
		VersionURL:       cfg.VersionURLOr(),
		Status:           FlowStarting,
		CreatedAt:        now.Unix(),
		CanPasteCallback: true,
	}
	if err := fs.Save(f); err != nil {
		return nil, err
	}
	return f, nil
}

// BuildAuthURL 拼接 portal 登录 URL。
//
// ⚠️ 文档只写"登录 URL 形态"，**未确认**登录页是否要求参数位于 `#` 之前；
// 这里照文档字面拼接（参数在 `#` 之后），与参考实现同源，不做"看起来更规范"的改写。
func BuildAuthURL(portalBase, redirectURI, state string) string {
	base := strings.TrimRight(strings.TrimSpace(portalBase), "/")
	if base == "" {
		base = PortalBase
	}
	// url.QueryEscape：redirect_uri 里的 `:` `/` 必须被转义，
	// 否则登录页解析 query 时会把 http://127.0.0.1:port/auth/callback 拆错。
	return fmt.Sprintf("%s%s?source=%s&redirect_uri=%s&state=%s",
		base, portalLoginPath, loginSource,
		url.QueryEscape(redirectURI), url.QueryEscape(state))
}

// listenCallback 在 127.0.0.1 上起回调监听。
//
// 只绑环回是**上游硬约束**，不是保守：portal 只接受 127.0.0.1 形态的 redirect_uri
// （见 callbackPath 的注释），监听非环回既没用又多暴露一个「收 code 即换 token」的口子。
//
// port>0 时优先用固定端口（跨机场景靠 `ssh -L 127.0.0.1:<port>:127.0.0.1:<port>`
// 转发），占用/非法则退回随机端口并记日志。
func listenCallback(port int, logf func(string, ...any)) (net.Listener, int, error) {
	if port > 0 && port <= 65535 {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			return ln, port, nil
		}
		if logf != nil {
			logf("lobsterai 固定回调端口 %d 不可用（%v），本次改用随机端口——若你已建端口转发，请检查占用", port, err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, 0, err
	}
	return ln, ln.Addr().(*net.TCPAddr).Port, nil
}

// RunLoopback 执行一次 loopback 登录：绑端口 → 回写流程 → 守候回调 → exchange。
//
// 结束条件（三选一）：
//   - 收到带正确 state 的 code → exchange → 落盘凭据 → FlowSuccess；
//   - 用户拒绝 / state 不符 / 缺少 code → FlowFailed；
//   - 超过 FlowTTL → FlowExpired；
//   - 流程文件被删（auth.cancel）→ 静默退出（返回 nil）。
func RunLoopback(ctx context.Context, fs *FlowStore, st *Store, flowID string, logf func(string, ...any)) error {
	f, err := fs.Load(flowID)
	if err != nil {
		return err
	}
	ln, port, err := listenCallback(f.CallbackPort, logf)
	if err != nil {
		markFailed(fs, flowID, "起回调监听失败: "+err.Error())
		return err
	}
	defer ln.Close()

	redirect := fmt.Sprintf("http://127.0.0.1:%d%s", port, callbackPath)
	f.Port = port
	f.RedirectURI = redirect
	f.AuthURL = BuildAuthURL(f.PortalBase, redirect, f.State)
	f.Status = FlowWaitingUser
	if err := fs.Save(f); err != nil {
		return err
	}
	if logf != nil {
		// 取证日志：redirect_uri 是「浏览器登录完要跳回的地址」，出问题第一时间比对它。
		logf("lobsterai 登录已发起 redirect_uri=%s（portal 应原样跳回此地址）", redirect)
	}

	sess := newLoginSession(f)
	mux := http.NewServeMux()
	mux.HandleFunc(callbackPath, sess.handleCallback)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	timer := time.NewTimer(FlowTTL())
	defer timer.Stop()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			markFailed(fs, flowID, "登录已取消")
			return ctx.Err()
		case <-timer.C:
			markStatus(fs, flowID, FlowExpired, "登录超时（10 分钟未收到授权回调），请重新发起")
			return errors.New("登录超时（10 分钟未收到授权回调），请重新发起")
		case <-tick.C:
			// 流程文件被删 = 用户在面板上取消了登录。
			if _, err := fs.Load(flowID); err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
		case res := <-sess.done:
			if res.err != nil {
				markFailed(fs, flowID, res.err.Error())
				return res.err
			}
			// exchange 失败**不删流程**（网络抖动可重试）：留 FlowFailed 让用户重新发起，
			// 已收到的 code 一次性，不能原地重试。
			if err := finishWithCode(ctx, fs, st, f, res.code); err != nil {
				markFailed(fs, flowID, err.Error())
				return err
			}
			return nil
		}
	}
}

// FinishWithCode 手动提交授权码（auth.finish 的入口，与自动回调走**同一条兑换路径**）。
func FinishWithCode(ctx context.Context, fs *FlowStore, st *Store, flowID, code string) error {
	f, err := fs.Load(flowID)
	if err != nil {
		return err
	}
	if f.Terminal() {
		return fmt.Errorf("登录流程已结束（status=%s）", f.Status)
	}
	if strings.TrimSpace(code) == "" {
		return errors.New("授权码为空")
	}
	return finishWithCode(ctx, fs, st, f, code)
}

// FinishWithCallbackURL 手动提交浏览器跳转后的完整回调地址。
//
// 为什么必须有它：回调地址是 portal 按 redirect_uri **原样跳回**的，而本插件只能给出
// `http://127.0.0.1:<port>/auth/callback`（绝不监听 0.0.0.0）。用户从局域网另一台
// 电脑打开面板时，浏览器跳到的是**他自己机器**的 127.0.0.1:<port> ⇒ 连接被拒、
// 授权码到不了网关，流程只能枯等到超时。本函数不改 portal 侧约定（改不了），
// 只补一条入口：让用户把地址栏里的完整 URL 粘回来。
func FinishWithCallbackURL(ctx context.Context, fs *FlowStore, st *Store, flowID, rawURL string) error {
	f, err := fs.Load(flowID)
	if err != nil {
		return err
	}
	if f.Terminal() {
		return fmt.Errorf("登录流程已结束（status=%s）", f.Status)
	}
	q, port, err := parseCallbackInput(rawURL)
	if err != nil {
		return err
	}
	// 端口自检：多开/重试场景下很容易粘到**上一次**登录的回调地址。
	// 放过去只会得到一个语焉不详的 exchange 失败，故在这里拦下并说清原因。
	if port != 0 && f.Port != 0 && port != f.Port {
		return fmt.Errorf("回调地址的端口 %d 与本次登录的回调口 %d 不一致——多半粘贴的是上一次登录的地址，请用本次登录后跳转的那条 URL",
			port, f.Port)
	}
	ok, msg, _ := applyCallbackValues(q, f.State)
	if !ok {
		return fmt.Errorf("登录失败: %s", msg)
	}
	code := q.Get("code")
	return finishWithCode(ctx, fs, st, f, code)
}

// finishWithCode 用授权码换凭据并落盘（自动回调与手动提交的**唯一**兑换路径）。
func finishWithCode(ctx context.Context, fs *FlowStore, st *Store, f *Flow, code string) error {
	_ = fs.Update(f.ID, func(x *Flow) { x.Status = FlowExchanging })
	res, err := exchangeCode(ctx, f, code)
	if err != nil {
		return err
	}
	a := res.ToAuth()
	if strings.TrimSpace(a.UID) == "" {
		return errors.New("登录成功但无法从令牌解析用户标识")
	}
	path, err := st.Save(a)
	if err != nil {
		return fmt.Errorf("凭据落盘失败: %w", err)
	}
	_ = path
	return fs.Update(f.ID, func(x *Flow) {
		x.Status = FlowSuccess
		x.UID = a.UID
		x.Nickname = a.Nickname
		x.AuthFile = a.AuthFile
		x.Error = ""
	})
}

// exchangeCode 调 `POST {apiBase}/api/auth/exchange` 换凭据（协议 §3.1）。
//
// 请求要点（照抄，别"优化"）：
//   - **不带 Authorization**（凭据在请求体里）；
//   - 体 5 字段：authCode / firstKeyfrom / latestKeyfrom / uuid / version；
//     latestKeyfrom 取**当前毫秒**（与 refresh 刻意不更新它相反）；
//   - version 取 ClientVersionFor(f.VersionURL)（12h 缓存 + 失败回退常量）；
//     版本号地址随流程落盘，配置把 version_url 指向 mock 时不会真出网。
func exchangeCode(ctx context.Context, f *Flow, code string) (LoginResult, error) {
	body, err := json.Marshal(map[string]string{
		"authCode":      code,
		"firstKeyfrom":  f.FirstKeyfrom,
		"latestKeyfrom": strconv.FormatInt(time.Now().UnixMilli(), 10),
		"uuid":          f.LoginUUID,
		"version":       ClientVersionFor(f.VersionURL),
	})
	if err != nil {
		return LoginResult{}, err
	}
	base := strings.TrimRight(strings.TrimSpace(f.APIBase), "/")
	if base == "" {
		base = APIBase
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+EpAuthExchange, strings.NewReader(string(body)))
	if err != nil {
		return LoginResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", UserAgent)
	// 刻意**不**设置 Authorization。

	resp, err := (&http.Client{Timeout: RequestTimeout}).Do(req)
	if err != nil {
		return LoginResult{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return parseExchange(resp.StatusCode, raw, f)
}

// parseExchange 解析并**硬校验** exchange 响应。
//
// 错误文案一律**不带响应体原文**：exchange 响应体里就是 access/refresh token，
// 而这些文案会进日志（零 token 纪律）。只透出上游自己声明的信封 code / msg。
func parseExchange(status int, raw []byte, f *Flow) (LoginResult, error) {
	if status >= 400 {
		return LoginResult{}, fmt.Errorf("exchange 失败 http %d：%s", status, envelopeErr(raw))
	}
	var env struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return LoginResult{}, fmt.Errorf("exchange 响应不是 JSON（%v）", err)
	}
	if env.Code != 0 {
		return LoginResult{}, fmt.Errorf("exchange 被拒：code=%d msg=%s", env.Code, truncate(env.Msg, 200))
	}
	// `data` 必须是**对象**：null（字面量 null / 空 / 缺失）一律拒——按"缺 accessToken"
	// 处理，绝不落半成品凭据。
	if len(env.Data) == 0 || string(env.Data) == "null" {
		return LoginResult{}, errors.New("exchange 响应缺 data 对象")
	}
	var data struct {
		AccessToken  string `json:"accessToken"`
		RefreshToken string `json:"refreshToken"`
		ExpiresIn    int64  `json:"expiresIn"` // 单位：**秒**
		User         struct {
			// 三个 ID 字段都可能是字符串或数字，用 RawMessage 再归一，
			// 避免把数字形态的 id 静默丢成空串。
			ID       json.RawMessage `json:"id"`
			YID      json.RawMessage `json:"yid"`
			UserID   json.RawMessage `json:"userId"`
			Nickname string          `json:"nickname"`
		} `json:"user"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return LoginResult{}, fmt.Errorf("exchange 响应 data 不是对象（%v）", err)
	}
	if strings.TrimSpace(data.AccessToken) == "" {
		return LoginResult{}, errors.New("exchange 响应缺 accessToken（不落半成品凭据）")
	}
	expiresIn := data.ExpiresIn
	if expiresIn < 0 {
		expiresIn = 0
	}
	return LoginResult{
		AccessToken:  data.AccessToken,
		RefreshToken: data.RefreshToken,
		ExpiresAt:    expiresAtSeconds(expiresIn, data.AccessToken),
		ExpiresIn:    expiresIn,
		UID:          deriveUID(data.User.ID, data.User.UserID, data.User.YID, json.RawMessage(data.AccessToken)),
		Nickname:     data.User.Nickname,
		Domain:       DomainConst,
		APIHost:      orDefault(strings.TrimRight(strings.TrimSpace(f.APIBase), "/"), APIBase),
		UUID:         f.LoginUUID,
		FirstKeyfrom: f.FirstKeyfrom,
		// latestKeyfrom 用**凭据里的原值**（= 登录时刻），不是 exchange 请求体里那个
		// 当前时刻：请求体那一份是一次性载荷，持久化这份要与 refresh 的语义一致
		// （refresh 刻意不更新 latestKeyfrom）。
		LatestKeyfrom: f.LatestKeyfrom,
		UserID:        jsonIDString(data.User.YID),
	}, nil
}

// deriveUID 是 uid 的四级回退：
//
//	user.id → user.userId → user.yid → sha256(accessToken) 的 hex 前 16 字符
//
// ⚠️ 刻意**不插入** JWT `sub` 一级：参考实现明确不插，以免与外部实现分叉。
//
// 已知代价（如实标注）：只有落到第 4 级时，"同一账号重复登录"会得到**新的** uid
// （access_token 每次都是新签发的）→ 写成新文件而不是覆盖旧文件；旧文件由面板
// 「删除账号」清理即可。前三级是上游稳定 ID，不受影响。
func deriveUID(ids ...json.RawMessage) string {
	accessToken := ""
	if n := len(ids); n > 0 {
		accessToken = string(ids[n-1])
		ids = ids[:n-1]
	}
	for _, raw := range ids {
		if s := jsonIDString(raw); s != "" {
			return s
		}
	}
	sum := sha256.Sum256([]byte(accessToken))
	return hex.EncodeToString(sum[:])[:16]
}

// expiresAtSeconds 计算凭据的到期时刻（**Unix 秒**），拿不到就返回 0（留空）。
//
// 单位说明：协议侧的 expires_at 是毫秒字符串，而本工具凭据的既有单位是**秒**
// （Expired / jwtExpiry 都按秒）。落盘到凭据文件的是本工具自己的格式，故这里统一按秒给出。
func expiresAtSeconds(expiresIn int64, accessToken string) int64 {
	if expiresIn > 0 {
		return time.Now().Add(time.Duration(expiresIn) * time.Second).Unix()
	}
	if sec := jwtExpirySeconds(accessToken); sec > 0 {
		return sec
	}
	return 0 // 都拿不到 → 留空（0=未知；面板据此不显示到期时间）
}

// jsonIDString 把上游可能给字符串/数字的 ID 字段归一成**非空字符串**。
func jsonIDString(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return ""
	}
	if strings.HasPrefix(s, `"`) {
		var v string
		if json.Unmarshal(raw, &v) != nil {
			return ""
		}
		return strings.TrimSpace(v)
	}
	var n json.Number
	if json.Unmarshal(raw, &n) != nil {
		return ""
	}
	return strings.TrimSpace(n.String())
}

// envelopeErr 从响应体里只取信封字段（code / msg）用于错误文案，**绝不回显 data**。
func envelopeErr(raw []byte) string {
	var env struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &env) != nil {
		return "（响应体非 JSON，未记录：避免凭据进入日志）"
	}
	msg := truncate(env.Msg, 200)
	if msg == "" {
		msg = "（上游未给出 msg）"
	}
	return fmt.Sprintf("code=%d msg=%s", env.Code, msg)
}

// base64URLDecode 解 base64url（容忍标准表与无填充两种变体）。
func base64URLDecode(s string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.RawStdEncoding.DecodeString(s)
}

// truncate 压成单行并按 rune 截断（错误文案会进单行日志）。
func truncate(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	return string(rs[:n])
}

// markFailed 把流程置为失败并记下原因。
func markFailed(fs *FlowStore, flowID, msg string) {
	_ = fs.Update(flowID, func(f *Flow) {
		f.Status = FlowFailed
		f.Error = msg
	})
}

// markStatus 把流程置为指定状态并记下原因。
func markStatus(fs *FlowStore, flowID, status, msg string) {
	_ = fs.Update(flowID, func(f *Flow) {
		f.Status = status
		f.Error = msg
	})
}

// orDefault 返回 s，空则返回 def。
func orDefault(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return s
}
