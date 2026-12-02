// Package channel 是 lobsterai-ext（有道龙虾）渠道插件的实现：控制面 + 会话面同一份方法表。
//
// 运行形态（与 raccoon-ext / qwenwork-ext 一致）：`call` 一次性（stdin 一条 invoke →
// 事件 + result → 退出）与 `stdio` 常连；core 一律用 call，无常驻进程。
//
// 数据目录（<data>）：
//
//	<data>/auths/lobsterai-<uid>.json   凭据（token 只落此处，永不过 IPC）
//	<data>/auths/flows/<flow_id>.json   登录流程状态（跨进程：begin/status/finish）
//	<data>/config.json                  渠道配置
//	<data>/logs/lobsterai.log           日志
//	<data>/stat/                        渠道自记统计
//
// ⚠️ 三个主机不要混（协议事实，见 internal/lobsterai/constants.go）：
//   - 数据面 APIBase（对话/目录/积分/签到/续期）
//   - 登录 portal PortalBase（**与 API 同 IP 但上游拆成两个字段**，勿互相顶替）
//   - 版本号 VersionURL（第三方域，无需 Authorization）
package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"wild-work3/lobsterai-ext/internal/lobsterai"
	"github.com/wild-work3/ww3-protocol/authflow"
	"github.com/wild-work3/ww3-protocol/chat"
	"github.com/wild-work3/ww3-protocol/cli"
	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/meta"
	"github.com/wild-work3/ww3-protocol/plugin"
	"github.com/wild-work3/ww3-protocol/stat"
)

// PluginID 是插件 ID（模型命名空间前缀同为 lobsterai）。
const PluginID = "lobsterai"

// Log 是插件进程级日志器（main 里初始化；nil 时静默）。
var Log *cli.Logger

// Manifest 返回插件清单。
func Manifest() meta.Manifest {
	return meta.Manifest{
		ID:              PluginID,
		Name:            "有道龙虾（LobsterAI）",
		DefaultChannels: []meta.DefaultChannel{{ID: PluginID, Name: "LobsterAI", Config: map[string]any{}}},
		Version:         "1.0.1",
		Protocol:        meta.ProtocolRng{Min: 1, Max: 1},
		Execution: meta.Execution{
			Control:      plugin.ModeCall,
			Conversation: plugin.ModeCall,
			MaxWorkers:   4,
		},
		Capabilities: meta.Capabilities{
			Control: []string{
				"models.list", "config.schema", "config.get", "config.set",
				"auth.methods", "auth.begin", "auth.status", "auth.finish", "auth.cancel",
				"accounts.list", "accounts.resource_detail", "accounts.refresh", "accounts.checkin",
				"credits.get", "stats.get", "health.check", "ping",
			},
			Conversation: []string{"chat.generate"},
		},
		Icon:  "lobsterai",
		Color: "#0e7490",
		Description: "有道龙虾渠道：loopback_callback 浏览器登录（支持粘贴回调地址兜底），" +
			"OpenAI 兼容 SSE，模型前缀 lobsterai。",
	}
}

// Daemon 是控制面状态（凭据仓库 + 登录流程目录 + 统计）。
type Daemon struct {
	dataDir string
	store   *lobsterai.Store
	flow    *lobsterai.FlowStore
	stat    *stat.Store
}

// NewDaemon 创建控制面（dataDir 由 core 通过 --data 注入）。
func NewDaemon(dataDir string) *Daemon {
	return &Daemon{
		dataDir: dataDir,
		store:   lobsterai.NewStore(dataDir),
		flow:    lobsterai.NewFlowStore(dataDir),
		stat:    stat.OpenFor(dataDir, PluginID),
	}
}

// Serve 运行插件（唯一形态 call，W3-65）。
func Serve(ctx context.Context, dataDir string, in io.Reader, out io.Writer) error {
	r := registry(NewDaemon(dataDir))
	// W3-59：请求/响应落盘（WW3_TRACE=1 时生效），联调复盘看「core 发了什么 / 我们回了什么」。
	r.SetTrace(cli.Trace(dataDir, PluginID))
	_ = plugin.ModeCall // 唯一形态（W3-65）：conversation/control 都只走 call
	return r.ServeOnce(ctx, in, out)
}

// registry 组装完整方法表（控制面 + 会话面）。
func registry(d *Daemon) *plugin.Registry {
	r := plugin.New()
	r.Lifecycle(Manifest())

	r.Handle("config.schema", func(_ context.Context, _ Raw) (Raw, *Err) {
		return mustJSON(configSchema()), nil
	})
	r.Handle("config.get", func(_ context.Context, p Raw) (Raw, *Err) {
		cfg := mergeOne(d.loadConfig(), parseConfig(p))
		return mustJSON(map[string]any{"config": cfg}), nil
	})
	r.Handle("config.set", func(_ context.Context, p Raw) (Raw, *Err) {
		cfg := mergeOne(d.loadConfig(), parseConfig(p))
		if err := d.saveConfig(cfg); err != nil {
			return nil, errf(errkind.BadParams, errkind.ScopeRequest, "保存配置失败: %v", err)
		}
		return mustJSON(map[string]any{"ok": true}), nil
	})

	r.Handle("auth.methods", d.authMethods)
	r.Handle("auth.begin", d.authBegin)
	r.Handle("auth.status", d.authStatus)
	r.Handle("auth.finish", d.authFinish)
	r.Handle("auth.cancel", d.authCancel)

	r.Handle("accounts.list", d.accountsList)
	r.Handle("accounts.resource_detail", d.resourceDetail)
	r.Handle("accounts.refresh", d.accountRefresh)
	r.Handle("accounts.checkin", d.accountCheckin)
	r.Handle("models.list", d.modelsList)
	r.Handle("credits.get", d.creditsGet)
	r.Handle("stats.get", d.statsGet)

	r.HandleStream("chat.generate", d.generate)
	return r
}

// ---------- 配置 ----------

func (d *Daemon) configPath() string {
	if d.dataDir == "" {
		return ""
	}
	return filepath.Join(d.dataDir, "config.json")
}

func (d *Daemon) loadConfig() lobsterai.Config {
	p := d.configPath()
	if p == "" {
		return lobsterai.Config{}
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return lobsterai.Config{}
	}
	var cfg lobsterai.Config
	_ = json.Unmarshal(b, &cfg)
	return cfg
}

// saveConfig 原子落盘（目录 0700、文件 0600）。
func (d *Daemon) saveConfig(cfg lobsterai.Config) error {
	p := d.configPath()
	if p == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// mergeOne 用 in 的非空字段覆盖 base。
func mergeOne(base, in lobsterai.Config) lobsterai.Config {
	if in.Proxy != "" {
		base.Proxy = in.Proxy
	}
	if in.Timeout != 0 {
		base.Timeout = in.Timeout
	}
	if in.BaseURL != "" {
		base.BaseURL = in.BaseURL
	}
	if in.PortalURL != "" {
		base.PortalURL = in.PortalURL
	}
	if in.VersionURL != "" {
		base.VersionURL = in.VersionURL
	}
	if in.Auth != "" {
		base.Auth = in.Auth
	}
	return base
}

// parseConfig 解析 core 下发的渠道配置。
//
// 两种形态都要认：控制面方法给 `{"config":{...}}` 包装形，会话面给
// `channel_config` 直传形。**先试包装形再试直接形**（包装形的字段名不会与
// Config 的字段名撞，故顺序不会误判）。
func parseConfig(p Raw) lobsterai.Config {
	var w struct {
		Config lobsterai.Config `json:"config"`
	}
	if err := json.Unmarshal(p, &w); err == nil && !isZeroConfig(w.Config) {
		return w.Config
	}
	var direct lobsterai.Config
	_ = json.Unmarshal(p, &direct)
	return direct
}

func isZeroConfig(c lobsterai.Config) bool {
	return c.Proxy == "" && c.Timeout == 0 && c.BaseURL == "" &&
		c.PortalURL == "" && c.VersionURL == "" && c.Auth == ""
}

// channelConfig 解析 chat.generate 参数里的 channel_config 字段。
func channelConfig(raw Raw) lobsterai.Config {
	var w struct {
		ChannelConfig json.RawMessage `json:"channel_config"`
	}
	_ = json.Unmarshal(raw, &w)
	if len(w.ChannelConfig) == 0 {
		return lobsterai.Config{}
	}
	return lobsterai.ParseConfig(w.ChannelConfig)
}

// mergeConfig 用请求内嵌的渠道配置覆盖外层配置（非空字段优先）。
//
// 必须做：会话面每个请求只带 channel_config，不读 <data>/config.json，
// 漏了这一步会出现「面板里配了 base_url/proxy，对话却打默认上游」的鬼故事。
func mergeConfig(cfg lobsterai.Config, req chat.GenerateRequest) lobsterai.Config {
	return mergeOne(cfg, lobsterai.ParseConfig(req.ChannelConfig))
}

// uidOf 解析 params 里的账号选择。
func uidOf(p Raw) string {
	var w struct {
		UID string `json:"uid"`
	}
	_ = json.Unmarshal(p, &w)
	return w.UID
}

func configSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"proxy": map[string]any{
				"type":        "string",
				"title":       "代理",
				"description": "HTTP(S) 代理，例如 http://127.0.0.1:7890（可省略 scheme）",
			},
			"timeout": map[string]any{
				"type":        "integer",
				"title":       "超时（秒）",
				"default":     300,
				"description": "控制面请求超时（秒）；流式对话另用 90s 空闲看门狗，不受此项影响",
			},
			"base_url": map[string]any{
				"type":        "string",
				"title":       "数据面基址",
				"default":     lobsterai.APIBase,
				"description": "对话/目录/积分/签到/续期走这个主机；联调时可指向本机 mock",
			},
			"portal_url": map[string]any{
				"type":        "string",
				"title":       "登录 portal 基址",
				"default":     lobsterai.PortalBase,
				"description": "登录页所在主机（与数据面同 IP 但是两个主机名，**不要**填成 base_url）",
			},
			"version_url": map[string]any{
				"type":        "string",
				"title":       "版本号查询地址",
				"default":     lobsterai.VersionURL,
				"description": "客户端版本号来源（第三方域，无需鉴权）；失败回退内置版本",
			},
			"auth": map[string]any{
				"type":        "string",
				"title":       "指定凭据",
				"description": "指定使用某个凭据文件名（多账号时用）",
			},
		},
	}
}

// ---------- 登录（loopback_callback）----------

func (d *Daemon) authMethods(_ context.Context, _ Raw) (Raw, *Err) {
	return mustJSON(authflow.MethodsResult{
		Methods: []authflow.Method{{
			ID:    "loopback",
			Type:  authflow.TypeLoopback,
			Label: "浏览器登录",
			Description: "在浏览器打开有道龙虾登录页，授权完成后自动回调本机 127.0.0.1；" +
				"跨机/回调不通时可粘贴浏览器地址栏里的整条回调 URL 完成登录。",
			Default: true,
		}},
		Note: "登录成功后凭据保存在插件私有目录，不会经 IPC 传输。" +
			"回调口只绑 127.0.0.1（上游硬约束），跨机请用粘贴回调地址。",
		Region: "",
	}), nil
}

// authBegin 发起登录：落流程 → 拉起分离的 login-worker 子进程 → 短轮询拿 AuthURL。
//
// 为什么必须分离子进程：auth.begin 要**立即返回** AuthURL（前端 window.open 只在
// 用户点击的瞬态激活窗口内有效），而监听回调端口 + 等用户授权是分钟级长任务。
func (d *Daemon) authBegin(ctx context.Context, p Raw) (Raw, *Err) {
	var req authflow.BeginRequest
	if err := json.Unmarshal(p, &req); err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "参数解析失败: %v", err)
	}
	cfg := parseConfig(p)
	d.flow.GC() // 顺手清理僵尸流程（终态且超过 3×TTL）
	f, err := lobsterai.PrepareFlow(d.flow, cfg, 0)
	if err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "创建登录流程失败: %v", err)
	}
	if err := d.spawnLogin(f.ID); err != nil {
		_ = d.flow.Delete(f.ID)
		return nil, errf(errkind.Conn, errkind.ScopeChannel, "启动登录进程失败: %v", err)
	}
	authURL, callbackURL, status := d.waitFlowURL(ctx, f.ID, 5*time.Second)
	if authURL == "" && status == lobsterai.FlowFailed {
		msg := "登录进程启动后未就绪"
		if ff, lerr := d.flow.Load(f.ID); lerr == nil && ff.Error != "" {
			msg = ff.Error
		}
		_ = d.flow.Delete(f.ID)
		return nil, errf(errkind.Conn, errkind.ScopeChannel, "发起登录失败: %s", msg)
	}
	return mustJSON(authflow.BeginResult{
		FlowID:           f.ID,
		Type:             authflow.TypeLoopback,
		Method:           orDefault(req.Method, "loopback"),
		AuthURL:          authURL,
		CallbackURL:      callbackURL,
		State:            string(authflow.StateWaitingUser),
		Prompt:           "请在浏览器中完成登录；若浏览器提示无法访问 127.0.0.1，请把地址栏里的整条回调 URL 粘贴回面板。",
		ExpiresAt:        time.Now().Add(lobsterai.FlowTTL()).Format(time.RFC3339),
		CanPasteCallback: true,
		NextPollMS:       2000,
	}), nil
}

// spawnLogin 起一个分离的 login-worker 子进程（自身内部子命令），由其监听回调端口。
//
// 三个 Std* 全 nil：子进程不能碰协议 stdout（那是父进程的 IPC 通道）。
func (d *Daemon) spawnLogin(flowID string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	args := []string{lobsterai.LoginWorkerCmd, "--flow", flowID}
	if d.dataDir != "" {
		args = append(args, "--data", d.dataDir)
	}
	cmd := exec.Command(exe, args...)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	cmd.Env = os.Environ()
	return cmd.Start()
}

// waitFlowURL 轮询流程文件直到 worker 绑好端口回写 AuthURL，或流程进终态/超时。
func (d *Daemon) waitFlowURL(ctx context.Context, flowID string, d2 time.Duration) (authURL, callbackURL, status string) {
	deadline := time.Now().Add(d2)
	for {
		if f, err := d.flow.Load(flowID); err == nil {
			status = f.Status
			switch f.Status {
			case lobsterai.FlowWaitingUser, lobsterai.FlowSuccess:
				if f.AuthURL != "" {
					return f.AuthURL, f.RedirectURI, f.Status
				}
			case lobsterai.FlowFailed, lobsterai.FlowExpired, lobsterai.FlowCancelled:
				return f.AuthURL, f.RedirectURI, f.Status
			}
		}
		if time.Now().After(deadline) {
			return "", "", lobsterai.FlowStarting
		}
		select {
		case <-ctx.Done():
			return "", "", lobsterai.FlowStarting
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// authStatus 总是返回 StatusResult（错误以 Error 字段承载，Go error 为 nil）。
//
// success 分支必须回传**完整** StatusResult（含 Account）：网关据此补账落库。
func (d *Daemon) authStatus(_ context.Context, p Raw) (Raw, *Err) {
	var req authflow.StatusRequest
	if err := json.Unmarshal(p, &req); err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "参数解析失败: %v", err)
	}
	if strings.TrimSpace(req.FlowID) == "" {
		return mustJSON(authflow.StatusResult{
			State: authflow.StateFailed,
			Hint:  "缺少 flow_id",
			Error: &authflow.Error{Kind: string(errkind.BadParams), Message: "缺少 flow_id"},
		}), nil
	}
	f, err := d.flow.Load(req.FlowID)
	if err != nil {
		return mustJSON(authflow.StatusResult{
			State: authflow.StateFailed,
			Hint:  "登录流程不存在或已过期",
			Error: &authflow.Error{Kind: string(errkind.NotFound), Message: "登录流程不存在或已过期"},
		}), nil
	}
	res := authflow.StatusResult{State: authflow.State(f.Status), Hint: f.Error}
	switch f.Status {
	case lobsterai.FlowStarting:
		res.State = authflow.StateWaitingUser
		res.Hint = orDefault(res.Hint, "正在启动本机回调监听…")
		res.NextPollMS = 500
	case lobsterai.FlowWaitingUser:
		res.State = authflow.StateWaitingUser
		res.Hint = orDefault(res.Hint, "请在浏览器中完成登录")
		res.NextPollMS = 2000
	case lobsterai.FlowExchanging:
		res.State = authflow.StateWaitingCallback
		res.Hint = "已收到授权，正在换取凭据…"
		res.NextPollMS = 500
	case lobsterai.FlowSuccess:
		res.State = authflow.StateSuccess
		res.NextPollMS = 0
		res.Account = d.loginAccount(f)
	case lobsterai.FlowFailed:
		res.State = authflow.StateFailed
		res.Error = &authflow.Error{Kind: string(errkind.Auth), Message: orDefault(f.Error, "登录失败")}
	case lobsterai.FlowExpired:
		res.State = authflow.StateExpired
		res.Error = &authflow.Error{Kind: string(errkind.Auth), Message: orDefault(f.Error, "登录流程已过期，请重新发起")}
	case lobsterai.FlowCancelled:
		res.State = authflow.StateCancelled
	default:
		res.State = authflow.StateFailed
		res.Error = &authflow.Error{Kind: string(errkind.Auth), Message: "登录流程状态未知: " + f.Status}
	}
	if authflow.State(res.State).Terminal() {
		res.NextPollMS = 0
	}
	return mustJSON(res), nil
}

// loginAccount 把流程终态的账号事实拼成 authflow.Account（凭据内容绝不上报）。
func (d *Daemon) loginAccount(f *lobsterai.Flow) *authflow.Account {
	if f == nil || f.AuthFile == "" {
		return nil
	}
	uid, nick, exp := f.UID, f.Nickname, ""
	if a, err := d.store.Load(f.AuthFile); err == nil {
		uid = orDefault(a.UID, uid)
		nick = orDefault(a.Nickname, nick)
		exp = a.ExpiresAtText()
	}
	if uid == "" {
		return nil
	}
	return &authflow.Account{
		UID:       uid,
		Nickname:  orDefault(nick, uid),
		ChannelID: PluginID,
		Region:    lobsterai.AuthPrefix,
		ExpiresAt: exp,
		LoginKind: string(authflow.TypeLoopback),
		AuthFile:  f.AuthFile,
	}
}

// authFinish 是人工粘贴回调地址的兜底入口（CanPasteCallback=true）。
//
// 两条入口（callback_url / values.code）走**同一条**兑换路径，且成功/失败后都必须
// 回传完整 StatusResult（含 Account），否则网关不会补账。
func (d *Daemon) authFinish(ctx context.Context, p Raw) (Raw, *Err) {
	var req authflow.FinishRequest
	if err := json.Unmarshal(p, &req); err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "参数解析失败: %v", err)
	}
	if strings.TrimSpace(req.FlowID) == "" {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "缺少 flow_id")
	}
	if raw := strings.TrimSpace(req.CallbackURL); raw != "" {
		if err := lobsterai.FinishWithCallbackURL(ctx, d.flow, d.store, req.FlowID, raw); err != nil {
			k := loginErrKind(err)
			return nil, errf(k, scopeOfKind(k), "完成登录失败: %v", err)
		}
		// 必须回传完整 StatusResult（含 Account），否则网关只会缓存这个精简结果
		// 而不会调 status 补账，账号永远落不了库。
		return d.authStatus(ctx, p)
	}
	if code := strings.TrimSpace(req.Values["code"]); code != "" {
		if err := lobsterai.FinishWithCode(ctx, d.flow, d.store, req.FlowID, code); err != nil {
			k := loginErrKind(err)
			return nil, errf(k, scopeOfKind(k), "完成登录失败: %v", err)
		}
		return d.authStatus(ctx, p)
	}
	return nil, errf(errkind.BadParams, errkind.ScopeRequest, "请提供回调地址（callback_url）或授权码（values.code）")
}

// loginErrKind 把登录阶段的错误归到登录域。
//
// 登录失败（state 不匹配 / 端口不对 / 缺 code / exchange 被拒）是**用户可修正**的
// 输入问题，不是渠道故障：归 Conn/Channel 会让网关把整个渠道当不可用冷却。
func loginErrKind(err error) errkind.Kind {
	if err == nil {
		return errkind.Auth
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errkind.Cancel
	}
	var ae *lobsterai.Error
	if errors.As(err, &ae) && ae != nil {
		switch ae.Kind {
		case errkind.SessionDead, errkind.Auth, errkind.SoftRate, errkind.HardCredit:
			return ae.Kind
		}
	}
	if errors.Is(err, os.ErrNotExist) {
		return errkind.NotFound
	}
	return errkind.Auth
}

// authCancel 取消登录：先写终态再删流程文件。
//
// 顺序不能反：worker 每秒 Load 一次流程文件，文件消失就静默退出（这是取消信号），
// 所以想留下"用户取消"的痕迹必须**先**落状态。
func (d *Daemon) authCancel(_ context.Context, p Raw) (Raw, *Err) {
	var req authflow.CancelRequest
	_ = json.Unmarshal(p, &req)
	if strings.TrimSpace(req.FlowID) == "" {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "缺少 flow_id")
	}
	if _, err := d.flow.Load(req.FlowID); err != nil {
		// 已经不存在（已成功/已过期/已取消）视为幂等成功。
		return mustJSON(map[string]any{"ok": true}), nil
	}
	_ = d.flow.Update(req.FlowID, func(f *lobsterai.Flow) {
		if !f.Terminal() {
			f.Status = lobsterai.FlowCancelled
			f.Error = "用户取消登录"
		}
	})
	if err := d.flow.Delete(req.FlowID); err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "取消登录失败: %v", err)
	}
	return mustJSON(map[string]any{"ok": true}), nil
}

// ---------- 账号 ----------

func (d *Daemon) accountsList(_ context.Context, _ Raw) (Raw, *Err) {
	list, _ := d.store.List()
	out := make([]meta.AccountInfo, 0, len(list))
	for _, a := range list {
		uid := a.UID
		if uid == "" {
			uid = a.AuthFile
		}
		status := "ok"
		if a.Expired() {
			status = "expired"
		}
		out = append(out, meta.AccountInfo{
			UID:       uid,
			Nickname:  a.Nickname,
			Status:    status,
			LoginKind: string(authflow.TypeLoopback),
			ExpiresAt: a.ExpiresAtText(),
			ChannelID: PluginID,
			Region:    a.RegionOf(),
			Prefixes:  []string{lobsterai.AuthPrefix},
			AuthFile:  a.AuthFile,
		})
	}
	return mustJSON(map[string]any{"accounts": out}), nil
}

func (d *Daemon) resourceDetail(ctx context.Context, p Raw) (Raw, *Err) {
	cfg := parseConfig(p)
	a, aerr := d.account(ctx, cfg, uidOf(p))
	if aerr != nil {
		return nil, errf(aerr.Kind, scopeOfKind(aerr.Kind), "%s", aerr.Msg)
	}
	_, items, err := d.client(cfg).CreditSummary(ctx, a)
	if err != nil {
		e := lobsterai.AsError(err, errkind.Server)
		return nil, errf(e.Kind, scopeOfKind(e.Kind), "获取额度明细失败: %s", e.Msg)
	}
	if items == nil {
		items = []meta.ResourceItem{}
	}
	d.appendStat(statRecord{Kind: stat.KindCredits, OK: true, Account: a.AuthFile}, cfg)
	// 契约（W3-17 / docs/WW3_FRONTEND_API.md §3.4）：额度明细返回**裸数组**，
	// 前端直接 map 渲染；余额由 accounts.list / credits.get 承载。
	return mustJSON(items), nil
}

func (d *Daemon) accountRefresh(ctx context.Context, p Raw) (Raw, *Err) {
	cfg := parseConfig(p)
	a, aerr := d.pickAuth(cfg, uidOf(p))
	if aerr != nil {
		return nil, errf(aerr.Kind, scopeOfKind(aerr.Kind), "%s", aerr.Msg)
	}
	if a.RefreshToken == "" {
		return nil, errf(errkind.Auth, errkind.ScopeAccount, "凭据缺少 refreshToken，无法刷新（请重新登录）")
	}
	c := d.client(cfg)
	if err := c.RefreshToken(ctx, a); err != nil {
		e := lobsterai.AsError(err, errkind.SessionDead)
		return nil, errf(e.Kind, scopeOfKind(e.Kind), "刷新凭据失败: %s", e.Msg)
	}
	if _, err := d.store.Save(a); err != nil {
		return nil, errf(errkind.AccountFault, errkind.ScopeAccount, "写回凭据失败: %v", err)
	}
	d.appendStat(statRecord{Kind: stat.KindAuth, OK: true, Account: a.AuthFile}, cfg)
	msg := "已刷新"
	if bal, _, err := c.CreditSummary(ctx, a); err == nil {
		msg = fmt.Sprintf("已刷新，剩余 %d 积分", bal)
	}
	return mustJSON(map[string]any{"ok": true, "message": msg}), nil
}

// accountCheckin 每日签到（三步流程，见 lobsterai.DailyCheckinReport）。
//
// 多账号：按 uid/AuthFile 过滤；全部失败才报错（部分成功要能把成功消息带回去）。
func (d *Daemon) accountCheckin(ctx context.Context, p Raw) (Raw, *Err) {
	cfg := parseConfig(p)
	uid := uidOf(p)
	list, _ := d.store.List()
	var targets []*lobsterai.Auth
	for _, a := range list {
		if uid != "" && a.AuthFile != uid && a.UID != uid {
			continue
		}
		targets = append(targets, a)
	}
	if len(targets) == 0 {
		return nil, errf(errkind.Auth, errkind.ScopeAccount, "该渠道尚未登录，请先在面板完成登录")
	}
	var msgs []string
	failed := 0
	for _, a := range targets {
		c := d.client(cfg)
		if a.Expired() && a.RefreshToken != "" {
			if err := c.RefreshToken(ctx, a); err == nil {
				if _, serr := d.store.Save(a); serr != nil && Log != nil {
					Log.Errorf("签到前写回凭据失败: %v", serr)
				}
			}
		}
		res, err := c.DailyCheckinReport(ctx, a)
		ok := err == nil && (res.Status == lobsterai.CheckinClaimed || res.Status == lobsterai.CheckinAlready)
		d.appendStat(statRecord{
			Kind:    stat.KindCheckin,
			OK:      ok,
			Account: a.AuthFile,
			ErrKind: checkinErrKind(res, err),
		}, cfg)
		if err != nil {
			failed++
			if res.Msg != "" {
				msgs = append(msgs, res.Msg)
			} else {
				msgs = append(msgs, err.Error())
			}
			continue
		}
		if res.Msg != "" {
			msgs = append(msgs, res.Msg)
		}
	}
	if failed == len(targets) {
		return nil, errf(errkind.Client, errkind.ScopeAccount, "签到失败: %s", strings.Join(msgs, "; "))
	}
	return mustJSON(map[string]any{"ok": true, "message": strings.Join(msgs, "; ")}), nil
}

// checkinErrKind 把签到结果归一成统计用的错误标签（成功返回空）。
func checkinErrKind(res lobsterai.CheckinReport, err error) string {
	if err != nil {
		return string(lobsterai.AsError(err, errkind.Client).Kind)
	}
	switch res.Status {
	case lobsterai.CheckinClaimed, lobsterai.CheckinAlready:
		return ""
	case lobsterai.CheckinNoCampaign:
		return string(errkind.NotFound)
	case lobsterai.CheckinNoToken:
		return string(errkind.SessionDead)
	default:
		return string(errkind.Client)
	}
}

// ---------- 模型 / 积分 / 统计 ----------

// modelsList 拉模型目录。
//
// 无凭据时返回**静态兜底表**（目录门控语义：面板要能看到模型才知道能不能登录用），
// 但不会伪造远端条目。
func (d *Daemon) modelsList(ctx context.Context, p Raw) (Raw, *Err) {
	cfg := parseConfig(p)
	a, aerr := d.account(ctx, cfg, "")
	if aerr != nil {
		return mustJSON(map[string]any{"models": prefixModels(lobsterai.StaticModels())}), nil
	}
	ms := d.client(cfg).FetchModels(a)
	if len(ms) == 0 {
		ms = lobsterai.StaticModels()
	}
	d.appendStat(statRecord{Kind: stat.KindModels, OK: true, Account: a.AuthFile}, cfg)
	return mustJSON(map[string]any{"models": prefixModels(ms)}), nil
}

// prefixModels 给每个模型 id 加渠道前缀（模型命名空间 = 插件 ID）。
func prefixModels(ms []meta.ModelInfo) []meta.ModelInfo {
	out := make([]meta.ModelInfo, 0, len(ms))
	for _, m := range ms {
		m.ID = lobsterai.PrefixModel(m.ID)
		out = append(out, m)
	}
	return out
}

func (d *Daemon) creditsGet(ctx context.Context, p Raw) (Raw, *Err) {
	cfg := parseConfig(p)
	a, aerr := d.account(ctx, cfg, uidOf(p))
	if aerr != nil {
		return mustJSON(map[string]any{"balance": nil, "items": []meta.ResourceItem{}}), nil
	}
	balance, items, err := d.client(cfg).CreditSummary(ctx, a)
	if err != nil {
		// 积分接口不可解释（Passthrough）与真·0 余额必须区分：
		// 前者返回 nil（面板显示"未知"），后者返回 0。
		return mustJSON(map[string]any{"balance": nil, "items": []meta.ResourceItem{}}), nil
	}
	if items == nil {
		items = []meta.ResourceItem{}
	}
	bal := float64(balance)
	d.appendStat(statRecord{Kind: stat.KindCredits, OK: true, Account: a.AuthFile, Remain: &bal}, cfg)
	return mustJSON(map[string]any{"balance": balance, "items": items, "unit": "credits"}), nil
}

func (d *Daemon) statsGet(_ context.Context, p Raw) (Raw, *Err) {
	var q struct {
		Days int `json:"days"`
	}
	_ = json.Unmarshal(p, &q)
	days := q.Days
	if days <= 0 {
		days = 7
	}
	if d.stat == nil {
		return mustJSON(stat.Summary{Days: []stat.Day{}}), nil
	}
	return mustJSON(stat.Summarize(d.stat.Query(days))), nil
}

// ---------- 账号解析与统计写入 ----------

// account 选取可用账号，必要时用 refreshToken 续期。
func (d *Daemon) account(ctx context.Context, cfg lobsterai.Config, uid string) (*lobsterai.Auth, *lobsterai.Error) {
	a, aerr := d.pickAuth(cfg, uid)
	if aerr != nil {
		return nil, aerr
	}
	if a.Expired() {
		if a.RefreshToken == "" {
			return nil, &lobsterai.Error{Kind: errkind.SessionDead, Msg: "登录态已过期且无 refreshToken，请重新登录"}
		}
		if err := d.client(cfg).RefreshToken(ctx, a); err != nil {
			return nil, lobsterai.AsError(err, errkind.SessionDead)
		}
		if _, serr := d.store.Save(a); serr != nil && Log != nil {
			Log.Errorf("保存刷新后的凭据失败: %v", serr)
		}
	}
	return a, nil
}

// pickAuth 按 uid / cfg.Auth / 列表顺序选取凭据。
func (d *Daemon) pickAuth(cfg lobsterai.Config, uid string) (*lobsterai.Auth, *lobsterai.Error) {
	if uid == "" {
		uid = cfg.Auth
	}
	if uid != "" {
		if a, err := d.store.Load(uid); err == nil {
			return a, nil
		}
		if a, err := d.store.FindByUID(uid); err == nil {
			return a, nil
		}
		return nil, &lobsterai.Error{Kind: errkind.Auth, Msg: fmt.Sprintf("未找到账号 %s，请先登录", uid)}
	}
	list, _ := d.store.List()
	var pick *lobsterai.Auth
	for _, a := range list {
		if !a.Expired() {
			pick = a
			break
		}
	}
	if pick == nil && len(list) > 0 {
		pick = list[0]
	}
	if pick == nil {
		return nil, &lobsterai.Error{Kind: errkind.Auth, Msg: "该渠道尚未登录，请先在面板完成登录"}
	}
	return pick, nil
}

// client 构造按配置定制的上游客户端（日志走插件日志器）。
func (d *Daemon) client(cfg lobsterai.Config) *lobsterai.Client {
	c := lobsterai.NewClient(cfg)
	if Log != nil {
		c.Logf = func(format string, a ...any) { Log.Infof(format, a...) }
	}
	return c
}

// statRecord 是待写入统计的一条记录（会话面/控制面内部结构）。
type statRecord struct {
	Kind               string
	OK                 bool
	Model              string
	Account            string
	ErrKind            string
	PromptTokens       int
	CompletionTokens   int
	TotalTokens        int
	CachedTokens       int
	CachedReported     bool
	PromptReported     bool
	CompletionReported bool
	TotalReported      bool
	FirstTokenMs       int
	Time               time.Duration
	Remain             *float64
}

// appendStat 把内部记录写入 stat.Store（fail-open；未上报 token 记 -1）。
func (d *Daemon) appendStat(rec statRecord, _ lobsterai.Config) {
	if d.stat == nil {
		return
	}
	p, cp, t := rec.PromptTokens, rec.CompletionTokens, rec.TotalTokens
	if p == 0 && cp == 0 && t == 0 {
		// 「未上报」与「真的是 0」必须区分（IPC_CHAT 口径）：写 -1。
		p, cp, t = -1, -1, -1
	}
	d.stat.Append(stat.Record{
		Kind:               rec.Kind,
		Channel:            PluginID,
		Account:            rec.Account,
		Region:             lobsterai.AuthPrefix,
		Model:              rec.Model,
		ErrKind:            rec.ErrKind,
		OK:                 rec.OK,
		PromptTokens:       p,
		CompletionTokens:   cp,
		TotalTokens:        t,
		CachedTokens:       rec.CachedTokens,
		CachedReported:     rec.CachedReported,
		PromptReported:     rec.PromptReported,
		CompletionReported: rec.CompletionReported,
		TotalReported:      rec.TotalReported,
		CreditsRemain:      rec.Remain,
		TimeMs:             int(rec.Time.Milliseconds()),
		FirstTokenMs:       rec.FirstTokenMs,
	})
}

// orDefault 返回 s，空则返回 def。
func orDefault(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return s
}
