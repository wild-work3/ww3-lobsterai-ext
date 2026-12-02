package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"wild-work3/lobsterai-ext/internal/lobsterai"
	"github.com/wild-work3/ww3-protocol/chat"
	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/plugin"
)

// generate 实现 chat.generate：解请求 → 取账号 → 流式桥接上游 SSE → 记账。
//
// 顺序是契约（port_spec 陷阱 20/21）：Unmarshal → channelConfig+mergeConfig →
// account → buildUpstreamBody → ChatStream → **先判 rc==nil 再 defer Close** →
// ParseStream → emit finish_reason/usage/completed → return mustJSON(usage)。
func (d *Daemon) generate(ctx context.Context, p Raw, emit plugin.Emit) (Raw, *Err) {
	var req chat.GenerateRequest
	if err := json.Unmarshal(p, &req); err != nil {
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "请求体解析失败: %v", err)
	}
	cfg := mergeConfig(parseConfig(p), req)

	// 前缀校验先做（纯本地，不碰凭据）：发到上游只会得到 500 并被误判成渠道故障。
	model, mErr := upstreamModelName(req.Model)
	if mErr != nil {
		return nil, mErr
	}

	start := time.Now()
	a, aerr := d.account(ctx, cfg, req.AccountUID)
	if aerr != nil {
		d.recordChat(cfg, nil, req.Model, false, string(aerr.Kind), nil, 0, time.Since(start))
		return nil, errf(aerr.Kind, scopeOfKind(aerr.Kind), "%s", aerr.Msg)
	}
	// 未知模型本地拒绝（W3-24）：静态表没收录的先问一次远端目录，
	// 目录明确给出且不含它才拒；目录拉不到时放行（抖动不该让新模型整晚不可用）。
	c := d.client(cfg)
	if !lobsterai.KnownModel(model) && !c.KnownModelID(a, model) && c.CatalogLoaded(a) {
		d.recordChat(cfg, a, req.Model, false, string(errkind.ModelBlocked), nil, 0, time.Since(start))
		return nil, errf(errkind.ModelBlocked, errkind.ScopeModel,
			"模型 %q 不在 lobsterai 目录中（可用 models.list 查看本渠道模型）", req.Model)
	}
	if Log != nil {
		Log.Infof("chat.generate uid=%s model=%s msgs=%d tools=%d effort=%q",
			a.AuthFile, req.Model, len(req.Messages), len(req.Tools), req.ReasoningEffort)
	}

	body, berr := buildUpstreamBody(&req, model)
	if berr != nil {
		// 本地构造失败属请求级错误：不罚账号、不轮换。
		return nil, errf(errkind.BadParams, errkind.ScopeRequest, "%v", berr)
	}

	rc, status, raw, err := c.ChatStream(ctx, a, body)
	if err != nil {
		k := errKindOf(err)
		d.recordChat(cfg, a, req.Model, false, string(k), nil, 0, time.Since(start))
		return nil, errf(k, scopeOfKind(k), "%v", err)
	}
	// ⚠️ 先判 nil 再 defer：ChatStream 在 HTTP>=400 时返回 (nil, status, body, nil)，
	// 直接 `defer rc.Close()` 会 nil 解引用 panic（陷阱 21）。
	if rc != nil {
		defer rc.Close()
	}
	if status >= 400 || raw != nil {
		k := lobsterai.Classify(status, string(raw))
		msg := upstreamErrMessage(status, raw)
		d.recordChat(cfg, a, req.Model, false, string(k), nil, 0, time.Since(start))
		return nil, errf(k, scopeOfKind(k), "%s", msg)
	}

	firstToken := time.Duration(0)
	usage, finish, perr := lobsterai.ParseStream(rc, func(event string, payload any) error {
		if event == "text.delta" || event == "reasoning.delta" || event == "tool_call.delta" {
			if firstToken == 0 {
				firstToken = time.Since(start)
			}
		}
		return emit(event, payload)
	}, req.Model)
	if perr != nil {
		if ctx.Err() != nil {
			d.recordChat(cfg, a, req.Model, false, string(errkind.Cancel), usage, firstToken, time.Since(start))
			return nil, errf(errkind.Cancel, errkind.ScopeRequest, "请求已取消")
		}
		k := errKindOf(perr)
		d.recordChat(cfg, a, req.Model, false, string(k), usage, firstToken, time.Since(start))
		return nil, errf(k, scopeOfKind(k), "%v", perr)
	}
	if usage == nil {
		usage = &chat.Usage{}
	}
	usage.FirstTokenMs = firstToken.Milliseconds()
	usage.TimeMs = time.Since(start).Milliseconds()
	if strings.TrimSpace(finish) == "" {
		finish = "stop"
	}
	_ = emit("finish_reason", map[string]any{"reason": finish})
	_ = emit("usage", usage)
	_ = emit("completed", map[string]any{"ok": true})

	d.recordChat(cfg, a, req.Model, true, "", usage, firstToken, time.Since(start))
	return mustJSON(usage), nil
}

// upstreamModel 把 `lobsterai/xxx` 剥成上游 id，并**本地拒绝未知模型**。
//
// 未知模型必须本地拒绝（而不是打上游）：本渠道的目录是账号相关的（不同账号可用模型
// 不同），打一个不存在的 id 会得到上游 500 并可能连带冷却健康账号。
// upstreamModelName 只做纯本地的前缀校验与空值回退（不碰凭据、不联网）。
// 未知模型的目录比对在 generate 里做（那时已有账号）。
func upstreamModelName(requested string) (string, *Err) {
	raw := strings.TrimSpace(requested)
	if raw == "" {
		return lobsterai.DefaultModel, nil
	}
	id := lobsterai.TrimModel(raw)
	if id == "" {
		return "", errf(errkind.ModelBlocked, errkind.ScopeModel,
			"模型 %q 不属于 lobsterai 渠道（应以 %s/ 开头）", requested, lobsterai.ModelPrefix)
	}
	return id, nil
}

// buildUpstreamBody 组装上游请求体（协议 §4）。
//
// 与旧版 buildChatBody 等价，差别只在"从结构化请求重建"而非"改原始 map"：
// 插件拿到的已经是归一化结构，重建能保证**不带任何多余字段**。
func buildUpstreamBody(req *chat.GenerateRequest, model string) ([]byte, error) {
	obj := map[string]any{
		"model":  model,
		"stream": true, // 上游只支持 SSE，stream:false 直接 500
	}
	if len(req.Messages) > 0 {
		obj["messages"] = req.Messages
	}
	if len(req.Tools) > 0 {
		obj["tools"] = req.Tools
	}
	if req.Temperature != nil {
		obj["temperature"] = *req.Temperature
	}
	if req.MaxTokens != nil {
		obj["max_tokens"] = *req.MaxTokens
	}
	// reasoning_effort 仅调用方显式传入才透传：本渠道的 wire 取值域是
	// off|minimal|low|medium|high|xhigh（**没有 max**），不做 max→xhigh 改写
	// （改写是"透传"的反面，映射该在注入侧修）。
	if e := strings.TrimSpace(req.ReasoningEffort); e != "" {
		obj["reasoning_effort"] = e
	}
	// 刻意**不发送**：tool_choice、prompt_cache_key（官方客户端从不发，未确认上游接受）。
	//
	// developer→system 归一：上游对 role 不做白名单校验，而是内部崩掉返回
	// `500 {"code":500,"message":"服务器内部错误","data":null}`。主仓 gateway 已在
	// 入站做了归一（main/protocol/chat/normalize.go 的 NormalizeRoles），故插件**不再
	// 重复**；此处保留取证，避免后来者"清理注释"时把坑重新踩一遍。
	//
	// 实测证据（2026-10-18 devdump，同一账号 123905、同一模型 deepseek-flash）：
	//
	//	role=user      → 200（正常 SSE）
	//	role=developer → 500 空体（唯一变量）
	//
	// 后果：三个健康账号各挨一发 500 → consecutive errors → 冷却 10 分钟 → 渠道 503。
	// 若发现上游侧另有额外要求（例如 developer 需要额外头），照旧版实测结论补。
	return json.Marshal(obj)
}

// upstreamErrMessage 从上游错误体里取可读消息（原文要能透传给用户：
// 「免费额度已用完，请升级套餐」这类文案必须让用户看到）。
func upstreamErrMessage(status int, raw []byte) string {
	var obj struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
		Msg     string `json:"msg"`
		Code    any    `json:"code"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &obj) == nil {
		for _, s := range []string{obj.Error.Message, obj.Message, obj.Msg} {
			if s = strings.TrimSpace(s); s != "" {
				return s
			}
		}
	}
	if s := strings.TrimSpace(string(raw)); s != "" {
		if len(s) > 400 {
			s = s[:400] + "…"
		}
		return fmt.Sprintf("上游 HTTP %d：%s", status, s)
	}
	return fmt.Sprintf("上游 HTTP %d（空响应体）", status)
}

// errKindOf 把内部错误映射成协议 errkind。
func errKindOf(err error) errkind.Kind {
	if err == nil {
		return errkind.Server
	}
	var ae *lobsterai.Error
	if errors.As(err, &ae) {
		return ae.Kind
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errkind.Cancel
	}
	if errors.Is(err, lobsterai.ErrIdleTimeout) {
		return errkind.IdleTimeout
	}
	return errkind.Conn
}

// recordChat 写一条对话统计（fail-open，不影响主流程）。
func (d *Daemon) recordChat(cfg lobsterai.Config, a *lobsterai.Auth, model string, ok bool,
	kind string, u *chat.Usage, firstToken, dur time.Duration) {
	rec := statRecord{
		Kind:         "chat",
		OK:           ok,
		Model:        model,
		ErrKind:      kind,
		FirstTokenMs: int(firstToken.Milliseconds()),
		Time:         dur,
	}
	if a != nil {
		rec.Account = a.AuthFile
	}
	if u != nil {
		rec.PromptTokens = u.PromptTokens
		rec.CompletionTokens = u.CompletionTokens
		rec.TotalTokens = u.TotalTokens
		rec.PromptReported = u.PromptReported
		rec.CompletionReported = u.CompletionReported
		rec.TotalReported = u.TotalReported
		if u.Cache != nil {
			rec.CachedTokens = u.Cache.Cached
			rec.CachedReported = u.Cache.CachedReported
		}
	}
	d.appendStat(rec, cfg)
}
