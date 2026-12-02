// Package channel 实现 lobsterai（有道龙虾）渠道插件的通道层（协议方法表 + 会话执行）。
package channel

import (
	"encoding/json"

	"github.com/wild-work3/ww3-protocol/errkind"
	"github.com/wild-work3/ww3-protocol/jsonl"
)

// Raw 是协议 JSON 消息体别名。
type Raw = jsonl.RawMessage

// Err 是协议错误对象别名。
type Err = jsonl.ErrObj

// errf 构造协议错误（kind/scope 决定 core 的调度行为，别随手填）。
func errf(kind errkind.Kind, scope errkind.Scope, format string, a ...any) *Err {
	return jsonl.Errorf(string(kind), string(scope), format, a...)
}

// mustJSON 序列化返回值（失败即编程错误，panic 比静默返回空体更好排查）。
func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// scopeOfKind 决定错误归属的作用域（core 据此决定是换号、换渠道还是透传给客户端）。
func scopeOfKind(k errkind.Kind) errkind.Scope {
	switch k {
	case errkind.HardCredit, errkind.SoftRate, errkind.SessionDead, errkind.Auth, errkind.AccountFault:
		return errkind.ScopeAccount
	case errkind.NotFound, errkind.ModelBlocked, errkind.PromptTooLong, errkind.ContentBlocked,
		errkind.ImageInvalid, errkind.BadParams:
		return errkind.ScopeModel
	case errkind.Server, errkind.ServerErr, errkind.WafBlock, errkind.Conn, errkind.IdleTimeout:
		return errkind.ScopeChannel
	default:
		return errkind.ScopeRequest
	}
}
