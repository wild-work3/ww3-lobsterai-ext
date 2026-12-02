package lobsterai

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/wild-work3/ww3-protocol/errkind"
)

// Error 是渠道内部使用的类型化错误（携带分类、HTTP 状态与文案）。
type Error struct {
	Kind   errkind.Kind
	Status int
	Msg    string
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Msg
}

// newErr 构造类型化错误。
func newErr(kind errkind.Kind, status int, msg string) *Error {
	return &Error{Kind: kind, Status: status, Msg: msg}
}

// AsError 把任意 error 归一到 *Error（未分类的按 fallback 归类）。
func AsError(err error, fallback errkind.Kind) *Error {
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) && e != nil {
		if e.Kind == "" {
			e.Kind = fallback
		}
		return e
	}
	if errors.Is(err, ErrIdleTimeout) {
		return newErr(errkind.IdleTimeout, 0, err.Error())
	}
	return newErr(fallback, 0, err.Error())
}

// ---------------------------------------------------------------------------
// 分类（协议 §5.1）
// ---------------------------------------------------------------------------

// insufficientMarkers 余额/权益不足关键词（中英双表）。
//
// ⚠️ **未确认**：协议只说「body 命中『余额不足』关键词（中英双表）」，关键词表本体在
// 参考实现里未收录进文档。下表是按该描述整理的**推断**表：宁可多列几条已知说法，
// 也不要漏判——漏判会把余额耗尽的账号当健康账号反复重试（而它是本渠道最主要的失败模式）。
var insufficientMarkers = []string{
	// 中文
	"余额不足", "额度不足", "积分不足", "余额已用完", "额度已用完",
	"免费额度已用完", "免费额度用完", "请升级套餐", "升级套餐", "欠费",
	// 英文
	"insufficient", "not enough credits", "not enough balance", "no credits",
	"out of credits", "credit limit reached", "quota exhausted", "quota exceeded",
	"exceeded your current quota", "please upgrade", "upgrade your plan",
}

// sessionDeadTexts 会话失效关键词（协议 §5.1 第 3 条逐字照抄）。
// 「账号已被禁用」是真机实测（403 + code 40302）：凭据在上游已永久失效，
// 归 SessionDead 让 core 冷却/换号，而不是当 Client 反复重打。
var sessionDeadTexts = []string{"token rejected", "refresh token was rejected", "账号已被禁用"}

// sessionDeadCodes 会话失效业务码。
var sessionDeadCodes = []string{"40100", "40101"}

// Classify 按状态码 + body 语义分类。
//
// 顺序**严格按协议 §5.1**（判定顺序即优先级），只有两处刻意偏离，都在注释里写明：
//
//  1. 402 → HardCredit
//  2. **429 → SoftRate（提前到余额关键词之前）**
//  3. body 命中余额关键词 → HardCredit
//  4. body 命中 40100/40101/token rejected → SessionDead
//  5. 404 → NotFound
//  6. ≥500 → Server
//  7. ≥400 → 本地 code=bad_params → BadParams，其余 Client
//  8. 否则 → Passthrough（没有错误语义）
func Classify(status int, body string) errkind.Kind {
	lower := strings.ToLower(body)
	switch {
	case status == http.StatusPaymentRequired:
		return errkind.HardCredit
	case status == http.StatusTooManyRequests:
		// ⚠️ **唯一一处与字面顺序的偏离，且是仓库不变式要求的**（AGENTS 不变式 15）：
		// 限流 body 高频带 `quota exceeded` 这类字样，先判余额关键词会把限流误归
		// 「余额耗尽」→ 12h 硬冷却，等于用分类器把整条渠道下线。
		// 该偏离只影响「429 且同时命中余额关键词」这一种组合。
		return errkind.SoftRate
	case hitsInsufficientCredits(lower):
		return errkind.HardCredit
	case hitsSessionDead(lower):
		return errkind.SessionDead
	case status == http.StatusNotFound:
		return errkind.NotFound
	case status >= 500:
		return errkind.Server
	case status >= 400:
		if CodeMarker(lower, "bad_params") {
			// 本包本地拒绝（出站体不可构造）：请求级，不罚号不轮转。
			return errkind.BadParams
		}
		// 其余 4xx：归 Client（可轮换）。注意 401/403 若**不带** session-dead 标记
		// 也会落到这里（协议没有 401 分支）；积分/签到/续期路径另有显式 401/403
		// 判定（见 businessErr），会话失效的自愈不受影响。
		return errkind.Client
	default:
		return errkind.Passthrough
	}
}

// ClassifyStream 流内错误分类（协议 §5.1 末条）。
//
// 为什么必须单独一套判据：流内错误的 HTTP 状态**恒为 200**，状态码分支全部失效，
// 只能按 message 文本判。命中 hard-credit / session-dead 时返回对应类别（可冷却账号），
// 其余一律 Client（可轮转、不记徽章）。
func ClassifyStream(message string) errkind.Kind {
	lower := strings.ToLower(message)
	switch {
	case hitsInsufficientCredits(lower):
		return errkind.HardCredit
	case hitsSessionDead(lower):
		return errkind.SessionDead
	default:
		return errkind.Client
	}
}

// hitsInsufficientCredits 报告（已小写化的）文本是否命中余额不足关键词。
func hitsInsufficientCredits(lower string) bool {
	for _, m := range insufficientMarkers {
		if strings.Contains(lower, strings.ToLower(m)) {
			return true
		}
	}
	return false
}

// hitsSessionDead 报告（已小写化的）文本是否命中会话失效判据。
//
// 数字码用 CodeMarker 而不是裸 Contains：裸 Contains 会被 request_id / 时间戳里的
// 「40100」误命中。
func hitsSessionDead(lower string) bool {
	for _, c := range sessionDeadCodes {
		if CodeMarker(lower, c) {
			return true
		}
	}
	for _, m := range sessionDeadTexts {
		if strings.Contains(lower, m) {
			return true
		}
	}
	return false
}

// CodeMarker 判定（已小写化的）body 里是否出现业务码 code。
//
// 只认 `"code":` / `'code':` 键后的值；值前允许空白与引号；码后紧跟字母/数字不算命中
// （`"code":111350` 不该命中 11135）。裸 Contains 太松：request_id 里含这五个数字
// 就会误命中，把请求级错误误归账号级。
func CodeMarker(lower, code string) bool {
	for _, key := range []string{`"code":`, `'code':`} {
		for off := 0; ; {
			i := strings.Index(lower[off:], key)
			if i < 0 {
				break
			}
			rest := strings.TrimLeft(lower[off+i+len(key):], ` "'`)
			off += i + len(key)
			if !strings.HasPrefix(rest, code) {
				continue
			}
			if tail := rest[len(code):]; tail != "" && isASCIIAlnum(tail[0]) {
				continue
			}
			return true
		}
	}
	return false
}

func isASCIIAlnum(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// businessErr 把业务端点（积分 / 签到 / 续期）的 HTTP 层失败转成类型化错误。
//
// 与 Classify 的差别：这里对 **HTTP 401/403 额外加一条显式判定**，归 SessionDead
// ——协议 §5.1 的状态码表里没有 401 分支，但「登录态失效必须能被 errors.As 识别」
// 否则 401 自愈（refresh + 落盘 + 重试一次）永远不触发。
// HTTP 200 + 业务码非 0 由调用方经 envelopeError 处理，本函数不管。
func businessErr(status int, raw []byte) error {
	if status == 0 {
		return nil
	}
	lower := strings.ToLower(string(raw))
	if status == http.StatusUnauthorized || status == http.StatusForbidden || hitsSessionDead(lower) {
		return newErr(errkind.SessionDead, status, snippet(raw))
	}
	if status >= 400 {
		return newErr(Classify(status, string(raw)), status, snippet(raw))
	}
	return nil
}

// envelopeError 把「HTTP 200 但统一信封 code 非 0」的响应转成类型化错误。
//
// 先判 session-dead 标记（同一份 body 里可能带 40100/40101），其余归 Client：
// 可轮换、不致命，且不会把「业务拒绝」误当成会话失效去禁用账号。
func envelopeError(status, code int, msg string, raw []byte) error {
	kind := errkind.Client
	if hitsSessionDead(strings.ToLower(string(raw))) {
		kind = errkind.SessionDead
	}
	return newErr(kind, status, "lobsterai：业务码 "+strconv.Itoa(code)+" "+strings.TrimSpace(msg))
}

// envelopeCode 取统一信封的 code（`{code,msg,data}`）。
// ok=false 表示响应里没有 code 键（部分端点可能直接给裸对象，此时不按业务码判失败）。
func envelopeCode(top map[string]json.RawMessage) (code int, msg string, ok bool) {
	raw, has := top["code"]
	if !has {
		return 0, "", false
	}
	return int(intOfRaw(raw)), strings.TrimSpace(strOfRaw(top["msg"])), true
}
