package lobsterai

import (
	"fmt"
	"html"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// callbackResult 是回调 server 交给主循环的结论（含 exchange 前的授权码）。
type callbackResult struct {
	code string
	err  error
}

// loginSession 是一次登录在内存里的运行时状态（回调 server + 结论通道）。
type loginSession struct {
	flow *Flow
	done chan callbackResult
}

func newLoginSession(f *Flow) *loginSession {
	return &loginSession{flow: f, done: make(chan callbackResult, 1)}
}

// handleCallback 处理 `GET /auth/callback?code=...&state=...`。
//
// 顺序刻意如此：
//  1. 先校验 state —— 不匹配**立即 400 并拒绝**，绝不把 code 交给后续流程；
//  2. 再看 `error` 参数（用户在登录页拒绝授权）；
//  3. 最后取 code。
func (s *loginSession) handleCallback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ok, msg, stateRejected := applyCallbackValues(q, s.flow.State)
	if ok {
		s.deliver(callbackResult{code: q.Get("code")})
	} else {
		s.deliver(callbackResult{err: fmt.Errorf("%s", msg)})
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if stateRejected {
		w.WriteHeader(http.StatusBadRequest)
	}
	// 注意：此刻**尚未**完成 exchange（主循环随后立即做），故页面文案是「已收到授权」
	// 而不是「登录成功」——避免兑换失败时误导用户。
	_, _ = w.Write([]byte(callbackPage(ok, msg)))
}

// deliver 把结论送进 done（非阻塞：重复回调只认第一次）。
func (s *loginSession) deliver(res callbackResult) {
	select {
	case s.done <- res:
	default:
	}
}

// applyCallbackValues 解析回调参数并给出结论。
//
// HTTP 回调与手动粘贴**共用这一条判定通道**：两条入口写进同一个结论，兑换路径因此
// 零分叉（不变量：一处判定）。stateRejected 只用于让自动回调页回 400；
// 手动粘贴只需把 msg 当错误抛出。
func applyCallbackValues(q url.Values, expectState string) (ok bool, msg string, stateRejected bool) {
	// 1. state 原样比对。**区分"缺失"与"不匹配"**只为文案可读，处置相同：拒绝。
	got := q.Get("state")
	if got == "" {
		return false, "回调缺少 state 参数，已拒绝", true
	}
	if got != expectState {
		return false, "state 不匹配，已拒绝该回调（多半是上一次登录遗留的地址，请用本次登录后跳转的那条）", true
	}

	// 2. 用户取消 / 上游报错：state 正确时才是"我们这条流程"的失败，可以回显 error 文案。
	if e := q.Get("error"); e != "" {
		desc := q.Get("error_description")
		if desc == "" {
			desc = e
		} else {
			desc = desc + " (" + e + ")"
		}
		return false, desc, false
	}

	// 3. 取 code。
	code := q.Get("code")
	if code == "" {
		// 粘贴场景下用户最常见的错是只复制了 `…/auth/callback` 而丢了查询串，
		// 光说「缺少 code 参数」他不知道自己该复制什么，故文案要可执行。
		return false, "回调缺少 code 参数：请复制登录完成后浏览器地址栏里含 code=… 的整条 URL" +
			"（若地址栏里只有 …/auth/callback 而没有 code=，说明授权没完成，请重新登录）", false
	}
	return true, "", false
}

// parseCallbackInput 把用户粘贴的内容解析成回调参数，并尽力取出回调端口。
//
// 接受三种形态：完整 URL / `?code=…&state=…` 查询串 / 裸授权码
// （裸码缺少 state，会按 state 缺失拒绝——本渠道 state 是唯一防伪手段，不得放宽）。
// 端口取不到（裸 code / 无端口的查询串）时返回 0，调用方跳过端口自检。
func parseCallbackInput(raw string) (url.Values, int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, 0, fmt.Errorf("回调地址为空")
	}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, 0, fmt.Errorf("回调地址无法解析: %w", err)
		}
		port := 0
		if p, err := strconv.Atoi(u.Port()); err == nil {
			port = p
		}
		return u.Query(), port, nil
	}
	if strings.Contains(raw, "=") {
		q, err := url.ParseQuery(strings.TrimPrefix(raw, "?"))
		if err != nil && len(q) == 0 {
			return nil, 0, fmt.Errorf("回调地址无法解析: %w", err)
		}
		return q, 0, nil
	}
	// 只贴了裸授权码（部分用户会只复制 code= 后面的值）。
	return url.Values{"code": {raw}}, 0, nil
}

// callbackPage 渲染本机回调响应页（成功/失败两态）。
//
// 与其它渠道共用同一套视觉约定（青蓝 #0e7490、成功 1.5s 自动关），但各自内联一份：
// 插件的包边界原则是"渠道间零耦合"，不为一段 HTML 建共享包。
func callbackPage(ok bool, msg string) string {
	if ok {
		return fmt.Sprintf(callbackPageBase, "ok", "✓", "已收到授权",
			"正在换取凭据…请回到 wild-work 面板查看账号。<br>本页面即将自动关闭…",
			"true", 1500, 2500)
	}
	return fmt.Sprintf(callbackPageBase, "err", "✕", "登录失败",
		`<span class="msg">`+html.EscapeString(msg)+`</span>`,
		"false", 0, 800)
}

// callbackPageBase 统一模板（%% 是 fmt 占位符的转义）。
const callbackPageBase = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>wild-work 登录回调</title>
<style>
  :root { color-scheme: light; }
  * { margin: 0; padding: 0; box-sizing: border-box; }
  html, body { height: 100%%; }
  body {
    display: flex; align-items: center; justify-content: center;
    font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
    background: linear-gradient(160deg, #f0f9ff 0%%, #e0f2fe 100%%);
  }
  .card {
    width: 360px; padding: 36px 32px 28px; text-align: center;
    background: #fff; border-radius: 16px;
    box-shadow: 0 10px 40px rgba(14, 116, 144, .14);
  }
  .icon {
    width: 64px; height: 64px; margin: 0 auto 18px; border-radius: 50%%;
    display: flex; align-items: center; justify-content: center;
    font-size: 34px; color: #fff;
  }
  .ok .icon { background: #0e7490; }
  .err .icon { background: #dc2626; }
  h1 { font-size: 20px; color: #0f172a; margin-bottom: 10px; font-weight: 600; }
  p { font-size: 14px; color: #64748b; line-height: 1.6; margin-bottom: 22px; word-break: break-all; }
  .msg { font-size: 13px; color: #475569; }
  .close-btn {
    display: inline-block; padding: 10px 36px; border: none; border-radius: 8px;
    font-size: 14px; color: #fff; cursor: pointer; transition: opacity .15s;
  }
  .ok .close-btn { background: #0e7490; }
  .err .close-btn { background: #dc2626; }
  .close-btn:hover { opacity: .88; }
  .brand { margin-top: 18px; font-size: 12px; color: #94a3b8; }
</style>
</head>
<body>
  <div class="card %s">
    <div class="icon">%s</div>
    <h1>%s</h1>
    <p>%s</p>
    <button class="close-btn" onclick="tryClose()">立即关闭</button>
    <div class="brand">wild-work · 本页面由本机回调服务生成，可安全关闭</div>
  </div>
<script>
var autoClose = %s;
function tryClose() { window.close(); }
if (autoClose) { setTimeout(tryClose, %d); }
// window.close 对非脚本打开的页面常被浏览器拦截：拦截时提示手动关闭
setTimeout(function () {
  var b = document.querySelector('.close-btn');
  if (!window.closed && b) { b.textContent = '关闭此标签页'; }
}, %d);
</script>
</body>
</html>`
