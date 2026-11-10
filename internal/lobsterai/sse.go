package lobsterai

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"wild-work3/lobsterai-ext/internal/protocol/chat"
	"wild-work3/lobsterai-ext/internal/protocol/errkind"
)

// Emitter 是流式事件出口（与 plugin.Emit 同形）。
type Emitter func(event string, payload any) error

// ParseStream 解析上游 OpenAI SSE，逐帧 emit 增量事件。
//
// 本渠道的对话是**标准 OpenAI 兼容面**（不是 Anthropic 形态）：SSE 无信封、无 event 名，
// 结束标记是 `data: [DONE]`。故这里不做方言投影，只做三件事：
//   - delta.reasoning_content → reasoning.delta
//   - delta.content → text.delta
//   - delta.tool_calls → tool_call.delta（index 用 float64，匹配 chat.Accumulator）
//
// finish_reason / usage / completed 不在此处 emit，由 worker 统一收尾发出。
//
// 流内错误（协议 §5 末条）：上游可能以 HTTP 200 + `data: {"error":{…}}` 帧表达业务
// 失败（本渠道最主要的失败模式「免费额度用尽」就是这个形态）。这里**优先**把它转成
// 带分类的 *Error 返回——流式请求的响应头早已发出，同一请求内无法换号，唯一可行的
// 补救是让调用方冷却该账号、下次请求换号。
func ParseStream(r io.Reader, emit Emitter, model string) (*chat.Usage, string, error) {
	sn := &streamSniffer{src: r}
	sc := bufio.NewScanner(sn)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)

	var usage *chat.Usage
	var finish string
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "" {
			continue
		}
		if payload == "[DONE]" {
			break
		}
		var ch sseChunk
		if err := json.Unmarshal([]byte(payload), &ch); err != nil {
			continue // 非 JSON 帧（心跳/噪声）跳过
		}
		if ch.Error != nil {
			// 帧内 error 优先于一切（即使 message 为空也要报，不能当正常收尾）。
			msg := strings.TrimSpace(ch.Error.Message)
			if msg == "" {
				msg = strings.TrimSpace(payload)
			}
			return nil, "", newErr(ClassifyStream(msg), ch.Error.StatusCode(), msg)
		}
		if len(ch.Usage) > 0 {
			var raw map[string]any
			if json.Unmarshal(ch.Usage, &raw) == nil && len(raw) > 0 {
				usage = usageOf(raw)
			}
		}
		for _, c := range ch.Choices {
			if text := reasoningTextOf(c.Delta.ReasoningContent, c.Delta.Reasoning, c.Delta.ReasoningDetails); text != "" {
				if err := emit("reasoning.delta", map[string]any{"content": text}); err != nil {
					return nil, "", err
				}
			}
			if c.Delta.Content != "" {
				if err := emit("text.delta", map[string]any{"content": c.Delta.Content}); err != nil {
					return nil, "", err
				}
			}
			for _, tc := range c.Delta.ToolCalls {
				fields := map[string]any{"index": float64(tc.Index)}
				if tc.ID != "" {
					fields["id"] = tc.ID
				}
				if tc.Type != "" {
					fields["type"] = tc.Type
				}
				if tc.Function.Name != "" {
					fields["name"] = tc.Function.Name
				}
				if tc.Function.Arguments != "" {
					fields["arguments_fragment"] = tc.Function.Arguments
				}
				if err := emit("tool_call.delta", fields); err != nil {
					return nil, "", err
				}
			}
			if c.FinishReason != "" {
				finish = c.FinishReason
			}
		}
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, ErrIdleTimeout) {
			return nil, "", newErr(errkind.IdleTimeout, 0, "上游流空闲超时（无数据）")
		}
		return nil, "", newErr(errkind.Truncated, 0, "流读取中断: "+err.Error())
	}
	// 字节级嗅探兜底：有些错误帧不是合法 sseChunk（例如只有顶层 error 键），
	// 上面的逐帧解析会把它当噪声跳过——这里再判一次，保证不会静默当成干净收尾。
	if sn.payload != "" {
		msg := parseStreamErrorMessage(sn.payload)
		return nil, "", newErr(ClassifyStream(msg), 200, msg)
	}
	return usage, finish, nil
}

// streamSniffer 包在 SSE 读取流下方（**字节级透传、零改写**），只记录**第一帧**
// 带顶层 error 键的完整 data 行。
//
// 为什么不用 strings.Contains(line, "error") 判错误帧：正常回答正文里出现 error 字样
// （模型在写代码 / 解释报错）会被误判 → 冷却**健康账号**（实证误伤）。
// 必须能解析成 JSON **且顶层有 error 键**。
//
// 为什么取第一帧而不是末帧：错误帧的首帧就是根因，后续帧只是重复/噪声。
type streamSniffer struct {
	src     io.Reader
	line    []byte
	payload string
}

func (s *streamSniffer) Read(p []byte) (int, error) {
	n, err := s.src.Read(p)
	for i := 0; i < n; i++ {
		if p[i] == '\n' {
			s.procLine()
			s.line = s.line[:0]
			continue
		}
		s.line = append(s.line, p[i])
	}
	if err != nil && len(s.line) > 0 {
		// 流在最后一帧中途结束（没有尾换行）：仍把残行交给判据 —— 错误帧若恰好是
		// 末行，丢掉它就会让「额度用尽」被当成干净收尾。
		s.procLine()
		s.line = s.line[:0]
	}
	return n, err
}

// procLine 处理一行：兼容 `data: {...}` 与 `data:{...}`（协议 §5 明确要求两种都认）。
func (s *streamSniffer) procLine() {
	if s.payload != "" {
		return // 已捕获根因帧，不再覆盖
	}
	line := strings.TrimSpace(strings.TrimRight(string(s.line), "\r"))
	if line == "" {
		return
	}
	if strings.HasPrefix(line, "data:") {
		line = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
	} else if !strings.HasPrefix(line, "{") {
		// event: / id: / 注释行一律不看；裸 JSON 行（部分上游不写 data: 前缀）照看。
		return
	}
	if line == "" || line == "[DONE]" || !strings.HasPrefix(line, "{") {
		return
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(line), &obj) != nil {
		return
	}
	if _, hasErr := obj["error"]; hasErr {
		s.payload = line
	}
}

// parseStreamErrorMessage 解析一帧 error payload（`{error:{message}}`，也容忍 error
// 是字符串或只带 code 的形态）。message 取不到时用整帧兜底：宁可给一段 JSON，
// 也不要给空原因。
func parseStreamErrorMessage(payload string) string {
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(payload), &obj) != nil {
		return strings.TrimSpace(payload)
	}
	raw, ok := obj["error"]
	if !ok {
		return strings.TrimSpace(payload)
	}
	msg := strings.TrimSpace(strOfRaw(raw))
	if msg == "" {
		if inner, err := decodeObject(raw); err == nil {
			for _, k := range []string{"message", "msg", "type", "code"} {
				if v := strings.TrimSpace(strOfRaw(inner[k])); v != "" {
					msg = v
					break
				}
			}
		}
	}
	if msg == "" {
		msg = strings.TrimSpace(payload)
	}
	return msg
}

type sseChunk struct {
	Error   *sseError   `json:"error"`
	Choices []sseChoice `json:"choices"`
	// Usage 保留原始对象（不解析成结构体）：缓存计量藏在 prompt_tokens_details /
	// cache_read_input_tokens / cache_creation_input_tokens 等**渠道族各异**的键里，
	// 用结构体接收未知键会被静默丢弃（面板缓存利用率恒为「—」）。
	Usage json.RawMessage `json:"usage"`
}

type sseError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    any    `json:"code"`
	Status  int    `json:"status"`
}

// StatusCode 尽力从错误体推断 HTTP 状态（流内错误本身是 200，这里只为排障）。
func (e *sseError) StatusCode() int {
	if e == nil {
		return 0
	}
	if e.Status > 0 {
		return e.Status
	}
	if n, ok := e.Code.(float64); ok && n > 0 {
		return int(n)
	}
	return 0
}

type sseChoice struct {
	Delta struct {
		Content          string          `json:"content"`
		ReasoningContent string          `json:"reasoning_content"`
		Reasoning        string          `json:"reasoning"`
		ReasoningDetails []reasoningItem `json:"reasoning_details"` // OpenRouter 式结构化思考块
		ToolCalls        []sseTool       `json:"tool_calls"`
	} `json:"delta"`
	FinishReason string `json:"finish_reason"`
}

// reasoningItem 是 reasoning_details 数组条目：type=reasoning.text 带全文，type=reasoning.summary 带摘要。
type reasoningItem struct {
	Type    string `json:"type"`
	Text    string `json:"text"`
	Summary string `json:"summary"`
}

// reasoningTextOf：reasoning_content > reasoning > reasoning_details（text 全文优先于 summary 摘要，旧版 D-口径）。
func reasoningTextOf(rc, r string, details []reasoningItem) string {
	if rc != "" {
		return rc
	}
	if r != "" {
		return r
	}
	var full, summary strings.Builder
	for _, it := range details {
		switch it.Type {
		case "reasoning.text":
			full.WriteString(it.Text)
		case "reasoning.summary":
			summary.WriteString(it.Summary)
		}
	}
	if full.Len() > 0 {
		return full.String()
	}
	return summary.String()
}

type sseTool struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}


// ssePromptDetails 是缓存命中计量（上游是否上报不确定，故用指针区分「没报」）。

// usageOf 把上游原始 usage 对象转成协议用量（W3-34 统一口径）。
//
// 上游是 OpenAI 兼容形态，但**缓存字段渠道族各异**（prompt_tokens_details.cached_tokens /
// cache_read_input_tokens / cache_creation_input_tokens…），取数统一走 chat.CacheFromMap，
// 与 main/protocol 的优先级逐条一致。三维 token 带 reported 标记：值来自上游同一对象，
// 明确 0 也是有效实报（区分「上游说 0」与「上游没说」）。
func usageOf(raw map[string]any) *chat.Usage {
	u := &chat.Usage{
		PromptTokens:     usageInt(raw["prompt_tokens"]),
		CompletionTokens: usageInt(raw["completion_tokens"]),
		TotalTokens:      usageInt(raw["total_tokens"]),
	}
	// 上游没给 total 时本地相加——那是推导值，不能标成实报（W3-34）。
	derived := u.TotalTokens == 0 && (u.PromptTokens > 0 || u.CompletionTokens > 0)
	if derived {
		u.TotalTokens = u.PromptTokens + u.CompletionTokens
	}
	u.Cache = chat.CacheFromMap(raw)
	u.MarkReported()
	if derived {
		u.TotalReported = false
	}
	return u
}

// usageInt 取数值字段（JSON 数字统一是 float64）；缺失/非数值按 0。
func usageInt(v any) int {
	switch t := v.(type) {
	case float64:
		return int(t)
	case int:
		return t
	case int64:
		return int(t)
	case json.Number:
		if n, err := t.Int64(); err == nil {
			return int(n)
		}
	}
	return 0
}
