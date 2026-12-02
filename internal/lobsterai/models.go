package lobsterai

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wild-work3/ww3-protocol/meta"
)

// errNoAccount 本地哨兵：没有可用凭据（**目录门控**），不是上游故障。
var errNoAccount = errors.New("lobsterai：账号没有 access_token")

// ---------------------------------------------------------------------------
// 静态兜底表（协议 §6）
// ---------------------------------------------------------------------------

// staticModelIDs 是静态兜底的 19 条 id（顺序照抄协议 §6 的清单）。
//
// ⚠️ 这是**本地估计值**清单，不是远端权威数据：兜底表不含任何能力/档位/倍率声明，
// 因为远端不可用时我们**不知道**这些模型的 supportsImage / supportsThinking / 档位。
var staticModelIDs = []string{
	"deepseek-v4-flash",
	"deepseek-v4-pro",
	"MiniMax-M3",
	"MiniMax-M2.7",
	"qwen3.7-max",
	"qwen3.7-plus",
	"qwen3.6-plus",
	"qwen3.5-plus-2026-04-20",
	"kimi-k2.7-code",
	"kimi-k2.7-code-highspeed",
	"kimi-k2.6",
	"kimi-k2.5",
	"doubao-seed-2-1-pro-260628",
	"doubao-seed-2-1-turbo-260628",
	"doubao-seed-2-0-code-preview-260215",
	"glm-5.2",
	"glm-5.1",
	"glm-5v-turbo",
	"glm-5",
}

// staticContextWindow 是兜底表的上下文窗口（**本地估计值**，非远端权威值）。
// 故这些条目的 Context 会照常给出，但展示名不编造、能力位不臆造。
//
// ⚠️ 兜底表没有任何倍率信息，因此**不给它套 Pricing**（保持 nil）：
// 用它产出的空/零值定价会把「不知道」显示成「免费」。
const staticContextWindow = 131072

// staticCatalog 构造静态兜底条目。
// 展示名取 id 本身：协议只给了 id 清单，没有配套展示名——**不编造**展示名。
func staticCatalog() []meta.ModelInfo {
	out := make([]meta.ModelInfo, 0, len(staticModelIDs))
	for _, id := range staticModelIDs {
		ctx := staticContextWindow
		out = append(out, meta.ModelInfo{
			ID:      id,
			Name:    id,
			Context: &ctx,
		})
	}
	return out
}

// StaticModels 返回静态兜底模型表（无凭据/远端不可用时用）。
func StaticModels() []meta.ModelInfo { return staticCatalog() }

// KnownModel 报告 id 是否在静态兜底表内（未知模型必须**本地拒绝**）。
func KnownModel(id string) bool {
	id = TrimModel(id)
	for _, s := range staticModelIDs {
		if s == id {
			return true
		}
	}
	return false
}

// TrimModel 剥掉 `lobsterai/` 前缀；前缀不一致时返回空串（调用方据此拒绝）。
func TrimModel(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if i := strings.LastIndex(s, "/"); i >= 0 {
		prefix, rest := s[:i], s[i+1:]
		if prefix != ModelPrefix {
			return ""
		}
		return rest
	}
	return s
}

// PrefixModel 给裸模型 id 加渠道前缀。
func PrefixModel(id string) string {
	if strings.Contains(id, "/") {
		return id
	}
	return ModelPrefix + "/" + id
}

// ---------------------------------------------------------------------------
// 远端目录
// ---------------------------------------------------------------------------

// entry 归一化后的模型条目（动态目录与静态兜底共用输出形状）。
type entry struct {
	ID string
	// Name 展示名。协议 §6：展示名是 `名称 · x{倍率}`（倍率只在 >0 时拼）。
	Name string
	// ContextWindow 上下文窗口；**0 = 未知**（不是合法窗口）。
	ContextWindow int64
	// MaxTokens 输出上限；**0 = 上游未声明**（不得伪造成 0 值字段）。
	MaxTokens int64
	// SupportsImage 上游显式 true 才为真（缺失 = 未知，不填 false 假值）。
	SupportsImage bool
	// SupportsThinking 上游显式 true 才为真。
	SupportsThinking bool
	// Multiplier costMultiplier（**裸数字**，实测 0.05 / 1.08 / 20）。
	// HasMultiplier=false 表示上游没给该字段（≠ 倍率 1、≠ 免费）。
	Multiplier    float64
	HasMultiplier bool
	// Efforts 上游声明的思考档位表（**wire 值**，去重保序）。
	// nil = 上游未声明档位（消费方不得自行编造）。
	Efforts []string
	// DefaultEffort 上游声明的默认档位（wire 值），且必须落在 options 内。
	DefaultEffort string
	// CanDisableThinking 上游是否声明可关闭思考；nil = 未声明（保留三态）。
	CanDisableThinking *bool
	// Estimated 标记该条目的容量是**本地估计值**（静态兜底表）。
	Estimated bool
}

// keyfromQuery 构造 keyfrom 身份载荷的 query（协议 §1.3）。
//
// ⚠️ 两个易错点：
//   - 键名是**驼峰**（firstKeyfrom / latestKeyfrom / userId），而凭据里存的是
//     snake_case（first_keyfrom / user_id）——两套命名，别混；
//   - **空值键不发送**：上游按「键存在」判定身份，发空串等于发一个伪身份。
//
// 载荷**不含 refreshToken**：模型列表是数据面请求，凭据本体不进 query
// （query 会进日志/代理缓存）。
func (c *Client) keyfromQuery(a *Auth) url.Values {
	q := url.Values{}
	// version 恒有值（取不到真值时有兜底常量），故总是发送。
	q.Set("version", c.ClientVersion())
	if v := a.ExtraOf(ExtraFirstKeyfrom); v != "" {
		q.Set("firstKeyfrom", v)
	}
	if v := a.ExtraOf(ExtraLatestKeyfrom); v != "" {
		q.Set("latestKeyfrom", v)
	}
	if v := a.ExtraOf(ExtraUUID); v != "" {
		q.Set("uuid", v)
	}
	if v := a.ExtraOf(ExtraUserID); v != "" {
		q.Set("userId", v)
	}
	return q
}

// modelsURL 目录接口的完整 URL（query 是上游要求的定位参数，不是装饰）。
func (c *Client) modelsURL(a *Auth) string {
	return c.base() + EpModelsAvailable + "?" + c.keyfromQuery(a).Encode()
}

// fetchCatalog 拉取并解析远端目录。返回 errNoAccount 表示「本地无凭据」（目录门控）。
func (c *Client) fetchCatalog(a *Auth) ([]entry, error) {
	tok := a.Token()
	if tok == "" {
		return nil, errNoAccount
	}
	req, err := http.NewRequest(http.MethodGet, c.modelsURL(a), nil)
	if err != nil {
		return nil, err
	}
	// 模型列表的头集合（协议 §2.1）：与对话同源，但 Accept 是 application/json，
	// 且两个 X-LobsterAI-Client-* 头**必需**（缺 kimi-k3-agentic-v1 会少一个模型）。
	c.authHeaders(req, tok, "application/json", true)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("lobsterai：目录接口 HTTP %d：%s", resp.StatusCode, snippet(raw))
	}
	return parseCatalog(raw)
}

// parseCatalog 解析目录响应（协议 §6）。
//
// 形状不符（含 code!=0、data 既不是数组也不是带 data 数组的对象）→ 返回错误，
// 由 FetchModels 走静态兜底。
func parseCatalog(raw []byte) ([]entry, error) {
	var top struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		return nil, fmt.Errorf("lobsterai：目录响应不是 JSON 对象：%w", err)
	}
	if top.Code != 0 {
		return nil, fmt.Errorf("lobsterai：目录接口业务码 %d %s", top.Code, strings.TrimSpace(top.Msg))
	}
	items, err := modelItems(top.Data)
	if err != nil {
		return nil, err
	}
	out := make([]entry, 0, len(items))
	for _, it := range items {
		// modelId 是必填：**空则跳过**。不跳过就会产出一条 id 为空的模型，路由时直接串味。
		if e, ok := normalizeEntry(it); ok {
			out = append(out, e)
		}
	}
	return out, nil
}

// modelItems 兼容两种信封：`data:[...]`（单层）与 `data:{data:[...]}`（双层）。
func modelItems(raw json.RawMessage) ([]json.RawMessage, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, errors.New("lobsterai：目录响应没有 data 字段")
	}
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err == nil {
		return list, nil
	}
	var nested struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &nested); err == nil && nested.Data != nil {
		return nested.Data, nil
	}
	return nil, errors.New("lobsterai：目录响应形状不符（data 既不是数组，也不是带 data 数组的对象）")
}

// modelWire 单个模型条目的原始字段（协议 §6 的字段表）。
//
// 指针用于区分「字段缺失」与「显式 0/false」：协议要求缺失一律留未知，
// **绝不填 0/false 假值**。requestCapabilities / description 也解析出来，
// 但**不参与归一**——两者语义未在协议中确认，宁可留空也不猜。
type modelWire struct {
	ModelID             string          `json:"modelId"`
	ModelName           string          `json:"modelName"`
	ContextWindow       *int64          `json:"contextWindow"`
	MaxTokens           *int64          `json:"maxTokens"`
	SupportsImage       *bool           `json:"supportsImage"`
	SupportsThinking    *bool           `json:"supportsThinking"`
	ThinkingConfig      json.RawMessage `json:"thinkingConfig"`
	RequestCapabilities []string        `json:"requestCapabilities"`
	Description         string          `json:"description"`
	CostMultiplier      *float64        `json:"costMultiplier"`
}

// normalizeEntry 把单条原始 JSON 归一成 entry。ok=false 表示该条不可用（无 modelId）。
func normalizeEntry(raw json.RawMessage) (entry, bool) {
	var w modelWire
	if err := json.Unmarshal(raw, &w); err != nil {
		return entry{}, false // 坏条目：整条丢掉，不产出半成品模型
	}
	id := strings.TrimSpace(w.ModelID)
	if id == "" {
		return entry{}, false
	}
	e := entry{ID: id}
	// 展示名缺失时回退 id：这是**展示兜底**，不是伪造上游字段值。
	e.Name = strings.TrimSpace(w.ModelName)
	if e.Name == "" {
		e.Name = id
	}
	// contextWindow / maxTokens：只在**正数**时采纳。0 与负数是「未知/坏数据」，
	// 写成 0 会让消费方把未知当 0 用。
	if w.ContextWindow != nil && *w.ContextWindow > 0 {
		e.ContextWindow = *w.ContextWindow
	}
	if w.MaxTokens != nil && *w.MaxTokens > 0 {
		e.MaxTokens = *w.MaxTokens
	}
	// 能力位：只有显式 true 才算「已确认支持」；false 与缺失都保持 false（未知）。
	e.SupportsImage = w.SupportsImage != nil && *w.SupportsImage
	e.SupportsThinking = w.SupportsThinking != nil && *w.SupportsThinking
	// costMultiplier 是**裸数字**，且只在 >0 时才带上（0/负数不产出：unknown ≠ 免费）。
	if w.CostMultiplier != nil && *w.CostMultiplier > 0 {
		e.Multiplier = *w.CostMultiplier
		e.HasMultiplier = true
		e.Name = e.Name + " · x" + trimFloat(e.Multiplier)
	}
	// 思考档位：supportsThinking 显式 false 时忽略 thinkingConfig
	// （「不支持思考」比档位表更权威；两者冲突时以能力位为准——**推断**）。
	if w.SupportsThinking == nil || *w.SupportsThinking {
		e.Efforts, e.DefaultEffort, e.CanDisableThinking = parseThinkingConfig(w.ThinkingConfig)
	}
	return e, true
}

// ---------------------------------------------------------------------------
// 思考档位解析（协议 §4.1：本渠道最容易踩的坑）
// ---------------------------------------------------------------------------

// 两个取值域（协议 §4.1 逐字照抄）：
//
//	产品侧档位名（level） = off|minimal|low|medium|high|xhigh|max   （7 档，含 max）
//	发给服务端的 wire 值  = off|minimal|low|medium|high|xhigh       （6 档，**没有 max**）
//
// 远端把 level:'max' 映射到 openclawLevel:'xhigh'；实测**直接发 reasoning_effort:'max'
// 与不带参数无差异**，发 'xhigh' 才触发最高档。因此对外声明的档位表必须是 **wire 值**：
// 声明一个上游不认识的值等于给用户一档静默失效的选项。
var (
	productLevels = map[string]bool{
		"off": true, "minimal": true, "low": true, "medium": true,
		"high": true, "xhigh": true, "max": true,
	}
	wireLevels = map[string]bool{
		"off": true, "minimal": true, "low": true, "medium": true, "high": true, "xhigh": true,
	}
)

// parseThinkingConfig 解析 thinkingConfig（协议 §4.1 的严格规则）。
//
// 参考实现的解析很严格（非空 options、level/openclawLevel 均合法、两者「是否 off」
// 一致、不允许重复、defaultLevel 必须落在 options 内；只有 off 一档视为无档位）。
// 本实现保留**全部判据**，但把「整表判失败」降级为「逐档丢弃」：
// 一个坏档位不该让整张模型目录的思考能力消失。
//
// ⚠️ **未确认**：thinkingConfig 的字段名（options / defaultLevel / level /
// openclawLevel）来自协议 §4.1 的转述，文档没有逐字给出 JSON 结构。
// 这里同时容忍「options 里放字符串」的写法（`["low","high"]`）。
func parseThinkingConfig(raw json.RawMessage) (efforts []string, def string, canDisable *bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, "", nil
	}
	var cfg struct {
		Options      []json.RawMessage `json:"options"`
		DefaultLevel string            `json:"defaultLevel"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, "", nil // 形状不符：整块当未声明（不猜）
	}
	if len(cfg.Options) == 0 {
		// 「非空 options」是必要条件：空表不构成档位声明。
		return nil, "", nil
	}

	type opt struct {
		wire  string
		level string // 产品侧名，可能为空（只有 openclawLevel 时）
	}
	parsed := make([]opt, 0, len(cfg.Options))
	seen := make(map[string]bool, len(cfg.Options))
	offSeen := false
	for _, o := range cfg.Options {
		level, wire := "", ""
		// 形态一：对象 `{"level":"high","openclawLevel":"high"}`；形态二：裸字符串。
		var asObj struct {
			Level         string `json:"level"`
			OpenclawLevel string `json:"openclawLevel"`
		}
		if err := json.Unmarshal(o, &asObj); err == nil && (asObj.Level != "" || asObj.OpenclawLevel != "") {
			level, wire = strings.TrimSpace(asObj.Level), strings.TrimSpace(asObj.OpenclawLevel)
		} else {
			var asStr string
			if err := json.Unmarshal(o, &asStr); err != nil {
				continue // 既不是对象也不是字符串：丢这一档
			}
			level = strings.TrimSpace(asStr)
		}
		if level != "" && !productLevels[level] {
			continue // 非法产品侧名：丢这一档
		}
		if wire != "" && !wireLevels[wire] {
			continue // 非法 wire 值：丢这一档
		}
		if level != "" && wire != "" && (level == "off") != (wire == "off") {
			// 两者「是否 off」必须一致（协议 §4.1 的判据）——不一致说明表本身是坏的。
			continue
		}
		if wire == "" {
			// 只有产品侧名：按 §4.1 的映射换 wire（max → xhigh）。
			mapped, ok := wireOfProduct(level)
			if !ok {
				continue
			}
			wire = mapped
		}
		if seen[wire] {
			continue // 不允许重复：保留首次出现
		}
		seen[wire] = true
		if wire == "off" {
			// off 是「关闭思考」开关，不是档位：不进 efforts。
			offSeen = true
			continue
		}
		parsed = append(parsed, opt{wire: wire, level: level})
	}

	// 只有 off 一档 → 「视为无档位」（协议 §4.1），但「可关闭思考」这一事实要留住。
	if offSeen && len(parsed) == 0 {
		t := true
		return nil, "", &t
	}
	// 一档合法档位都没有（且没有 off）→ 整块当未声明。
	if len(parsed) == 0 {
		return nil, "", nil
	}
	efforts = make([]string, 0, len(parsed))
	for _, p := range parsed {
		efforts = append(efforts, p.wire)
	}
	if offSeen {
		t := true
		canDisable = &t
	} else {
		// options 非空且没有 off ⇒ 上游声明了档位但**没有**关闭项。
		// 这是「上游显式声明不可关闭」（false），不是「未声明」（nil）。
		f := false
		canDisable = &f
	}
	// defaultLevel 必须落在 options 内；可以按产品侧名或 wire 值命中。
	if d := strings.TrimSpace(cfg.DefaultLevel); d != "" {
		if d == "off" && offSeen {
			def = "off"
		} else {
			for _, p := range parsed {
				if p.wire == d || (p.level != "" && p.level == d) {
					def = p.wire
					break
				}
			}
		}
	}
	return efforts, def, canDisable
}

// wireOfProduct 把产品侧档位名映射成 wire 值（协议 §4.1：max → xhigh）。
func wireOfProduct(level string) (string, bool) {
	switch level {
	case "max":
		return "xhigh", true
	case "":
		return "", false
	}
	if wireLevels[level] {
		return level, true
	}
	return "", false
}

// ---------------------------------------------------------------------------
// 目录 → meta.ModelInfo
// ---------------------------------------------------------------------------

// FetchModels 拉取模型目录。
//
// 兜底纪律（协议 §6）：远端失败 / 解析出 0 条 → 回退静态兜底表且**不返回错误**
// （目录是展示与能力查询的数据来源，让整条渠道因目录失败而消失没有收益）。
// 唯一例外是**目录门控**：本地压根没有凭据时返回空表且不报错（面板据此隐藏整个渠道
// 分组，而不是把「没登录」显示成「渠道故障」）。
func (c *Client) FetchModels(a *Auth) []meta.ModelInfo {
	entries, err := c.fetchCatalog(a)
	switch {
	case errors.Is(err, errNoAccount):
		return []meta.ModelInfo{}
	case err != nil || len(entries) == 0:
		if err == nil {
			err = errors.New("目录解析出 0 条")
		}
		if c.Logf != nil {
			c.Logf("lobsterai：模型目录不可用（%v），回退静态兜底表 %d 条", err, len(staticModelIDs))
		}
		return StaticModels()
	}
	return modelInfosOf(entries)
}

// CatalogLoaded 报告本进程是否成功拉过远端目录（用于区分「目录里没这个模型」
// 与「目录压根拉不到」：前者要拒绝，后者不能拒）。
func (c *Client) CatalogLoaded(a *Auth) bool {
	c.catalogMu.Lock()
	defer c.catalogMu.Unlock()
	if len(c.catalogIDs) == 0 {
		return false
	}
	return !c.catalogFail
}

// KnownModelID 报告 id 是否被远端目录确认（用于 ChatStream 的本地拒绝）。
// 远端目录不可用时返回 false —— 调用方不应据此拒绝（静态表已覆盖常见模型）。
func (c *Client) KnownModelID(a *Auth, id string) bool {
	c.catalogMu.Lock()
	loaded := len(c.catalogIDs) > 0 && !c.catalogFail
	if loaded {
		ok := c.catalogIDs[id]
		c.catalogMu.Unlock()
		return ok
	}
	c.catalogMu.Unlock()

	entries, err := c.fetchCatalog(a)
	if err != nil {
		c.catalogMu.Lock()
		c.catalogFail = true
		c.catalogMu.Unlock()
		return false
	}
	ids := make(map[string]bool, len(entries))
	for _, e := range entries {
		ids[e.ID] = true
	}
	c.catalogMu.Lock()
	c.catalogIDs = ids
	c.catalogAt = time.Now()
	c.catalogFail = false
	ok := ids[id]
	c.catalogMu.Unlock()
	return ok
}

// modelInfosOf 把归一化条目转成 meta.ModelInfo。
//
// 字段口径（「未知不声明」哲学）：
//   - Context/MaxTokens 只在 >0 时写入（0 = 未声明，用 nil 表达）；
//   - SupportsTools 是**渠道级**声明：本渠道对话体有完整 tools 字段，
//     且 kimi-k3-agentic-v1 能力头就是 agentic 面。远端条目里没有 per-model
//     工具能力字段，故这是渠道级声明，不是逐模型实测；
//   - 思考能力：能力位为真、或上游声明了档位表、或声明了「可关闭思考」。
func modelInfosOf(entries []entry) []meta.ModelInfo {
	out := make([]meta.ModelInfo, 0, len(entries))
	for _, e := range entries {
		mi := meta.ModelInfo{
			ID:   e.ID,
			Name: e.Name,
			Capabilities: meta.Capabilities2{
				Tools:  true,
				Vision: e.SupportsImage,
				Reasoning: e.SupportsThinking || len(e.Efforts) > 0 ||
					(e.CanDisableThinking != nil && *e.CanDisableThinking),
			},
		}
		if e.ContextWindow > 0 {
			ctx := int(e.ContextWindow)
			mi.Context = &ctx
		}
		// 思考档位（W3-32）：上游声明的档位表 / 默认档 / 能否关思考三态。
		mi.Efforts = meta.CleanEfforts(e.Efforts)
		mi.DefaultEffort = e.DefaultEffort
		mi.CanDisableThinking = e.CanDisableThinking
		// 倍率（W3-60）：只有**上游显式给出正数倍率**的条目才上报——normalizeEntry
		// 已保证 HasMultiplier ⇔ Multiplier>0。缺失时不给条目，面板显「未知」：
		// 把缺失当成「免费」是明确禁止的口径。
		if e.HasMultiplier {
			yes := true
			mi.Pricing = &meta.Pricing{Rate: e.Multiplier, Explicit: &yes}
		}
		out = append(out, mi)
	}
	return out
}
