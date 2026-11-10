package lobsterai

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// expireLoc 本渠道的墙钟口径（固定 UTC+8）。
// 上游是国内服务，无时区后缀的时间串一律按北京时间解析。
var expireLoc = time.FixedZone("UTC+8", 8*60*60)

// decodeObject 把 JSON 解成「键 → 原始值」。
func decodeObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, errors.New("字段缺失")
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, errors.New("不是 JSON 对象")
	}
	return m, nil
}

// businessObject 取业务字段所在的对象：有 `data` 对象就用它，否则用顶层。
// （信封 `{code,msg,data}` 与平铺两种形态都要能吃下。）
func businessObject(top map[string]json.RawMessage) map[string]json.RawMessage {
	if raw, ok := top["data"]; ok {
		if obj, err := decodeObject(raw); err == nil && len(obj) > 0 {
			return obj
		}
	}
	return top
}

// strOfRaw 取 JSON 字符串（非字符串给空串）。
func strOfRaw(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

// intOfRaw 宽松取整数：数字与数字字符串都认（上游的积分数实测给 "100.00"）。
// 小数按截断取整（面板是整数口径）。
func intOfRaw(raw json.RawMessage) int64 {
	if len(raw) == 0 {
		return 0
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		return int64(f)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if g, perr := strconv.ParseFloat(strings.TrimSpace(s), 64); perr == nil {
			return int64(g)
		}
	}
	return 0
}

// boolOfRaw 宽松取布尔：JSON 布尔与 "true"/"false" 字符串都认。
func boolOfRaw(raw json.RawMessage) (bool, bool) {
	if len(raw) == 0 {
		return false, false
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return b, true
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "true":
			return true, true
		case "false":
			return false, true
		}
	}
	return false, false
}

// snippet 截一段响应体用于错误信息（排障线索，不含凭据）。
func snippet(raw []byte) string {
	s := strings.TrimSpace(string(raw))
	if len(s) > 200 {
		s = s[:200]
	}
	if s == "" {
		return "空响应"
	}
	return s
}

// dateOfISO 把上游 ISO8601 的到期时间归一到 UTC+8 墙钟的 **RFC3339 精确时刻**。
// 解析不出（缺失 / 非 ISO）→ 空串：**不得**用零值时间冒充「永不过期」。
//
// 历史：旧实现截到日期粒度，丢了时分秒。面板按「N 小时内到期」分桶需要精确时刻
// （2026-10-19 实测）。无时区后缀的形态必须按 UTC+8 解析：用 time.Parse 会按 UTC 解，
// "2026-10-31 12:00:00" 变成 20:00+08:00，整整偏 8 小时。
func dateOfISO(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.In(expireLoc).Format(time.RFC3339)
	}
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, expireLoc); err == nil {
			return t.Format(time.RFC3339)
		}
	}
	return ""
}

// firstPresent 按给定键序取第一个**存在**的整数值（宽松兼容字符串数字）。
// 判据是键是否存在而不是值是否 > 0：给了 0 就是 0，不该继续往下回退。
func firstPresent(obj map[string]json.RawMessage, keys ...string) int64 {
	for _, k := range keys {
		raw, ok := obj[k]
		if !ok || len(raw) == 0 || string(raw) == "null" {
			continue
		}
		return intOfRaw(raw)
	}
	return 0
}

// stringList 把 JSON 数组解析成字符串切片（形状不符时给 nil）。
func stringList(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil
	}
	return list
}

// contains 判定字符串切片是否含某值（大小写敏感：动作名是协议里的字面量）。
func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

// newUUID4 生成 RFC 4122 v4 UUID（签到幂等键 / 登录 state / 安装 UUID）。
//
// 幂等键由**客户端**生成：上游用它去重，重试时必须换新键才代表「新的一次尝试」。
func newUUID4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand 失败在真实机器上等价于系统不可用；退化为时间派生的伪随机
		// （仅为不 panic：state 比对仍是本地闭环，签到幂等键重复也只会被上游判重）。
		t := time.Now().UnixNano()
		for i := range b {
			b[i] = byte(t >> (uint(i%8) * 8))
		}
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant RFC 4122
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// trimFloat 把倍率格式化成最短十进制表示（0.05 → "0.05"、20 → "20"）。
// 不用 %g：它会把 1e+06 变成科学计数法，与上游面板写法不一致。
func trimFloat(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }
