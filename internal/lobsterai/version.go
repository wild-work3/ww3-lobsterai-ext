package lobsterai

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

// clientVersionRe 校验版本号形态：`2026.9.4` 与 `2026.9.4-beta.1` 都认。
var clientVersionRe = regexp.MustCompile(`^(\d+(?:\.\d+)*)(?:-[0-9A-Za-z.-]+)?$`)

// versionCache 是进程内的版本号缓存。
//
// **只缓存真值**：查询失败/格式非法时一律不写缓存，下次请求重新查。
// 否则接口长期不可用时会一直发一个过期版本号（而上游按版本号下发不同能力）。
//
// 缓存同时记来源 URL：配置把 version_url 指向本地 mock 时，
// 不能拿 mock 的值去骗真实上游（反之亦然）。
type versionCache struct {
	mu     sync.Mutex
	value  string
	source string
	expiry time.Time
}

var globalVersion versionCache

// ClientVersion 返回进程级客户端版本号（12h 缓存 + 失败回退常量）。
func ClientVersion() string {
	return ClientVersionFor(VersionURL)
}

// ClientVersionFor 用指定的版本号接口地址查（配置覆盖时用，联调/自测可指向本地 mock）。
func ClientVersionFor(versionURL string) string {
	if v := globalVersion.get(versionURL); v != "" {
		return v
	}
	c := &Client{Version: versionURL}
	v, err := c.fetchClientVersion()
	if err != nil || v == "" {
		// 失败**不缓存**：接口恢复后要能立刻用上真值。
		return FallbackClientVersion
	}
	globalVersion.set(versionURL, v)
	return v
}

func (v *versionCache) get(source string) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.value == "" || v.source != source || time.Now().After(v.expiry) {
		return ""
	}
	return v.value
}

func (v *versionCache) set(source, val string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.value = val
	v.source = source
	v.expiry = time.Now().Add(ClientVersionTTL)
}

// resetVersionCache 清空缓存（测试用）。
func resetVersionCache() {
	globalVersion.mu.Lock()
	globalVersion.value = ""
	globalVersion.source = ""
	globalVersion.expiry = time.Time{}
	globalVersion.mu.Unlock()
}

// ClientVersion 返回实例的客户端版本号（缓存 → 远端 → 兜底，失败不缓存）。
func (c *Client) ClientVersion() string {
	return ClientVersionFor(c.versionURL())
}

// fetchClientVersion 查一次版本号接口。
//
// 头只有 Accept + User-Agent：这是第三方域（api-overmind），
// **不需要 Authorization**，也不需要 X-LobsterAI-Client-* 头。
func (c *Client) fetchClientVersion() (string, error) {
	url := c.versionURL()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", UserAgent)

	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: VersionTimeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("lobsterai：版本号接口 HTTP %d", resp.StatusCode)
	}
	return parseClientVersion(raw)
}

// versionURL 返回版本号查询地址（c.Version 优先，空则常量）。
func (c *Client) versionURL() string {
	if v := strings.TrimSpace(c.Version); v != "" {
		return v
	}
	return VersionURL
}

// parseClientVersion 取 `data.value.version` 并校验形态。
func parseClientVersion(raw []byte) (string, error) {
	var top struct {
		Data struct {
			Value struct {
				Version string `json:"version"`
			} `json:"value"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		return "", fmt.Errorf("lobsterai：版本号响应不是 JSON：%w", err)
	}
	v := strings.TrimSpace(top.Data.Value.Version)
	if v == "" {
		return "", errors.New("lobsterai：版本号响应没有 data.value.version")
	}
	if !clientVersionRe.MatchString(v) {
		return "", fmt.Errorf("lobsterai：版本号格式非法（%q）", v)
	}
	return v, nil
}
