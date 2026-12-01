package lobsterai

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Account 是凭据文件里的 account 段（固定嵌套形的元信息）。
type Account struct {
	UID      string `json:"uid"`
	Nickname string `json:"nickname,omitempty"`
	Region   string `json:"region,omitempty"`
}

// authFile 是凭据文件的落盘形态：**固定嵌套形** `{"auth":{…},"account":{…}}`。
// 读取时兼容扁平形（老文件 / 手工放置的文件）。
type authFile struct {
	Auth    json.RawMessage `json:"auth"`
	Account *Account        `json:"account"`
}

// Store 管理 <data>/auths/lobsterai-<uid>.json 凭据。
type Store struct {
	Dir string
}

// NewStore 构造凭据存储（dataDir 由 core 通过 --data 注入）。
func NewStore(dataDir string) *Store { return &Store{Dir: filepath.Join(dataDir, "auths")} }

// sanitizeName 只保留文件名安全字符（上游 uid 是外部数据，落文件名前必须消毒）。
func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
			r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" || out == "." || out == ".." {
		return "unknown"
	}
	return out
}

// AuthName 返回凭据基名（去 .json），也是 core 的 account_uid。
func AuthName(uid string) string { return AuthPrefix + "-" + sanitizeName(uid) }

// AuthFileName 返回凭据基名：AuthFile 优先，否则由 uid 派生。
func AuthFileName(a *Auth) string {
	if a == nil {
		return ""
	}
	if a.AuthFile != "" {
		return a.AuthFile
	}
	return AuthName(a.UID)
}

// Path 返回凭据文件路径（name 可带 .json）。
func (s *Store) Path(name string) string {
	name = strings.TrimSuffix(filepath.Base(name), ".json")
	return filepath.Join(s.Dir, name+".json")
}

// Save 原子写入凭据（目录 0700、文件 0600），固定嵌套形。
// 返回落盘路径。
func (s *Store) Save(a *Auth) (string, error) {
	if a == nil || strings.TrimSpace(a.UID) == "" {
		return "", errors.New("凭据缺少 uid")
	}
	if strings.TrimSpace(a.AccessToken) == "" {
		return "", errors.New("凭据缺少 accessToken")
	}
	name := AuthFileName(a)
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return "", err
	}
	authBody, err := json.Marshal(a)
	if err != nil {
		return "", err
	}
	out, err := json.MarshalIndent(authFile{
		Auth: authBody,
		Account: &Account{
			UID:      a.UID,
			Nickname: a.Nickname,
			Region:   AuthPrefix,
		},
	}, "", "  ")
	if err != nil {
		return "", err
	}
	path := s.Path(name)
	tmp, err := os.CreateTemp(s.Dir, "."+name+".*.tmp")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if _, err := tmp.Write(out); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return "", err
	}
	_ = os.Chmod(path, 0o600)
	a.AuthFile = name
	return path, nil
}

// Load 按 account_uid（文件基名）读取凭据。
func (s *Store) Load(name string) (*Auth, error) {
	name = strings.TrimSuffix(filepath.Base(strings.TrimSpace(name)), ".json")
	if name == "" {
		return nil, errors.New("凭据名不能为空")
	}
	raw, err := os.ReadFile(s.Path(name))
	if err != nil {
		return nil, err
	}
	a, err := parseAuth(raw)
	if err != nil {
		return nil, err
	}
	a.AuthFile = name
	return a, nil
}

// parseAuth 兼容嵌套形（优先）与扁平形。
func parseAuth(raw []byte) (*Auth, error) {
	var probe authFile
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, err
	}
	if len(probe.Auth) > 0 && string(probe.Auth) != "null" {
		a, err := decodeAuth(probe.Auth)
		if err != nil {
			return nil, err
		}
		// account 段是元信息的权威来源（uid 为空时才回填，避免覆盖 auth 段里的 uid）。
		if probe.Account != nil {
			if strings.TrimSpace(a.UID) == "" {
				a.UID = probe.Account.UID
			}
			if strings.TrimSpace(a.Nickname) == "" {
				a.Nickname = probe.Account.Nickname
			}
		}
		return a, nil
	}
	return decodeAuth(raw)
}

// decodeAuth 解一段凭据 JSON，并做最小校验（必须有 accessToken）。
func decodeAuth(raw []byte) (*Auth, error) {
	var a Auth
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	if strings.TrimSpace(a.AccessToken) == "" {
		return nil, errors.New("凭据缺少 accessToken")
	}
	if a.ExpiresAt == 0 {
		// 兼容「expiresAt 写成字符串 / RFC3339」的老文件形态。
		var probe struct {
			ExpiresAt json.RawMessage `json:"expiresAt"`
		}
		if json.Unmarshal(raw, &probe) == nil && len(probe.ExpiresAt) > 0 {
			a.ExpiresAt = parseExpiresAt(probe.ExpiresAt)
		}
	}
	if a.Nickname == "" {
		a.Nickname = a.UID
	}
	return &a, nil
}

// parseExpiresAt 兼容三种到期时间写法：Unix 秒数字 / 数字字符串 / RFC3339。
func parseExpiresAt(raw json.RawMessage) int64 {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0
	}
	if strings.HasPrefix(s, `"`) {
		var str string
		if json.Unmarshal(raw, &str) != nil {
			return 0
		}
		str = strings.TrimSpace(str)
		if n, err := strconv.ParseInt(str, 10, 64); err == nil {
			return normalizeSec(n)
		}
		if t, err := time.Parse(time.RFC3339, str); err == nil {
			return t.Unix()
		}
		return 0
	}
	var n int64
	if json.Unmarshal(raw, &n) != nil {
		return 0
	}
	return normalizeSec(n)
}

// normalizeSec 把可能以毫秒给出的时间戳归一成秒（>=1e12 视为毫秒）。
func normalizeSec(v int64) int64 {
	if v >= 1e12 {
		return v / 1000
	}
	return v
}

// List 列出全部凭据（按文件名排序，坏文件跳过）。
func (s *Store) List() ([]*Auth, error) {
	entries, err := os.ReadDir(s.Dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*Auth, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		name := strings.TrimSuffix(e.Name(), ".json")
		// 共享 auths 目录，按前缀认领本插件凭据（W3-58）
		if !strings.HasPrefix(name, AuthPrefix+"-") {
			continue
		}
		a, err := s.Load(name)
		if err != nil {
			continue // 坏文件只损失自己
		}
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AuthFile < out[j].AuthFile })
	return out, nil
}

// Delete 删除凭据（不存在视为成功）。
func (s *Store) Delete(name string) error {
	err := os.Remove(s.Path(name))
	if err != nil && os.IsNotExist(err) {
		return nil
	}
	return err
}

// FindByUID 按上游 uid 找凭据（找不到返回 os.ErrNotExist）。
func (s *Store) FindByUID(uid string) (*Auth, error) {
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return nil, os.ErrNotExist
	}
	if a, err := s.Load(uid); err == nil {
		return a, nil
	}
	list, err := s.List()
	if err != nil {
		return nil, err
	}
	for _, a := range list {
		if a.UID == uid {
			return a, nil
		}
	}
	return nil, fmt.Errorf("未找到账号 %s: %w", uid, os.ErrNotExist)
}
