package lobsterai

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// 流程状态（与 authflow.State 对齐）。
//
// 渠道无常驻进程：auth.begin / auth.status / auth.finish / auth.cancel 各在不同进程里
// 跑，因此**文件即状态**，不允许把流程状态只放内存。
const (
	FlowStarting    = "starting"
	FlowWaitingUser = "waiting_user"
	FlowExchanging  = "exchanging"
	FlowSuccess     = "success"
	FlowFailed      = "failed"
	FlowExpired     = "expired"
	FlowCancelled   = "cancelled"
)

// FlowTTL 暴露本次登录流程的最长存活时间，供 auth.begin 对齐等待上限。
//
// 不要改成 5 分钟：app 侧的 loginTimeout 是 5 分钟，比本包的 flowTTL 短。
// 直接用 5 分钟会在「用户仍在登录页输入账号」时先放弃并关掉回调口，浏览器/手动回调
// 随后抵达时只能得到连接被拒或「没有进行中的登录流程」（旧版实测问题 2026-10-18）。
func FlowTTL() time.Duration { return LoginFlowTTL }

// Flow 是一次 loopback 登录的持久化状态。
type Flow struct {
	ID string `json:"id"`
	// State 是回调时**原样比对**的随机串（UUIDv4）。
	State string `json:"state"`
	// LoginUUID 是登录会话生成的**安装 UUID**（随凭据持久化，exchange/refresh 必带）。
	// ⚠️ 它与 State 是**两个不同的值**，勿混。
	LoginUUID string `json:"loginUuid"`
	// FirstKeyfrom / LatestKeyfrom 是登录时刻的毫秒字符串（登录时两者相同）。
	FirstKeyfrom  string `json:"firstKeyfrom"`
	LatestKeyfrom string `json:"latestKeyfrom"`

	// CallbackPort 是**期望**的回调端口（来自配置，0 = 随机）。
	CallbackPort int `json:"callbackPort"`
	// Port 是**实际**监听的端口（worker 绑好后回写）。
	Port int `json:"port,omitempty"`
	// RedirectURI / AuthURL 由 worker 绑定端口后回写。
	RedirectURI string `json:"redirectUri,omitempty"`
	AuthURL     string `json:"authUrl,omitempty"`
	// PortalBase 是本流程使用的 portal 基址（配置覆盖时与默认值不同）。
	PortalBase string `json:"portalBase,omitempty"`
	// APIBase 是本流程使用的数据面基址（exchange 打这里）。
	APIBase string `json:"apiBase,omitempty"`
	// VersionURL 是本流程使用的版本号查询地址（exchange 请求体的 version 取它）。
	// 与 APIBase 同属「配置可覆盖」，否则配置指向 mock 时仍会真出网查版本号。
	VersionURL string `json:"versionUrl,omitempty"`

	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
	Error     string `json:"error,omitempty"`
	UID       string `json:"uid,omitempty"`
	Nickname  string `json:"nickname,omitempty"`
	AuthFile  string `json:"authFile,omitempty"`
	// CanPasteCallback 恒 true（本渠道支持手动粘贴回调地址兜底）。
	CanPasteCallback bool `json:"canPasteCallback,omitempty"`
}

// Terminal 报告流程是否已到终态。
func (f *Flow) Terminal() bool {
	if f == nil {
		return true
	}
	switch f.Status {
	case FlowSuccess, FlowFailed, FlowExpired, FlowCancelled:
		return true
	}
	return false
}

// FlowStore 把流程落盘到 <data>/auths/flows/<flow_id>.json。
type FlowStore struct {
	Dir string
	mu  sync.Mutex
}

// NewFlowStore 构造流程存储。
func NewFlowStore(dataDir string) *FlowStore {
	return &FlowStore{Dir: filepath.Join(dataDir, "auths", "flows")}
}

func (s *FlowStore) path(id string) string {
	return filepath.Join(s.Dir, flowFileName(id)+".json")
}

// flowFileName 去掉路径成分，杜绝目录穿越。
func flowFileName(id string) string {
	id = filepath.Base(strings.TrimSpace(id))
	if id == "" || id == "." || id == ".." || id == string(filepath.Separator) {
		return "invalid"
	}
	return id
}

// Save 原子写入流程（目录 0700、文件 0600）。
func (s *FlowStore) Save(f *Flow) error {
	if f == nil || f.ID == "" {
		return fmt.Errorf("流程缺少 ID")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.Dir, ".flow-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, s.path(f.ID))
}

// Load 读取流程；不存在时返回 os.ErrNotExist。
func (s *FlowStore) Load(id string) (*Flow, error) {
	if strings.TrimSpace(id) == "" {
		return nil, fmt.Errorf("缺少 flow_id")
	}
	data, err := os.ReadFile(s.path(id))
	if err != nil {
		return nil, err
	}
	var f Flow
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("流程文件损坏: %w", err)
	}
	if f.ID == "" {
		f.ID = flowFileName(id)
	}
	return &f, nil
}

// Update 读-改-写流程。
func (s *FlowStore) Update(id string, fn func(*Flow)) error {
	f, err := s.Load(id)
	if err != nil {
		return err
	}
	fn(f)
	return s.Save(f)
}

// Delete 删除流程文件（不存在视为成功）。
func (s *FlowStore) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(s.path(id))
	if err != nil && os.IsNotExist(err) {
		return nil
	}
	return err
}

// GC 清理超时僵尸流程，返回清理数量。
func (s *FlowStore) GC() int {
	entries, err := os.ReadDir(s.Dir)
	if err != nil {
		return 0
	}
	cutoff := time.Now().Add(-FlowTTL() * 3).Unix()
	n := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".json")
		f, err := s.Load(id)
		if err != nil {
			_ = s.Delete(id)
			n++
			continue
		}
		if f.CreatedAt < cutoff && f.Terminal() {
			_ = s.Delete(id)
			n++
		}
	}
	return n
}
