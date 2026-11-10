package lobsterai

import (
	"errors"
	"io"
	"sync"
	"time"
)

// ErrIdleTimeout 是流式响应空闲看门狗触发的错误。
var ErrIdleTimeout = errors.New("idle timeout: 上游流空闲超时")

// NewIdleReader 包一层空闲看门狗：连续 idle 时间无数据即关闭底层并让 Read 返回
// ErrIdleTimeout。rc 为 nil 或 idle<=0 时直通。
//
// 为什么需要它：上游只支持 SSE，一个卡住的连接会一直占着 worker，直到客户端放弃。
// 空闲看门狗把「卡住」变成可分类的 IdleTimeout（可重试），而不是无限等待。
func NewIdleReader(rc io.ReadCloser, idle time.Duration) io.ReadCloser {
	if rc == nil || idle <= 0 {
		return rc
	}
	r := &idleReader{rc: rc, idle: idle}
	r.timer = time.AfterFunc(idle, r.fire)
	return r
}

type idleReader struct {
	rc    io.ReadCloser
	idle  time.Duration
	mu    sync.Mutex
	timer *time.Timer
	fired bool
}

// fire 由定时器调用：标记超时并关掉底层连接（Read 会因此立即返回）。
func (r *idleReader) fire() {
	r.mu.Lock()
	r.fired = true
	r.mu.Unlock()
	_ = r.rc.Close()
}

func (r *idleReader) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	r.mu.Lock()
	fired := r.fired
	if !fired && n > 0 && r.timer != nil {
		r.timer.Reset(r.idle)
	}
	r.mu.Unlock()
	if fired {
		return n, ErrIdleTimeout
	}
	return n, err
}

func (r *idleReader) Close() error {
	r.mu.Lock()
	if r.timer != nil {
		r.timer.Stop()
	}
	r.mu.Unlock()
	return r.rc.Close()
}
