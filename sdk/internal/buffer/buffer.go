// Package buffer 实现 OTLP 上报数据的本地文件缓冲：
// 上报失败时将原始 protobuf 请求体落盘（轮转文件），服务恢复后自动补传，
// 并按容量与天数上限滚动清理，避免无限膨胀。
//
// 文件布局：每个失败批次对应一个独立文件（dog-<unixnano>-<rand>.pb），
// Flush 时按修改时间从旧到新逐个补传，成功即删除。
package buffer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	filePrefix = "dog-"
	fileSuffix = ".pb"
)

// Options 控制缓冲目录与上限。
type Options struct {
	// MaxBytes 缓冲目录总大小上限，超过后从最旧文件开始淘汰。默认 256MB。
	MaxBytes int64
	// MaxAge 缓冲文件最长保留时间，过期即删除。默认 3 天。
	MaxAge time.Duration
	// FlushInterval 后台补传周期。默认 30s。
	FlushInterval time.Duration
	// Logger 用于输出补传日志，nil 则使用 slog.Default()。
	Logger *slog.Logger
}

func (o *Options) withDefaults() Options {
	opts := *o
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = 256 << 20
	}
	if opts.MaxAge <= 0 {
		opts.MaxAge = 3 * 24 * time.Hour
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = 30 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return opts
}

// Buffer 是线程安全的本地文件缓冲。
type Buffer struct {
	mu  sync.Mutex
	dir string
	opt Options
}

// New 创建缓冲器并确保目录存在。
func New(dir string, opt Options) (*Buffer, error) {
	if dir == "" {
		return nil, errors.New("buffer: dir must not be empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("buffer: create dir %s: %w", dir, err)
	}
	return &Buffer{dir: dir, opt: opt.withDefaults()}, nil
}

// Dir 返回缓冲目录。
func (b *Buffer) Dir() string { return b.dir }

// Save 将一批上报失败的原始请求体落盘。
func (b *Buffer) Save(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Errorf("buffer: rand: %w", err)
	}
	name := fmt.Sprintf("%s%d-%s%s", filePrefix, time.Now().UnixNano(), hex.EncodeToString(suffix[:]), fileSuffix)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := os.WriteFile(filepath.Join(b.dir, name), data, 0o644); err != nil {
		return fmt.Errorf("buffer: write %s: %w", name, err)
	}
	// 每次落盘后顺手执行上限清理，保证磁盘占用有界。
	b.enforceCapsLocked()
	return nil
}

// Flush 尝试将缓冲文件按旧到新补传到 url。
// 仅当服务端返回 2xx 时删除文件；网络错误或 5xx 保留待下次补传；
// 4xx 视为数据本身不可恢复（错误端点/格式），也删除以避免永久积压。
func (b *Buffer) Flush(ctx context.Context, url string, client *http.Client) error {
	b.mu.Lock()
	files, err := b.listLocked()
	b.mu.Unlock()
	if err != nil {
		return err
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	var firstErr error
	for _, f := range files {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if err := flushOne(ctx, client, url, filepath.Join(b.dir, f)); err != nil {
			b.opt.Logger.Warn("dog sdk: buffered report retry failed", slog.String("file", f), slog.Any("err", err))
			if firstErr == nil {
				firstErr = err
			}
			// 连续失败则本轮停止，避免长时间阻塞。
			break
		}
	}
	return firstErr
}

func flushOne(ctx context.Context, client *http.Client, url, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) { // 已被并发清理，跳过
			return nil
		}
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests:
		// 4xx（除 429）为不可恢复错误（错误端点/格式），删除避免永久积压。
		_ = os.Remove(path)
		return fmt.Errorf("buffer: unrecoverable status %d", resp.StatusCode)
	default:
		return fmt.Errorf("buffer: unexpected status %d", resp.StatusCode)
	}
}

// EnforceCaps 按容量与天数上限清理缓冲文件。
func (b *Buffer) EnforceCaps() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.enforceCapsLocked()
}

func (b *Buffer) enforceCapsLocked() {
	files, err := b.listLocked()
	if err != nil || len(files) == 0 {
		return
	}
	// listLocked 已按修改时间升序：files[0] 最旧。
	deadline := time.Now().Add(-b.opt.MaxAge)
	var total int64
	live := make([]string, 0, len(files))
	for _, f := range files {
		info, err := os.Stat(filepath.Join(b.dir, f))
		if err != nil {
			continue
		}
		if info.ModTime().Before(deadline) {
			_ = os.Remove(filepath.Join(b.dir, f))
			continue
		}
		total += info.Size()
		live = append(live, f)
	}
	for i := 0; i < len(live) && total > b.opt.MaxBytes; i++ {
		info, err := os.Stat(filepath.Join(b.dir, live[i]))
		if err != nil {
			continue
		}
		if err := os.Remove(filepath.Join(b.dir, live[i])); err == nil {
			total -= info.Size()
		}
	}
}

// listLocked 返回按修改时间升序排列的缓冲文件名列表。
func (b *Buffer) listLocked() ([]string, error) {
	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), filePrefix) || !strings.HasSuffix(e.Name(), fileSuffix) {
			continue
		}
		files = append(files, e.Name())
	}
	sort.Slice(files, func(i, j int) bool {
		fi, erri := entriesInfo(b.dir, files[i])
		fj, errj := entriesInfo(b.dir, files[j])
		if erri != nil || errj != nil {
			return files[i] < files[j]
		}
		return fi.ModTime().Before(fj.ModTime())
	})
	return files, nil
}

func entriesInfo(dir, name string) (os.FileInfo, error) {
	return os.Stat(filepath.Join(dir, name))
}

// Run 启动周期补传 goroutine，直到 ctx 取消。返回时等待退出。
func (b *Buffer) Run(ctx context.Context, url string, client *http.Client) {
	ticker := time.NewTicker(b.opt.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = b.Flush(ctx, url, client)
			b.EnforceCaps()
		}
	}
}
