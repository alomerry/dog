package dog_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alomerry/dog/sdk/internal/buffer"
)

func newBuffer(t *testing.T, opt buffer.Options) *buffer.Buffer {
	t.Helper()
	b, err := buffer.New(t.TempDir(), opt)
	if err != nil {
		t.Fatalf("new buffer: %v", err)
	}
	return b
}

func TestSaveAndFlushSuccess(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.Header.Get("Content-Type") != "application/x-protobuf" {
			t.Errorf("content type = %q", r.Header.Get("Content-Type"))
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	b := newBuffer(t, buffer.Options{})
	if err := b.Save([]byte("payload-1")); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := b.Save([]byte("payload-2")); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := b.Flush(context.Background(), srv.URL, srv.Client()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if hits != 2 {
		t.Errorf("hits = %d, want 2", hits)
	}
	if count := len(bufferFiles(b)); count != 0 {
		t.Errorf("remaining buffer files = %d, want 0", count)
	}
}

func TestFlushFailureKeepsFiles(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	b := newBuffer(t, buffer.Options{})
	_ = b.Save([]byte("payload-1"))
	if err := b.Flush(context.Background(), srv.URL, srv.Client()); err == nil {
		t.Fatal("expected flush error on 500")
	}
	if count := len(bufferFiles(b)); count != 1 {
		t.Errorf("remaining = %d, want 1", count)
	}
}

func TestFlushClientErrorDropsFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	b := newBuffer(t, buffer.Options{})
	_ = b.Save([]byte("bad-data"))
	// 4xx 属于不可恢复错误，Flush 返回错误但文件应被清理避免永久积压。
	if err := b.Flush(context.Background(), srv.URL, srv.Client()); err == nil {
		t.Fatal("expected flush error on 400")
	}
	if count := len(bufferFiles(b)); count != 0 {
		t.Errorf("remaining = %d, want 0", count)
	}
}

func TestEnforceCapsBySize(t *testing.T) {
	b := newBuffer(t, buffer.Options{MaxBytes: 1500})
	payload := make([]byte, 800)
	_ = b.Save(payload)
	time.Sleep(10 * time.Millisecond)
	_ = b.Save(payload)
	time.Sleep(10 * time.Millisecond)
	_ = b.Save(payload)
	b.EnforceCaps()
	files := bufferFiles(b)
	// 3*800=2400 > 1500：应至少淘汰最旧文件。
	if len(files) > 2 {
		t.Errorf("files = %d, want <= 2", len(files))
	}
}

func TestEnforceCapsByAge(t *testing.T) {
	b := newBuffer(t, buffer.Options{MaxAge: time.Hour})
	if err := b.Save([]byte("old")); err != nil {
		t.Fatalf("save: %v", err)
	}
	files := bufferFiles(b)
	if len(files) != 1 {
		t.Fatalf("files = %d, want 1", len(files))
	}
	old := time.Now().Add(-2 * time.Hour)
	for _, f := range files {
		if err := os.Chtimes(filepath.Join(b.Dir(), f), old, old); err != nil {
			t.Fatalf("chtimes: %v", err)
		}
	}
	b.EnforceCaps()
	if count := len(bufferFiles(b)); count != 0 {
		t.Errorf("files after age cleanup = %d, want 0", count)
	}
}

func bufferFiles(b *buffer.Buffer) []string {
	entries, err := os.ReadDir(b.Dir())
	if err != nil {
		return nil
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}
