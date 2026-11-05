package ginmiddleware_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	sdk "github.com/alomerry/dog/sdk"
	"github.com/alomerry/dog/sdk/ginmiddleware"
	"github.com/alomerry/dog/sdk/internal/otlptest"
	"github.com/gin-gonic/gin"
)

func setupGin(t *testing.T) *otlptest.Collector {
	t.Helper()
	gin.SetMode(gin.TestMode)
	c := otlptest.New()
	t.Cleanup(c.Srv.Close)
	if err := sdk.Init(
		sdk.WithAppName("gin-app"),
		sdk.WithEndpoint(c.Srv.URL),
		sdk.WithBufferDir(t.TempDir()),
		sdk.WithReportInterval(50*time.Millisecond),
	); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() { _ = sdk.Shutdown(context.Background()) })
	return c
}

func TestGinMiddleware(t *testing.T) {
	c := setupGin(t)
	r := gin.New()
	r.Use(ginmiddleware.HTTP(), gin.Recovery())
	r.GET("/api/users/:id", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	r.GET("/api/bad", func(c *gin.Context) {
		c.String(http.StatusBadRequest, "bad")
	})
	r.GET("/api/boom", func(c *gin.Context) {
		panic("explode")
	})

	srv := httptest.NewServer(r)
	defer srv.Close()
	client := srv.Client()

	for _, tc := range []struct {
		path      string
		wantCode  int
		wantError bool
	}{
		{"/api/users/42", 200, false},
		{"/api/bad", 400, true},
		{"/api/boom", 500, true},
	} {
		resp, err := client.Get(srv.URL + tc.path)
		if err != nil {
			t.Fatalf("%s: %v", tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.wantCode {
			t.Errorf("%s: code = %d, want %d", tc.path, resp.StatusCode, tc.wantCode)
		}
	}

	_ = sdk.Shutdown(context.Background())

	ok := c.FindSpan("GET /api/users/:id")
	if ok == nil {
		t.Fatal("route-template span missing")
	}
	if ok.Status == 2 {
		t.Error("ok span should not be error")
	}

	bad := c.FindSpan("GET /api/bad")
	if bad == nil || bad.Status != 2 {
		t.Error("4xx span should be marked error")
	}

	boom := c.FindSpan("GET /api/boom")
	if boom == nil || boom.Status != 2 {
		t.Error("panic span should be marked error")
	}
}
