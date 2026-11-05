package middleware_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdk "github.com/alomerry/dog/sdk"
	"github.com/alomerry/dog/sdk/internal/otlptest"
	"github.com/alomerry/dog/sdk/middleware"
	"go.opentelemetry.io/otel/propagation"
)

func setup(t *testing.T) *otlptest.Collector {
	t.Helper()
	c := otlptest.New()
	t.Cleanup(c.Srv.Close)
	if err := sdk.Init(
		sdk.WithAppName("mw-app"),
		sdk.WithEndpoint(c.Srv.URL),
		sdk.WithBufferDir(t.TempDir()),
		sdk.WithReportInterval(50*time.Millisecond),
	); err != nil {
		t.Fatalf("init: %v", err)
	}
	t.Cleanup(func() { _ = sdk.Shutdown(context.Background()) })
	return c
}

func TestHTTPMiddleware(t *testing.T) {
	c := setup(t)
	mux := http.NewServeMux()
	mux.HandleFunc("/api/ok", func(w http.ResponseWriter, r *http.Request) {
		_, tx := sdk.StartTransaction(r.Context(), "RPC", "db-query")
		tx.Complete()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/api/fail", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	mux.HandleFunc("/api/panic", func(w http.ResponseWriter, r *http.Request) {
		panic("bad thing")
	})

	srv := httptest.NewServer(middleware.HTTP(mux))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL + "/api/ok")
	if err != nil {
		t.Fatalf("ok: %v", err)
	}
	resp.Body.Close()

	resp, err = srv.Client().Get(srv.URL + "/api/fail")
	if err != nil {
		t.Fatalf("fail: %v", err)
	}
	resp.Body.Close()

	resp, err = srv.Client().Get(srv.URL + "/api/panic")
	if err != nil {
		t.Fatalf("panic: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("panic response = %d, want 500", resp.StatusCode)
	}

	_ = sdk.Shutdown(context.Background())

	ok := c.FindSpan("GET /api/ok")
	if ok == nil {
		t.Fatal("ok span missing")
	}
	if ok.TxnType != "URL" {
		t.Errorf("ok txn type = %q", ok.TxnType)
	}

	fail := c.FindSpan("GET /api/fail")
	if fail == nil {
		t.Fatal("fail span missing")
	}
	if fail.Status != 2 {
		t.Errorf("fail status = %d, want 2", fail.Status)
	}

	panicSpan := c.FindSpan("GET /api/panic")
	if panicSpan == nil {
		t.Fatal("panic span missing")
	}
	if panicSpan.Status != 2 {
		t.Errorf("panic status = %d, want 2", panicSpan.Status)
	}
}

func TestHTTPMiddlewareTraceparentPropagation(t *testing.T) {
	c := setup(t)
	srv := httptest.NewServer(middleware.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})))
	defer srv.Close()

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/propagate", nil)
	carrier := propagation.HeaderCarrier{}
	carrier.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	propagation.TraceContext{}.Inject(context.Background(), carrier)
	for k, vs := range carrier {
		for _, v := range vs {
			req.Header.Set(k, v)
		}
	}

	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	resp.Body.Close()

	_ = sdk.Shutdown(context.Background())
	s := c.FindSpan("GET /propagate")
	if s == nil {
		t.Fatal("span missing")
	}
	if !strings.EqualFold(s.TraceID, traceID) {
		t.Errorf("trace id = %s, want %s (traceparent not propagated)", s.TraceID, traceID)
	}
}
