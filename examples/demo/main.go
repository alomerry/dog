// demo 演示业务应用接入 dog SDK 的完整用法：
//
//	go run ./cmd/dog          # 终端 1：启动 dog server（默认 :8080）
//	go run .                  # 终端 2：在 examples/demo 下启动 demo（默认 :8081）
//	curl http://127.0.0.1:8081/api/hello
//
// demo 会自动产生背景流量（成功/失败/慢请求/指标/独立事件），稍等约 1 分钟
// 聚合后即可用 REST API 观察（见仓库 README 的 API 概览）。
package main

import (
	"context"
	"flag"
	"log"
	"math/rand"
	"net/http"
	"time"

	sdk "github.com/alomerry/dog/sdk"
	"github.com/alomerry/dog/sdk/ginmiddleware"
	"github.com/gin-gonic/gin"
)

func main() {
	var (
		endpoint = flag.String("server", "http://127.0.0.1:8080", "dog server OTLP/HTTP endpoint")
		addr     = flag.String("addr", ":8081", "demo listen address")
		appName  = flag.String("app", "demo-web", "application name")
		traffic  = flag.Bool("traffic", true, "enable background traffic generator")
	)
	flag.Parse()
	gin.SetMode(gin.ReleaseMode)

	if err := sdk.Init(
		sdk.WithAppName(*appName),
		sdk.WithEndpoint(*endpoint),
		sdk.WithEnv("dev"),
		sdk.WithVersion("v0.1.0"),
	); err != nil {
		log.Fatalf("dog init: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = sdk.Shutdown(ctx)
	}()

	if *traffic {
		go backgroundTraffic(*addr)
	}

	r := gin.New()
	// 埋点中间件在前、Recovery 在后，保证 panic 也被记录为错误事务。
	r.Use(ginmiddleware.HTTP(), gin.Recovery())

	r.GET("/api/hello", func(c *gin.Context) {
		// 子事务：一次下游调用，与根事务在同一 trace。
		ctx, rpc := sdk.StartTransaction(c.Request.Context(), "RPC", "user-service")
		defer rpc.Complete()
		rpc.AddData("uid", "42")
		sdk.LogEvent(ctx, "Cache", "hit", "key", "user:42")
		time.Sleep(time.Duration(20+rand.Intn(80)) * time.Millisecond)
		c.JSON(http.StatusOK, gin.H{"message": "hello dog"})
	})

	r.GET("/api/fail", func(c *gin.Context) {
		// 模拟业务失败：错误会进入报错大盘。
		if err := failBusiness(); err != nil {
			sdk.LogError(c.Request.Context(), "下单失败", err)
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "order failed"})
	})

	r.GET("/api/panic", func(c *gin.Context) {
		panic("boom! panic in handler")
	})

	r.GET("/api/slow", func(c *gin.Context) {
		time.Sleep(time.Duration(1+rand.Intn(3)) * time.Second)
		c.JSON(http.StatusOK, gin.H{"message": "slow but ok"})
	})

	log.Printf("demo(%s) listening on %s, reporting to %s", *appName, *addr, *endpoint)
	if err := r.Run(*addr); err != nil {
		log.Fatal(err)
	}
}

// backgroundTraffic 周期产生指标与独立事件/错误（无活跃事务场景）。
func backgroundTraffic(addr string) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	ctx := context.Background()
	for range ticker.C {
		sdk.LogMetricForCount(ctx, "demo.qps")
		sdk.LogMetricForDuration(ctx, "demo.cost", time.Duration(rand.Intn(500))*time.Millisecond)
		sdk.LogMetricForSum(ctx, "demo.amount", rand.Float64()*100)

		switch rand.Intn(6) {
		case 0:
			sdk.LogEvent(ctx, "Cache", "reload", "size", "1024")
		case 1:
			sdk.LogError(ctx, "后台任务失败", errFake("job timeout"))
		default:
			// 打一下本地接口，产生常规事务流量。
			go func() {
				client := &http.Client{Timeout: 10 * time.Second}
				for _, path := range []string{"/api/hello", "/api/hello", "/api/slow"} {
					if rand.Intn(8) == 0 {
						path = "/api/fail"
					}
					resp, err := client.Get("http://127.0.0.1" + addr + path)
					if err == nil {
						resp.Body.Close()
					}
				}
			}()
		}
	}
}

func failBusiness() error { return errFake("insufficient balance") }

type errFake string

func (e errFake) Error() string { return string(e) }
