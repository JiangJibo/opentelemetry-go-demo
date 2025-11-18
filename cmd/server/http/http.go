package server_http

import (
	"context"
	"fmt"
	"github.com/gin-gonic/gin"
	serveres "go-agent-demo/cmd/server/es"
	servermysql "go-agent-demo/cmd/server/mysql"
	serverredis "go-agent-demo/cmd/server/redis"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"log"
	"net/http"
	"time"
)

var server *http.Server

func Bootstrap() {
	r := gin.Default()

	// 正确：otelgin.WithFilter 作为可变参数传入
	r.Use(
		otelgin.Middleware(
			"otel-go-server", // 第一个参数：服务名称
			// 第二个参数：Option 配置（过滤 /metrics 接口）
			otelgin.WithFilter(func(request *http.Request) bool {
				// 返回 true 表示不追踪该请求，false 表示需要追踪
				return request.URL.Path != "/metrics" // 修正逻辑：路径是 /metrics 则过滤
			}),
		),
	)

	for i := 0; i < 5; i++ {
		url := fmt.Sprintf("/methodB%d", i)
		r.GET(url, handlerHttp)
	}

	//r.GET("/metrics", func(c *gin.Context) {
	//	mp := otel.GetMeterProvider()
	//	mp.Meter("otel-go-server")
	//})

	// 3. 创建 HTTP 服务器，关联 Gin 引擎
	server := &http.Server{
		Addr:    ":8086", // 监听地址
		Handler: r,       // 绑定 Gin 引擎
	}
	log.Println("服务器启动，监听 :8086")
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("启动服务器失败: %s", err)
	}
}

func handlerHttp(c *gin.Context) {

	ctx := c.Request.Context()

	if err := servermysql.DoMysql(c.Request.Context()); err != nil {
		log.Println(err)
	}

	serveres.DoEsService(ctx)

	serverredis.DoRedisService(ctx)

	c.Status(200)
	log.Println("HTTP receive request")
	if _, err := c.Writer.Write([]byte("hello " + c.Request.URL.Path)); err != nil {
		log.Println(err)
	}
}

func Close() {
	// 6. 优雅关闭：设置 5 秒超时，等待现有请求处理完成
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("服务器关闭失败: %s", err)
	}
}
