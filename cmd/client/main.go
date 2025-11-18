package main

import (
	"context"
	"fmt"
	"github.com/gin-gonic/gin"
	grpcclient "go-agent-demo/cmd/client/grpc"
	httpclient "go-agent-demo/cmd/client/http"
	clientkafka "go-agent-demo/cmd/client/kafka"
	rocketmqclient "go-agent-demo/cmd/client/rocketmq"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.8.0"
	"log"
	"net/http"
	"time"
)

const ServiceName = "otel-go-client"

func initOTelSDK(ctx context.Context) (func(ctx2 context.Context) (error, error), error) {
	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithProcess(),
		resource.WithTelemetrySDK(),
		resource.WithProcessExecutableName(),
		resource.WithAttributes(
			semconv.ServiceNameKey.String(ServiceName),
			semconv.DeploymentEnvironmentKey.String("dev"),
		),
	)
	if err != nil {
		log.Fatalf("failed to create res: %v", err)
		return nil, err
	}

	exporter, err := otlptracehttp.New(
		ctx,
		// 核心配置：后端 OTLP HTTP 接收地址（Jaeger 默认 HTTP 端口 4318，路径 /v1/traces）
		otlptracehttp.WithEndpoint("localhost:4319"),
		otlptracehttp.WithURLPath("/v1/traces"), // 固定路径（OTLP HTTP 标准）
		otlptracehttp.WithInsecure(),            // 开发环境禁用 TLS（生产环境启用）
		// 可选：设置请求超时（默认 10 秒）
		otlptracehttp.WithTimeout(5*time.Second),
		// 可选：添加 HTTP 请求头（如认证、自定义标签）
		otlptracehttp.WithHeaders(map[string]string{
			"X-App-Name": ServiceName,
			// 生产环境示例：添加 Bearer Token 认证
			// "Authorization": "Bearer your-token-here",
			// 生产环境示例：添加 Basic Auth（base64 编码 "username:password"）
			// "Authorization": "Basic dXNlcjE6cGFzc3dvcmQ=",
		}),
	)
	if err != nil {
		log.Fatalf("init otlptrace sdk : %v", err)
		return nil, err
	}

	tp := trace.NewTracerProvider(
		trace.WithBatcher(exporter),
		trace.WithResource(res),
		trace.WithSampler(
			trace.ParentBased(trace.TraceIDRatioBased(0.5)), // 优先继承父决策
		),
	)

	otel.SetTracerProvider(tp)

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	// --------------------------
	// 3. 配置指标（otlpmetrichttp 推送）
	// --------------------------
	metricExporter, err := otlpmetrichttp.New(
		ctx,
		// 核心配置：后端 OTLP HTTP 指标接收地址（以 VictoriaMetrics 为例）
		otlpmetrichttp.WithEndpoint("localhost:4319"),
		otlpmetrichttp.WithURLPath("/v1/metrics"),
		otlpmetrichttp.WithInsecure(),
		otlpmetrichttp.WithTimeout(60*time.Second),
		// 可选：添加 HTTP 头（认证、自定义标签）
		otlpmetrichttp.WithHeaders(map[string]string{
			"X-App-Name": ServiceName,
			// 生产环境示例：Bearer Token 认证
			// "Authorization": "Bearer your-vm-token",
		}),
	)
	if err != nil {
		return nil, err
	}

	if err != nil {
		log.Fatalf("init otlpmetricgrpc : %v", err)
		return nil, err
	}

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter, sdkmetric.WithInterval(10*time.Second))), // 10秒上报一次指标
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(mp)

	// 返回嵌套函数（闭包，可访问外层的 tracerProvider、meterProvider）
	return func(shutdownCtx context.Context) (error, error) {
		var traceErr error
		var metricErr error

		// 关闭追踪器，记录错误
		if err := tp.Shutdown(shutdownCtx); err != nil {
			log.Printf("追踪器关闭失败: %v", err)
			traceErr = err
		}

		// 关闭指标提供者，记录错误
		if err := mp.Shutdown(shutdownCtx); err != nil {
			log.Printf("指标提供者关闭失败: %v", err)
			metricErr = err
		}

		// 返回两个错误：第一个是追踪器关闭错误，第二个是指标提供者关闭错误
		return traceErr, metricErr
	}, nil
}

func main() {

	ctx := context.Background()

	shutdown, err := initOTelSDK(ctx)
	if err != nil {
		log.Fatalf("init otel sdk : %v", err)
		return
	}

	defer shutdown(ctx)

	r := gin.Default()

	// 正确：otelgin.WithFilter 作为可变参数传入
	r.Use(
		otelgin.Middleware(
			ServiceName, // 第一个参数：服务名称
			// 第二个参数：Option 配置（过滤 /metrics 接口）
			otelgin.WithFilter(func(request *http.Request) bool {
				// 返回 true 表示不追踪该请求，false 表示需要追踪
				return request.URL.Path != "/metrics" // 修正逻辑：路径是 /metrics 则过滤
			}),
		),
	)

	if success := grpcclient.Bootstrap(); !success {
		log.Fatal("failed to bootstrap grpc client")
		return
	}
	defer grpcclient.Close()

	if success := rocketmqclient.Bootstrap(); !success {
		log.Fatal("failed to bootstrap rocketmq client")
		return
	}
	defer rocketmqclient.Close()

	if success := clientkafka.Bootstrap(); !success {
		log.Fatal("failed to bootstrap kafka")
		return
	}
	defer clientkafka.Close()

	for i := 0; i < 5; i++ {
		r.GET(fmt.Sprintf("/methodA%d", i), httpclient.Controller)
	}

	if err := r.Run(":8085"); err != nil {
		log.Fatal(err)
	}
}
