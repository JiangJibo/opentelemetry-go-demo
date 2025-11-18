package client_rocketmq

import (
	"context"
	"fmt"
	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/producer"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
	"log"
	"time"
)

const (
	brokerAddr     = "127.0.0.1:9876"
	traceParentKey = "traceparent"
)

var rocketmqProducer rocketmq.Producer

func Bootstrap() bool {
	var err error
	rocketmqProducer, err = rocketmq.NewProducer(
		producer.WithNameServer([]string{brokerAddr}),
		producer.WithGroupName("default"),
		producer.WithRetry(3),
	)
	if err != nil {
		log.Fatalf("create rocketmq producer error: %v", err)
		return false
	}
	err = rocketmqProducer.Start()
	if err != nil {
		log.Fatalf("启动生产者失败：%v\n", err)
		return false
	}
	return true
}

func SendMessage(ctx context.Context) {
	topic := "databuff_rocketmq" // 消息主题（需提前在 RocketMQ 中创建）

	tracer := otel.Tracer("demo-custom-rocketmq-service")
	_, span := tracer.Start(ctx, "Produce "+topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKey.String("rocketmq"),
			semconv.MessagingDestinationName(topic),
			attribute.Key("broker.addr").String(brokerAddr),
		))

	defer span.End()

	carrier := make(propagation.MapCarrier)
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	carrier[traceParentKey] = fmt.Sprintf("00-%s-%s-01", span.SpanContext().TraceID().String(), span.SpanContext().SpanID().String())

	messages := []*primitive.Message{
		primitive.NewMessage(topic, []byte("这是普通消息1")).
			WithTag("df_tag").          // 消息标签（可选，用于消费者过滤）
			WithKeys([]string{"key1"}), // 消息 Key（用于消息查询
	}

	for k, v := range carrier {
		for _, message := range messages {
			message.WithProperty(k, v)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()
	result, err := rocketmqProducer.SendSync(ctx, messages...)

	span.SetAttributes(
		attribute.Key("body.length").Int(len(messages[0].Body)),
		attribute.Key("tag").String(messages[0].GetTags()),
	)

	if err != nil {
		log.Printf("send message error: %v", err)
		span.SetStatus(codes.Error, "send message error")
		span.RecordError(err, trace.WithStackTrace(true))
		return
	}

	if result.Status != primitive.SendOK {
		span.SetStatus(codes.Error, "send message failed")
		log.Printf("send message failed: %v", result)
		return
	}
	span.SetAttributes(
		attribute.Key("queue.id").Int(result.MessageQueue.QueueId),
	)
}

func Close() {
	if rocketmqProducer != nil {
		err := rocketmqProducer.Shutdown()
		if err != nil {
			log.Printf("close rocketmq producer error: %v", err)
		}
	}
}
