package server_rocketmq

import (
	"context"
	"fmt"
	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.36.0"
	"go.opentelemetry.io/otel/trace"
	"log"
)

const (
	traceParentKey = "traceparent"
	consumeGroup   = "databuff_rocketmq_group"
)

var rocketmqConsumer rocketmq.PushConsumer

func Bootstrap() bool {
	var err error
	rocketmqConsumer, err = rocketmq.NewPushConsumer(
		consumer.WithNameServer([]string{"127.0.0.1:9876"}),
		consumer.WithGroupName(consumeGroup),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromLastOffset),
		consumer.WithPullBatchSize(10),
	)
	if err != nil {
		log.Fatalf("create rocketmq push consumer error: %v", err)
		return false
	}
	err = rocketmqConsumer.Start()
	if err != nil {
		log.Fatalf("start rocketmq push consumer error: %v", err)
		return false
	}

	topic := "databuff_rocketmq"
	err = rocketmqConsumer.Subscribe(
		topic,
		consumer.MessageSelector{Type: consumer.TAG, Expression: "df_tag"},
		func(ctx context.Context, messages ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
			for _, msg := range messages {
				consumeMessage(msg)
			}
			return consumer.ConsumeSuccess, nil
		},
	)
	if err != nil {
		panic(err)
		return false
	}
	return true
}

func consumeMessage(msg *primitive.MessageExt) {
	carrier := propagation.MapCarrier{}
	for k, v := range msg.GetProperties() {
		if k == traceParentKey {
			carrier[traceParentKey] = v
			break
		}
	}

	ctx := context.Background()
	extractedCtx := otel.GetTextMapPropagator().Extract(ctx, carrier)
	tracer := otel.Tracer("demo-custom-rocketmq-service")

	_, span := tracer.Start(extractedCtx, "Consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKey.String("rocketmq"),
			attribute.Key("broker.addr").String(msg.Queue.BrokerName),
			attribute.Key("topic").String(msg.Topic),
			attribute.Key("msg.body").Int(len(msg.Body)),
			attribute.Key("msg.id").String(msg.MsgId),
		))
	defer span.End()
	fmt.Printf("收到消息：MsgID=%s, Topic=%s, Tag=%s, Key=%s, 内容=%s\n", msg.MsgId, msg.Topic, msg.GetTags(), msg.GetKeys(), string(msg.Body))
}

func Close() {
	if rocketmqConsumer != nil {
		err := rocketmqConsumer.Shutdown()
		if err != nil {
			log.Fatalf("close rocketmq push consumer error: %v", err)
		}
	}
}
