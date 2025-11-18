package client_kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/IBM/sarama"
	"github.com/dnwe/otelsarama"
	"go.opentelemetry.io/otel/trace"
	"log"
	"time"
)

const topic = "otel_kafka"

type UserLog struct {
	UserID  string    `json:"userId"`
	Action  string    `json:"action"`
	Time    time.Time `json:"time"`
	Details string    `json:"details"`
}

var producer sarama.AsyncProducer

func initProducerConfig() *sarama.Config {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3
	config.Producer.Return.Successes = true
	config.Producer.Compression = sarama.CompressionSnappy
	config.Producer.Partitioner = sarama.NewRoundRobinPartitioner
	config.Version = sarama.V2_0_0_0
	config.Producer.Timeout = 3 * time.Second
	return config
}

func Bootstrap() bool {
	var err error
	config := initProducerConfig()
	producer, err = sarama.NewAsyncProducer([]string{"127.0.0.1:9092"}, config)
	if err != nil {
		log.Fatalf("Failed to start Sarama producer: %s", err)
		return false
	}
	producer = otelsarama.WrapAsyncProducer(config, producer)
	return true
}

func AsyncSendKafka(ctx context.Context) {
	if producer == nil {
		log.Fatalf("Producer is nil")
		return
	}
	logMsg := UserLog{
		UserID:  "user_123",
		Action:  "login",
		Time:    time.Now(),
		Details: "用户登录成功",
	}
	// 2. JSON 序列化
	msgBody, err := json.Marshal(logMsg)
	if err != nil {
		log.Fatalf("json marshal msg error: %v", err)
		return
	}

	go func() {
		select {
		case success := <-producer.Successes():
			// 处理发送成功的消息
			log.Printf("异步消息发送成功：Topic=%s, Partition=%d, Offset=%d",
				success.Topic, success.Partition, success.Offset)
		case err := <-producer.Errors():
			// 处理发送失败的消息
			log.Printf("异步消息发送失败（内容：%s）：%v",
				string(err.Msg.Value.(sarama.ByteEncoder)), err.Err)
		}
	}()

	// Successes() <-chan *ProducerMessage
	// Input() chan<- *ProducerMessage

	parentSpan := trace.SpanFromContext(ctx)
	traceparent := fmt.Sprintf("00-%s-%s-01", parentSpan.SpanContext().TraceID().String(), parentSpan.SpanContext().SpanID().String())

	producer.Input() <- &sarama.ProducerMessage{
		Topic:     topic,
		Value:     sarama.ByteEncoder(msgBody),
		Timestamp: time.Now(),
		Headers:   []sarama.RecordHeader{{Key: []byte("traceparent"), Value: []byte(traceparent)}},
	}

}

func Close() {
	if producer != nil {
		err := producer.Close()
		if err != nil {
			log.Fatalf("Failed to close Sarama producer: %s", err)
		}
	}
}
