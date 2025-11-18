package server_kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/IBM/sarama"
	"github.com/dnwe/otelsarama"
	"log"
	"os"
	"syscall"
	"time"
)

const (
	address         = "127.0.0.1:9092"
	topic           = "otel_kafka"
	consumerGroupID = "otel_kafka_consumerGroup"
)

type UserLog struct {
	UserID  string    `json:"userId"`
	Action  string    `json:"action"`
	Time    time.Time `json:"time"`
	Details string    `json:"details"`
}

var client sarama.ConsumerGroup
var sigChan = make(chan os.Signal, 1)

func Bootstrap() bool {
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second
	var err error
	client, err = sarama.NewConsumerGroup([]string{address}, consumerGroupID, config)
	if err != nil {
		log.Fatalf("unable to create kafka consumer group: %v", err)
		return false
	}

	handler := otelsarama.WrapConsumerGroupHandler(&consumerHandler{})

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		for {
			err = client.Consume(ctx, []string{topic}, handler)
			if err != nil {
				log.Printf("consume error: %v", err)
			}
			select {
			case <-sigChan:
				cancel()
				return
			default:
			}
		}
	}()
	return true
}

type consumerHandler struct{}

func (h *consumerHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}
func (h *consumerHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}
func (h *consumerHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		userLog := &UserLog{}
		err := json.Unmarshal(msg.Value, userLog)
		if err != nil {
			log.Println(err)
			continue
		}
		fmt.Printf("Received message: key=%s, value=%s, partition=%d, offset=%d\n", string(msg.Key), string(msg.Value), msg.Partition, msg.Offset)
		sess.MarkMessage(msg, "")
	}
	return nil
}

func Close() {
	sigChan <- syscall.SIGQUIT
	if client != nil {
		err := client.Close()
		if err != nil {
			log.Fatalf("unable to close kafka client: %v", err)
			return
		}
	}
}
