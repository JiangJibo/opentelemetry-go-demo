package server_redis

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"log"
	"time"
)

var client *redis.Client

func Bootstrap() bool {
	client = redis.NewClient(&redis.Options{
		Addr:            "localhost:6379",
		Password:        "123456",
		DB:              0,
		PoolSize:        10,
		MinIdleConns:    5,
		ConnMaxIdleTime: 60 * 60 * 1e9,
	})

	ctx := context.Background()
	err := client.Ping(ctx).Err()
	if err != nil {
		log.Println(fmt.Errorf("创建 Redis 客户端失败：%w", err))
		return false
	}

	// Enable tracing instrumentation.
	if err = redisotel.InstrumentTracing(client); err != nil {
		panic(err)
		return false
	}

	// Enable metrics instrumentation.
	if err = redisotel.InstrumentMetrics(client); err != nil {
		panic(err)
		return false
	}
	log.Println("创建redis客户端成功")
	return true
}

func DoRedisService(ctx context.Context) {
	err := client.Set(ctx, "otel_demo_server", "RedisServiceValue", 10*time.Second).Err()
	if err != nil {
		log.Println(fmt.Errorf("<UNK> Redis <UNK>%w", err))
		return
	}
}

func Close() {
	err := client.Close()
	if err != nil {
		log.Println(fmt.Errorf("<UNK> Redis <UNK>%w", err))
	}
}
