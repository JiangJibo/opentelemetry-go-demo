package main

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func worker(ctx context.Context, name string) {
	for {
		select {
		case <-ctx.Done(): // 监听取消信号
			fmt.Printf("worker %s: 收到取消信号，退出\n", name)
			return
		default:
			fmt.Printf("worker %s: 正在工作...\n", name)
			time.Sleep(1 * time.Second)
		}
	}
}

func TestContext(*testing.T) {
	// 创建可取消的 context（返回 ctx 和 cancel 函数）
	ctx, cancel := context.WithCancel(context.Background())

	// 启动 2 个子 Goroutine
	go worker(ctx, "A")
	go worker(ctx, "B")

	// 主 Goroutine 运行 3 秒后取消
	time.Sleep(3 * time.Second)
	fmt.Println("主 Goroutine: 触发取消")
	cancel() // 发送取消信号（所有基于该 ctx 的子 Goroutine 都会收到）

	// 等待子 Goroutine 退出（避免主程序提前结束）
	time.Sleep(1 * time.Second)
	fmt.Println("主程序退出")
}

func TestWithTimeout(t *testing.T) {
	// 创建超时上下文（5 秒后自动取消）
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel() // 确保资源释放

	go func() {
		// 模拟耗时任务（6 秒）
		time.Sleep(6 * time.Second)
		fmt.Println("任务完成")
	}()

	done := <-ctx.Done() // 等待超时信号
	fmt.Println("<UNK>", done)
	fmt.Printf("超时退出，原因：%v\n", ctx.Err()) // 输出：context deadline exceeded
}
