package client_grpc

import (
	"context"
	"go-agent-demo/proto/hello/proto/hello"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log"
)

var conn *grpc.ClientConn
var serviceClient hello.HelloServiceClient

func Bootstrap() bool {
	conn, err := grpc.NewClient("localhost:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		log.Fatalf("无法连接到服务器: %v", err)
		return false
	}
	serviceClient = hello.NewHelloServiceClient(conn)
	return true
}

func SendGrpcRequest(ctx context.Context, name string) (string, error) {
	res, err := serviceClient.Hello(ctx, &hello.HelloRequest{Name: name})
	if err != nil {
		log.Fatalf("调用Hello方法失败: %v", err)
		return "", err
	}
	return res.Message, nil
}

func Close() {
	if err := conn.Close(); err != nil {
		log.Printf("close grpc conne failed! : %v", err)
	}
}
