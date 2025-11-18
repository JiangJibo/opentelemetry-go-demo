package server_grpc

import (
	"context"
	pb "go-agent-demo/proto/hello/proto/hello"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"log"
	"net"
)

var lis net.Listener

type server struct {
	pb.UnimplementedHelloServiceServer
}

func (s *server) Hello(ctx context.Context, in *pb.HelloRequest) (*pb.HelloResponse, error) {
	log.Println("GRPC receive request")
	return &pb.HelloResponse{Message: "Hello " + in.Name}, nil
}

func Bootstrap() bool {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("无法监听端口: %v", err)
		return false
	}
	s := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	pb.RegisterHelloServiceServer(s, &server{})
	log.Println("gRPC服务已启动，监听端口 50051...")

	if err := s.Serve(lis); err != nil {
		log.Fatalf("服务启动失败: %v", err)
		return false
	}
	return true
}

func Close() {
	if err := lis.Close(); err != nil {
		log.Println("close grpc server listener failed!: ", err)
	}
}
