package client_http

import (
	"context"
	"fmt"
	"github.com/gin-gonic/gin"
	clientgrpc "go-agent-demo/cmd/client/grpc"
	clientkafka "go-agent-demo/cmd/client/kafka"
	clientrocketmq "go-agent-demo/cmd/client/rocketmq"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"log"
	"net/http"
	"sync/atomic"
)

var seq *uint32

func init() {
	seq = new(uint32)
	*seq = uint32(0)
}

func Controller(ctx *gin.Context) {
	reqCtx := ctx.Request.Context()
	resp, err := clientgrpc.SendGrpcRequest(reqCtx, "bob")
	if err != nil {
		log.Println(err)
		return
	}
	log.Println(resp)

	clientrocketmq.SendMessage(reqCtx)

	getHttp(reqCtx)

	clientkafka.AsyncSendKafka(reqCtx)

	ctx.Writer.WriteHeader(http.StatusOK)
	_, err = ctx.Writer.Write([]byte("Hello, " + ctx.Request.URL.Path))
	if err != nil {
		return
	}
}

func getHttp(ctx context.Context) {
	atomic.AddUint32(seq, 1)
	url := fmt.Sprintf("http://127.0.0.1:8086/methodB%d", *seq%5)
	res, err := otelhttp.Get(ctx, url)
	if err != nil {
		log.Println(err)
		return
	}
	err = res.Body.Close()
	if err != nil {
		log.Println(err)
		return
	}

}
