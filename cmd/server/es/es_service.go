package server_es

import (
	"context"
	"github.com/hashicorp/go-uuid"
	"github.com/olivere/elastic/v7"
	"go-agent-demo/cmd/server/config"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"log"
	"reflect"
	"strings"
	"time"
	"unsafe"
)

const (
	UrlFieldNotInit   = -1
	UrlFieldNotExists = 0
	UrlFieldExists    = 1
)

var urlsFieldExist = UrlFieldNotInit

func DoEsService(ctx context.Context) {
	traceId, err := uuid.GenerateUUID()
	if err != nil {
		log.Println(err)
		return
	}
	traceDoc := TraceDoc{
		TraceID:       traceId,
		ServiceName:   config.ServiceName,
		OperationName: "DoEsService",
		StartTime:     time.Now().Unix(),
		DurationMs:    100,
		Error:         false,
	}

	tracer := otel.Tracer("demo-custom-es-service")
	_, span := tracer.Start(ctx, "Es.IndexDoc", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("db.system", "elasticsearch"),
			attribute.String("es.index", otelTraceIndex),
		),
	)
	defer span.End()

	checkEsClientElem(esClient)

	urls := getUrls(esClient)
	if urls != nil {
		span.SetAttributes(attribute.String("server.address", strings.Join(urls, ",")))
	}

	err = IndexDoc(&traceDoc)
	if err != nil {
		log.Println(err)
		span.RecordError(err, trace.WithStackTrace(true))
		span.SetStatus(codes.Error, "操作es失败")
		return
	}
	span.SetStatus(codes.Ok, "操作es失败")
}

func checkEsClientElem(c *elastic.Client) {
	if urlsFieldExist == UrlFieldNotInit {
		val := reflect.ValueOf(c).Elem()
		urlsField := val.FieldByName("urls")
		if urlsField.IsValid() {
			urlsFieldExist = UrlFieldExists
		} else {
			urlsFieldExist = UrlFieldNotExists
		}
	}
}

func getUrls(c *elastic.Client) []string {
	if urlsFieldExist == UrlFieldNotExists {
		return nil
	}
	val := reflect.ValueOf(c).Elem()
	urlsField := val.FieldByName("urls")
	fieldAddr := urlsField.UnsafeAddr()
	urlsPtr := (*[]string)(unsafe.Pointer(fieldAddr))
	if urlsPtr == nil {
		return nil
	}
	return *urlsPtr
}
