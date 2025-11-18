package server_es

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/olivere/elastic/v7"
	"log"
)

const (
	otelTraceIndex         = "otel_trace"
	esServerAddress string = "http://localhost:9200"
)

type TraceDoc struct {
	TraceID       string `json:"trace_id"`
	ServiceName   string `json:"service_name"`
	OperationName string `json:"operation_name"`
	StartTime     int64  `json:"start_time"` // 格式：2024-01-01T12:00:00Z
	DurationMs    int    `json:"duration_ms"`
	Error         bool   `json:"error"`
}

var esClient *elastic.Client

func Bootstrap() error {
	var err error
	esClient, err = elastic.NewClient(
		elastic.SetURL(esServerAddress),
		elastic.SetSniff(false),
		elastic.SetTraceLog(log.New(log.Writer(), "[ES] ", log.LstdFlags)),
	)
	if err != nil {
		log.Println(fmt.Errorf("创建 ES 客户端失败：%w", err))
		return err
	}

	_, _, err1 := esClient.Ping(esServerAddress).Do(context.Background())
	if err1 != nil {
		log.Println(fmt.Errorf("创建 ES 客户端失败：%w", err))
		return err1
	}

	fmt.Println("ES 客户端连接成功！")
	if err = createIndex(); err != nil {
		return err
	}
	return nil
}

func createIndex() error {
	ctx := context.Background()
	exists, err := esClient.IndexExists(otelTraceIndex).Do(ctx)
	if err != nil {
		return err
	}
	if exists {
		fmt.Printf("索引 %s 已存在，跳过创建\n", otelTraceIndex)
		return nil
	}

	// 定义 Mapping（字段类型映射）
	mapping := `{
		"mappings": {
			"properties": {
				"trace_id": { "type": "keyword" },          // 关键字类型（精确匹配，如 TraceID）
				"service_name": { "type": "keyword" },      // 服务名（精确匹配）
				"operation_name": { "type": "keyword" },    // 操作名（精确匹配）
				"start_time": { "type": "date" },           // 时间类型（支持范围查询）
				"duration_ms": { "type": "integer" },       // 耗时（整数）
				"error": { "type": "boolean" }             // 是否错误（布尔）
			}
		}
	}`

	resp, err := esClient.CreateIndex(otelTraceIndex).BodyString(mapping).Do(ctx)
	if err != nil {
		return fmt.Errorf("创建索引失败：%w", err)
	}
	if resp.Acknowledged {
		fmt.Printf("索引 %s 创建成功\n", otelTraceIndex)
	}
	return nil
}

func deleteIndex() error {
	ctx := context.Background()
	exists, err := esClient.IndexExists(otelTraceIndex).Do(ctx)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	resp, err := esClient.DeleteIndex(otelTraceIndex).Do(context.Background())
	if err != nil {
		return fmt.Errorf("删除索引失败：%w", err)
	}
	if resp.Acknowledged {
		fmt.Printf("索引 %s 删除成功\n", otelTraceIndex)
	}
	return nil
}

func IndexDoc(doc *TraceDoc) error {
	ctx := context.Background()
	resp, err := esClient.Index().Index(otelTraceIndex).BodyJson(doc).Do(ctx)
	if err != nil {
		return fmt.Errorf("新增文档失败：%w", err)
	}
	fmt.Printf("文档新增成功：_id=%s, index=%s\n", resp.Id, resp.Index)
	return nil
}

func GetDoc(docID string) (*TraceDoc, error) {
	ctx := context.Background()
	resp, err := esClient.Get().Index(otelTraceIndex).Id(docID).Do(ctx)
	if err != nil {
		return nil, fmt.Errorf("查询文档失败：%w", err)
	}
	if !resp.Found {
		return nil, fmt.Errorf("文档 _id=%s 不存在", docID)
	}
	var document TraceDoc
	err = json.Unmarshal(resp.Source, &document)
	if err != nil {
		return nil, fmt.Errorf("反序列化文档失败：%w", err)
	}
	return &document, nil
}

func Close() {
	if esClient != nil {
		esClient.Stop()
	}
}
