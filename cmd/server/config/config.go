package config

import "flag"

var ServiceName string

func init() {
	flag.StringVar(&ServiceName, "service_name", "", "服务名称")
	flag.Parse()
	if ServiceName == "" {
		ServiceName = "otel-go-server"
	}
}
