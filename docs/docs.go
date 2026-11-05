// Package docs 内嵌 OpenAPI 文档，供 server 运行时通过 /openapi.yaml 提供。
package docs

import _ "embed"

// OpenAPI 是 OpenAPI 3.0 规范 YAML 原文（见 openapi.yaml）。
//
//go:embed openapi.yaml
var OpenAPI string
