//go:build !slim

package connectors

import (
	_ "github.com/tomiwa-a/mirror/internal/sink/clickhouse"
	_ "github.com/tomiwa-a/mirror/internal/sink/kafka"
	_ "github.com/tomiwa-a/mirror/internal/sink/sns"
	_ "github.com/tomiwa-a/mirror/internal/sink/sqs"
	_ "github.com/tomiwa-a/mirror/internal/source/mysql"
)
