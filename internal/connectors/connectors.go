// Package connectors lists every sink compiled into the binary. Adding a
// connector is one package plus one import line here; nothing else changes.
package connectors

import (
	_ "github.com/tomiwa-a/mirror/internal/sink/nats"
	_ "github.com/tomiwa-a/mirror/internal/sink/webhook"
)
