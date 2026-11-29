// Package failpoint lets the crash harness kill the process at a named point.
// It is inert unless MIRROR_FAILPOINT is set.
package failpoint

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
)

const (
	BeforePublish  = "before-publish"
	AfterPublish   = "after-publish"
	AfterDLQ       = "after-dlq"
	MidTransaction = "mid-transaction"
)

var (
	point  string
	target int64
	hits   atomic.Int64
)

// MIRROR_FAILPOINT is "name" or "name:n": die with SIGKILL on the nth hit.
func init() {
	spec := os.Getenv("MIRROR_FAILPOINT")
	if spec == "" {
		return
	}
	name, count, found := strings.Cut(spec, ":")
	point, target = name, 1
	if found {
		if n, err := strconv.ParseInt(count, 10, 64); err == nil && n > 0 {
			target = n
		}
	}
}

func Hit(name string) {
	if point == "" || name != point {
		return
	}
	if hits.Add(1) == target {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
}
