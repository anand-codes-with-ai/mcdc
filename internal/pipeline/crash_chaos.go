//go:build chaos

package pipeline

import (
	"os"
	"strconv"
	"sync/atomic"
	"syscall"
)

// Chaos builds only (go build -tags chaos). With MCDC_CRASH_BEFORE_COMMIT=N
// the process kills itself with SIGKILL on its Nth transaction, after the
// records are produced and before the commit: the worst moment to die.
var (
	crashAt = func() int64 { n, _ := strconv.ParseInt(os.Getenv("MCDC_CRASH_BEFORE_COMMIT"), 10, 64); return n }()
	commits atomic.Int64
)

func crashPoint() {
	if crashAt > 0 && commits.Add(1) == crashAt {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
}
