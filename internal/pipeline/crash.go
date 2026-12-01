//go:build !chaos

package pipeline

// crashPoint is a no-op outside chaos builds; see crash_chaos.go.
func crashPoint() {}
