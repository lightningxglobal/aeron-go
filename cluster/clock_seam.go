//go:build clockseam

package cluster

// seamNowMs replaces the wall clock so tests can choose whether a duty cycle
// is a slow tick. Built only with -tags clockseam.
var seamNowMs int64

func nowMs() int64 { return seamNowMs }
