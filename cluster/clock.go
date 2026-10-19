//go:build !clockseam

package cluster

import "time"

// nowMs is the agent's wall clock in milliseconds.
func nowMs() int64 { return time.Now().UnixMilli() }
