// Package lifetime provides bounded reader admission for mapped-resource owners.
package lifetime

import "errors"

var (
	ErrBusy                = errors.New("lifetime admission busy")
	ErrClosed              = errors.New("lifetime admission closed")
	ErrReaderLimit         = errors.New("lifetime reader limit reached")
	ErrInvalidLimits       = errors.New("invalid lifetime limits")
	ErrCleanupPending      = errors.New("lifetime cleanup pending")
	ErrSnapshotUnavailable = errors.New("lifetime final snapshot unavailable")
	ErrResultSealed        = errors.New("lifetime result sealed")
	ErrResourceLimit       = errors.New("lifetime resource limit reached")
	ErrInvalidStage        = errors.New("invalid lifetime failure stage")
)
