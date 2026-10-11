// Package lifetime provides bounded reader admission for mapped-resource owners.
package lifetime

import "errors"

var (
	ErrBusy          = errors.New("lifetime admission busy")
	ErrClosed        = errors.New("lifetime admission closed")
	ErrReaderLimit   = errors.New("lifetime reader limit reached")
	ErrInvalidLimits = errors.New("invalid lifetime limits")
)
