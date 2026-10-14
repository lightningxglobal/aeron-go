package lifetime

import (
	"context"
	"errors"
	"math"
	"sync"
)

// Stage orders the bounded first causes of lifecycle failures.
type Stage uint8

const (
	Construction Stage = iota
	DriverRelease
	Snapshot
	ConductorStop
	TermUnmap
	CnCUnmap
)

// State separates retired admission from actual native cleanup completion.
type State uint8

const (
	Open State = iota
	Retiring
	Draining
	FailedRetainedMapping
	Complete
)

// Status is a copied observation; Err and WaitErr refer to immutable aggregates.
type Status struct {
	State    State
	Readers  uint32
	Children uint32
	Err      error
	WaitErr  error
}

// Owner retains a mapping until its readers and successfully cleaned children
// release ownership. It must not be copied after construction.
type Owner struct {
	id         uint64
	gate       *Gate
	parent     *Owner
	closed     chan struct{}
	mu         sync.Mutex
	children   uint32
	state      State
	claimed    bool
	sealed     bool
	causes     [CnCUnmap + 1]error
	cleanupErr error
	err        error
	waitErr    error
	result     error
}

// NewOwner requires an explicit nonzero ID and reader bound. ID uniqueness is
// enforced by the containing registry. Parent retention precedes child setup.
func NewOwner(id uint64, maxReaders uint32, parent *Owner) (*Owner, error) {
	if id == 0 || maxReaders == 0 {
		return nil, ErrInvalidLimits
	}
	if parent != nil {
		if err := parent.RetainChild(); err != nil {
			return nil, err
		}
	}
	return &Owner{id: id, gate: &Gate{maxReaders: maxReaders}, parent: parent,
		closed: make(chan struct{})}, nil
}

// TryAcquire protects only this owner's mapping, with one Gate CAS attempt.
func (o *Owner) TryAcquire() error { return o.gate.TryAcquire() }

// Release requires a matching successful TryAcquire. It never performs cleanup.
func (o *Owner) Release() { o.gate.Release() }

// RequestClose shares a short cold boundary with retained-child construction.
// It never joins readers or invokes cleanup callbacks.
func (o *Owner) RequestClose() {
	o.mu.Lock()
	o.requestCloseLocked()
	o.mu.Unlock()
}

func (o *Owner) requestCloseLocked() {
	o.gate.Retire()
	if o.state == Open {
		o.state = Retiring
	}
}

func (o *Owner) IsRetired() bool { return o.gate.IsRetired() }

// RetainChild is cold ownership, separate from public reader admission.
func (o *Owner) RetainChild() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.gate.IsRetired() {
		return ErrClosed
	}
	if o.children == math.MaxUint32 {
		return ErrResourceLimit
	}
	o.children++
	return nil
}

// ReleaseChild requires one matching retained reference. A failed native cleanup
// must keep its reference; merely attempting cleanup cannot release it.
func (o *Owner) ReleaseChild() {
	o.mu.Lock()
	o.children--
	o.mu.Unlock()
}

// TryCleanup claims at most one native attempt. The cold registry calls this
// after satisfying parent ordering and supplies its captured cleanup function.
// Cleanup must be nonnil; no owner lock spans the callback.
func (o *Owner) TryCleanup(cleanup func() error) (bool, error) {
	o.mu.Lock()
	if o.sealed {
		err := o.err
		o.mu.Unlock()
		return false, err
	}
	if !o.gate.IsRetired() || o.gate.Active() != 0 || o.children != 0 || o.claimed {
		o.mu.Unlock()
		return false, ErrCleanupPending
	}
	o.claimed = true
	o.state = Draining
	o.mu.Unlock()

	cleanupErr := cleanup()

	o.mu.Lock()
	// A map-specific callback can already have recorded the same named cause.
	// Unnamed failures occupy one trailing slot, never an invented map stage.
	if cleanupErr != nil && !errors.Is(o.err, cleanupErr) {
		o.cleanupErr = cleanupErr
		o.aggregateLocked()
	}
	o.result = o.err
	if o.waitErr != nil {
		if o.err == nil {
			o.result = o.waitErr
		} else {
			o.result = errors.Join(o.err, o.waitErr)
		}
	}
	o.sealed = true
	if cleanupErr == nil {
		o.state = Complete
	} else {
		o.state = FailedRetainedMapping
	}
	err := o.err
	close(o.closed)
	o.mu.Unlock()

	// Publication and successful native cleanup precede parent ref disposal.
	if cleanupErr == nil && o.parent != nil {
		o.parent.ReleaseChild()
	}
	return true, err
}

// RecordFailure preserves one cause per stage. Late reports are returned to the
// caller and cannot mutate a sealed result, including a registry's old handle.
func (o *Owner) RecordFailure(stage Stage, cause error) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sealed {
		if cause == nil {
			return ErrResultSealed
		}
		return errors.Join(ErrResultSealed, cause)
	}
	if stage > CnCUnmap {
		if cause == nil {
			return ErrInvalidStage
		}
		return errors.Join(ErrInvalidStage, cause)
	}
	if cause != nil && o.causes[stage] == nil {
		o.causes[stage] = cause
		o.aggregateLocked()
	}
	return nil
}

func (o *Owner) aggregateLocked() {
	var causes [CnCUnmap + 2]error
	copy(causes[:], o.causes[:])
	causes[CnCUnmap+1] = o.cleanupErr
	o.err = errors.Join(causes[:]...)
}

// Status only copies published error fields; it does not construct aggregates.
func (o *Owner) Status() Status {
	o.mu.Lock()
	status := Status{State: o.state, Readers: o.gate.Active(), Children: o.children,
		Err: o.err, WaitErr: o.waitErr}
	o.mu.Unlock()
	return status
}

// WaitClosed uses one construction-allocated channel and no per-waiter worker.
// A nonnil context is required. Cancellation ends this wait, never ownership.
func (o *Owner) WaitClosed(ctx context.Context) error {
	select {
	case <-o.closed:
		return o.finishWait(nil)
	case <-ctx.Done():
		return o.finishWait(ctx.Err())
	}
}

// finishWait linearizes a context observation against sealing. A sealed result
// wins even if context selection happened first; later observations stay local.
func (o *Owner) finishWait(cause error) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sealed {
		return o.result
	}
	if o.waitErr == nil {
		o.waitErr = cause
	}
	return errors.Join(o.err, ErrCleanupPending, cause)
}
