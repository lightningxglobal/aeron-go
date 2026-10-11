package lifetime

import "sync/atomic"

const retiredBit uint64 = 1 << 63

// Gate bounds active readers and rejects admission after retirement.
// It must not be copied after first use.
type Gate struct {
	state      atomic.Uint64
	maxReaders uint32
}

func NewGate(maxReaders uint32) (*Gate, error) {
	if maxReaders == 0 {
		return nil, ErrInvalidLimits
	}
	return &Gate{maxReaders: maxReaders}, nil
}

func (g *Gate) TryAcquire() error {
	return g.tryAcquireFrom(g.state.Load())
}

func (g *Gate) tryAcquireFrom(observed uint64) error {
	if observed&retiredBit != 0 {
		return ErrClosed
	}
	if uint32(observed) >= g.maxReaders {
		return ErrReaderLimit
	}
	if g.state.CompareAndSwap(observed, observed+1) {
		return nil
	}

	// A fresh observation classifies failure; it never admits another reader.
	current := g.state.Load()
	if current&retiredBit != 0 {
		return ErrClosed
	}
	if uint32(current) >= g.maxReaders {
		return ErrReaderLimit
	}
	return ErrBusy
}

// Release requires a matching successful admission and a nonzero active count.
func (g *Gate) Release() {
	g.state.Add(^uint64(0))
}

func (g *Gate) Retire() {
	g.state.Or(retiredBit)
}

func (g *Gate) IsRetired() bool {
	return g.state.Load()&retiredBit != 0
}

func (g *Gate) Active() uint32 {
	return uint32(g.state.Load())
}
