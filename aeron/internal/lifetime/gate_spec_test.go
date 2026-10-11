package lifetime

import (
	"sync"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// touchAfterAdmission models a caller's mapped interval. It exercises the real
// admission helper; the supplied touch runs only after successful admission.
func touchAfterAdmission(g *Gate, observed uint64, touch func()) error {
	if err := g.tryAcquireFrom(observed); err != nil {
		return err
	}
	defer g.Release()
	touch()
	return nil
}

var _ = Describe("atomic admission", func() {
	It("rejects zero capacity without publishing a gate", func() {
		g, err := NewGate(0)
		Expect(err).To(BeIdenticalTo(ErrInvalidLimits))
		Expect(g).To(BeNil())
	})

	It("admits two readers and rejects a third at capacity", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.Active()).To(Equal(uint32(2)))
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrReaderLimit))
		Expect(g.Active()).To(Equal(uint32(2)))
		g.Release()
		g.Release()
		Expect(g.Active()).To(BeZero())
	})

	It("admits a replacement after a balanced release", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.TryAcquire()).To(Succeed())
		g.Release()
		Expect(g.Active()).To(Equal(uint32(1)))
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.Active()).To(Equal(uint32(2)))
		g.Release()
		g.Release()
	})

	It("retires immediately while admitted readers remain counted until release", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.TryAcquire()).To(Succeed())
		g.Retire()
		Expect(g.IsRetired()).To(BeTrue())
		Expect(g.Active()).To(Equal(uint32(2)))
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrClosed))
		g.Release()
		Expect(g.Active()).To(Equal(uint32(1)))
		g.Release()
		Expect(g.Active()).To(BeZero())
		Expect(g.IsRetired()).To(BeTrue())
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrClosed))
	})

	It("keeps repeated retirement idempotent without losing active readers", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.TryAcquire()).To(Succeed())
		g.Retire()
		g.Retire()
		Expect(g.Active()).To(Equal(uint32(1)))
		Expect(g.IsRetired()).To(BeTrue())
		g.Release()
		g.Retire()
		Expect(g.Active()).To(BeZero())
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrClosed))
	})

	It("executes admitted mapped work and releases after its final touch", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		touches := 0
		err = touchAfterAdmission(g, g.state.Load(), func() {
			Expect(g.Active()).To(Equal(uint32(1)))
			g.Retire()
			Expect(g.Active()).To(Equal(uint32(1)))
			touches++
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(touches).To(Equal(1))
		Expect(g.Active()).To(BeZero())
		Expect(g.IsRetired()).To(BeTrue())
	})

	It("rejects retirement between the initial load and CAS without a mapped touch", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		observed := g.state.Load()
		g.Retire() // The caller is paused after its initial load.
		touches := 0
		err = touchAfterAdmission(g, observed, func() { touches++ })
		Expect(err).To(BeIdenticalTo(ErrClosed))
		Expect(touches).To(BeZero())
		Expect(g.Active()).To(BeZero())
	})

	It("returns Busy after independent contention instead of retrying admission", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		observed := g.state.Load()
		Expect(g.TryAcquire()).To(Succeed()) // Another reader wins the CAS.
		touches := 0
		err = touchAfterAdmission(g, observed, func() { touches++ })
		Expect(err).To(BeIdenticalTo(ErrBusy))
		Expect(touches).To(BeZero())
		Expect(g.Active()).To(Equal(uint32(1)))
		g.Release()
	})

	It("classifies a failed CAS at the newly reached reader bound without a mapped touch", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		observed := g.state.Load()
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.TryAcquire()).To(Succeed())
		touches := 0
		err = touchAfterAdmission(g, observed, func() { touches++ })
		Expect(err).To(BeIdenticalTo(ErrReaderLimit))
		Expect(touches).To(BeZero())
		Expect(g.Active()).To(Equal(uint32(2)))
		g.Release()
		g.Release()
	})

	It("rejects an already retired observation without a mapped touch", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		g.Retire()
		touches := 0
		err = touchAfterAdmission(g, g.state.Load(), func() { touches++ })
		Expect(err).To(BeIdenticalTo(ErrClosed))
		Expect(touches).To(BeZero())
	})

	It("rejects an already full observation without a mapped touch", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.TryAcquire()).To(Succeed())
		touches := 0
		err = touchAfterAdmission(g, g.state.Load(), func() { touches++ })
		Expect(err).To(BeIdenticalTo(ErrReaderLimit))
		Expect(touches).To(BeZero())
		g.Release()
		g.Release()
	})

	It("admits the maximum uint32 reader without carrying into reserved bits", func() {
		g, err := NewGate(^uint32(0))
		Expect(err).NotTo(HaveOccurred())
		g.state.Store(0x00000000fffffffe) // Controlled count avoids billions of calls.
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.Active()).To(Equal(uint32(0xffffffff)))
		Expect(g.state.Load()).To(Equal(uint64(0x00000000ffffffff)))
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrReaderLimit))
		Expect(g.state.Load()).To(Equal(uint64(0x00000000ffffffff)))
		g.Release()
		Expect(g.state.Load()).To(Equal(uint64(0x00000000fffffffe)))
		Expect(g.TryAcquire()).To(Succeed())
		Expect(g.state.Load()).To(Equal(uint64(0x00000000ffffffff)))
		g.Retire()
		Expect(g.state.Load()).To(Equal(uint64(0x80000000ffffffff)))
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrClosed))
		g.Release()
		Expect(g.state.Load()).To(Equal(uint64(0x80000000fffffffe)))
	})

	It("balances synchronized concurrent entries and releases across retirement", func() {
		const callers = 16
		g, err := NewGate(callers)
		Expect(err).NotTo(HaveOccurred())
		start := make(chan struct{})
		release := make(chan struct{})
		results := make(chan error, callers)
		var workers sync.WaitGroup
		workers.Add(callers)
		for i := 0; i < callers; i++ {
			go func() {
				defer workers.Done()
				<-start
				err := g.TryAcquire()
				results <- err
				if err == nil {
					<-release
					g.Release()
				}
			}()
		}
		var releaseOnce sync.Once
		finish := func() {
			releaseOnce.Do(func() { close(release) })
			workers.Wait()
		}
		defer finish()
		close(start)
		admitted := uint32(0)
		for i := 0; i < callers; i++ {
			err := <-results
			if err == nil {
				admitted++
			} else {
				Expect(err).To(BeIdenticalTo(ErrBusy))
			}
		}
		Expect(admitted).To(BeNumerically(">", 0))
		Expect(g.Active()).To(Equal(admitted))
		g.Retire()
		Expect(g.Active()).To(Equal(admitted))
		Expect(g.TryAcquire()).To(BeIdenticalTo(ErrClosed))
		finish()
		Expect(g.Active()).To(BeZero())
		Expect(g.IsRetired()).To(BeTrue())
	})

	It("allocates zero during changing successful acquire and release work", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		valid := true
		allocations := testing.AllocsPerRun(1000, func() {
			if g.TryAcquire() != nil || g.Active() != 1 {
				valid = false
			}
			g.Release()
			if g.Active() != 0 {
				valid = false
			}
		})
		Expect(valid).To(BeTrue())
		Expect(allocations).To(BeZero())
	})

	It("allocates zero during changing contended rejection work", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		valid := true
		allocations := testing.AllocsPerRun(1000, func() {
			observed := g.state.Load()
			if g.TryAcquire() != nil {
				valid = false
				return
			}
			if g.tryAcquireFrom(observed) != ErrBusy || g.Active() != 1 {
				valid = false
			}
			g.Release()
		})
		Expect(valid).To(BeTrue())
		Expect(allocations).To(BeZero())
	})

	It("allocates zero during changing limit rejection work", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		Expect(g.TryAcquire()).To(Succeed())
		valid := true
		allocations := testing.AllocsPerRun(1000, func() {
			if g.TryAcquire() != nil {
				valid = false
				return
			}
			if g.TryAcquire() != ErrReaderLimit || g.Active() != 2 {
				valid = false
			}
			g.Release()
		})
		g.Release()
		Expect(valid).To(BeTrue())
		Expect(allocations).To(BeZero())
	})

	It("allocates zero during retirement rejection while admitted counts change", func() {
		g, err := NewGate(2)
		Expect(err).NotTo(HaveOccurred())
		valid := true
		allocations := testing.AllocsPerRun(1000, func() {
			// Cold fixture reset is outside the measured admission operation's logic.
			g.state.Store(0)
			if g.TryAcquire() != nil {
				valid = false
				return
			}
			observed := g.state.Load()
			g.Retire()
			if g.tryAcquireFrom(observed) != ErrClosed || g.Active() != 1 {
				valid = false
			}
			g.Release()
			if g.TryAcquire() != ErrClosed || g.Active() != 0 {
				valid = false
			}
		})
		Expect(valid).To(BeTrue())
		Expect(allocations).To(BeZero())
	})
})
