package lifetime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unsafe"

	aeronatomic "github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/util/memmap"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// File.Close actually unmaps. Observer always runs before that native boundary.
// Fields are used by the spec thread only; worker map accesses are channel joined.
type draftNativeMap struct {
	file       *memmap.File
	buffer     *aeronatomic.Buffer
	closed     bool
	closeCalls int
}

func draftMap(name string) *draftNativeMap {
	directory, err := os.MkdirTemp("", "lifetime-mapping-")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(os.RemoveAll(directory)).To(Succeed()) })
	path := filepath.Join(directory, name)
	Expect(os.WriteFile(path, make([]byte, 4096), 0600)).To(Succeed())
	file, err := memmap.MapExisting(path, 0, 4096)
	Expect(err).NotTo(HaveOccurred())
	// Keep original pointer provenance; no uintptr round-trip or slice-header cast.
	buffer := new(aeronatomic.Buffer).Wrap(unsafe.Add(file.GetMemoryPtr(), 64), 4032)
	mapping := &draftNativeMap{file: file, buffer: buffer}
	DeferCleanup(func() {
		// Test fixture disposal after all worker joins; never an Owner retry.
		if !mapping.closed {
			Expect(mapping.file.Close()).To(Succeed())
			mapping.closed = true
		}
	})
	return mapping
}

func (mapping *draftNativeMap) cleanup(owner *Owner, stage Stage, beforeClose func()) func() error {
	return func() error {
		mapping.closeCalls++
		beforeClose()
		err := mapping.file.Close()
		if err == nil {
			mapping.closed = true
			// Never dereference this wrapper or GetMemoryPtr after successful Close.
			mapping.buffer = nil
		}
		if err != nil {
			if report := owner.RecordFailure(stage, err); report != nil {
				return errors.Join(err, report)
			}
		}
		return err
	}
}

// A blocked worker must be joined before deferred native fixture disposal,
// including assertion failure unwind. A deadlocked worker times out the suite;
// it must never authorize fixture unmap while it might still touch the map.
func draftWorker(run func(<-chan struct{})) (<-chan struct{}, func()) {
	resume := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(resume) }) }
	go func() {
		defer GinkgoRecover()
		defer close(done)
		run(resume)
	}()
	DeferCleanup(func() { release(); <-done })
	return done, release
}

// draftReceive fails deterministically when a recovered worker exits without
// sending its required handshake/result. A buffered value still wins after join.
func draftReceive[T any](values <-chan T, done <-chan struct{}) T {
	select {
	case value := <-values:
		return value
	case <-done:
		select {
		case value := <-values:
			return value
		default:
			Fail("worker completed without the required handshake or result")
			var zero T
			return zero
		}
	}
}

var _ = Describe("mapping ownership native intervals", func() {
	It("keeps both maps live through the admitted final CnC write", func() {
		// Break: term-only protection or child release before the final CnC write.
		cnc := draftMap("cnc.dat")
		term := draftMap("term.dat")
		parent := draftOwner(101, nil)
		child := draftOwner(102, parent)
		cnc.buffer.PutInt64Ordered(0, 5)
		term.buffer.PutInt64Ordered(0, 37)
		order := []string{}
		parentCleanup := cnc.cleanup(parent, CnCUnmap, func() {
			order = append(order, "cnc")
			Expect(cnc.buffer.GetInt64Volatile(0)).To(Equal(int64(42)))
		})
		childCleanup := term.cleanup(child, TermUnmap, func() {
			order = append(order, "term")
			Expect(cnc.buffer.GetInt64Volatile(0)).To(Equal(int64(42)))
			Expect(parent.TryAcquire()).To(MatchError(ErrClosed))
			Expect(child.Status().State).To(Equal(Draining))
			Expect(parent.Status().Children).To(Equal(uint32(1)))
			child.RequestClose()
		})
		// Retired-only cleanup: an open map remains admissible and untouched.
		draftPending(child, childCleanup)
		Expect(term.closeCalls).To(BeZero())
		read := make(chan int64, 1)
		finalWrite := make(chan int64, 1)
		done, release := draftWorker(func(resume <-chan struct{}) {
			Expect(parent.TryAcquire()).To(Succeed())
			defer parent.Release()
			Expect(child.TryAcquire()).To(Succeed())
			defer child.Release()
			value := term.buffer.GetInt64Volatile(0)
			read <- value
			<-resume
			cnc.buffer.PutInt64Ordered(0, 5+value)
			finalWrite <- cnc.buffer.GetInt64Volatile(0)
		})
		Expect(draftReceive(read, done)).To(Equal(int64(37)))
		child.RequestClose()
		parent.RequestClose()
		draftPending(child, childCleanup)
		draftPending(parent, parentCleanup)
		Expect(order).To(BeEmpty())
		Expect(child.Status().Readers).To(Equal(uint32(1)))
		Expect(parent.Status().Readers).To(Equal(uint32(1)))
		// Count actual mapped touches only after successful admission.
		touches := 0
		if err := parent.TryAcquire(); err == nil {
			defer parent.Release()
			touches++
			_ = cnc.buffer.GetInt64Volatile(0)
		} else {
			Expect(err).To(MatchError(ErrClosed))
		}
		if err := child.TryAcquire(); err == nil {
			defer child.Release()
			touches++
			_ = term.buffer.GetInt64Volatile(0)
		} else {
			Expect(err).To(MatchError(ErrClosed))
		}
		Expect(touches).To(BeZero())
		release()
		<-done
		Expect(draftReceive(finalWrite, done)).To(Equal(int64(42)))
		draftPending(parent, parentCleanup)
		draftComplete(child, childCleanup)
		Expect(parent.IsRetired()).To(BeTrue())
		Expect(parent.TryAcquire()).To(MatchError(ErrClosed))
		draftComplete(parent, parentCleanup)
		Expect(order).To(Equal([]string{"term", "cnc"}))
		Expect(term.closeCalls).To(Equal(1))
		Expect(cnc.closeCalls).To(Equal(1))
		child.RequestClose()
		parent.RequestClose()
		attempted, _ := child.TryCleanup(childCleanup)
		Expect(attempted).To(BeFalse())
		attempted, _ = parent.TryCleanup(parentCleanup)
		Expect(attempted).To(BeFalse())
		Expect(term.closeCalls).To(Equal(1))
		Expect(cnc.closeCalls).To(Equal(1))
	})

	It("blocks CnC unmap for a parent-only reader with no child reader", func() {
		// Break: parent cleanup consults only child ownership, not parent readers.
		cnc := draftMap("parent-only.dat")
		parent := draftOwner(103, nil)
		read := make(chan struct{})
		done, release := draftWorker(func(resume <-chan struct{}) {
			Expect(parent.TryAcquire()).To(Succeed())
			defer parent.Release()
			_ = cnc.buffer.GetInt64Volatile(0)
			close(read)
			<-resume
			cnc.buffer.PutInt64Ordered(0, 73)
		})
		draftReceive(read, done)
		parent.RequestClose()
		cleanup := cnc.cleanup(parent, CnCUnmap, func() { Expect(cnc.buffer.GetInt64Volatile(0)).To(Equal(int64(73))) })
		Expect(parent.Status().Children).To(BeZero())
		draftPending(parent, cleanup)
		Expect(cnc.closeCalls).To(BeZero())
		release()
		<-done
		draftComplete(parent, cleanup)
		Expect(cnc.closeCalls).To(Equal(1))
	})

	It("blocks term unmap for a child-only reader with zero CnC readers", func() {
		// Break: child cleanup relies on parent readers instead of its own gate.
		cnc := draftMap("child-only-cnc.dat")
		term := draftMap("child-only-term.dat")
		parent := draftOwner(104, nil)
		child := draftOwner(105, parent)
		read := make(chan struct{})
		done, release := draftWorker(func(resume <-chan struct{}) {
			Expect(child.TryAcquire()).To(Succeed())
			defer child.Release()
			_ = term.buffer.GetInt64Volatile(0)
			close(read)
			<-resume
			term.buffer.PutInt64Ordered(0, 89)
		})
		draftReceive(read, done)
		Expect(parent.Status().Readers).To(BeZero())
		child.RequestClose()
		parent.RequestClose()
		childCleanup := term.cleanup(child, TermUnmap, func() { Expect(term.buffer.GetInt64Volatile(0)).To(Equal(int64(89))) })
		parentCleanup := cnc.cleanup(parent, CnCUnmap, func() {})
		draftPending(child, childCleanup)
		draftPending(parent, parentCleanup)
		Expect(term.closeCalls).To(BeZero())
		Expect(cnc.closeCalls).To(BeZero())
		release()
		<-done
		draftComplete(child, childCleanup)
		draftComplete(parent, parentCleanup)
	})

	DescribeTable("retains live mapped memory after an unsuccessful wait",
		func(deadline bool, cause error) {
			// Break: waiter context expiration releases an admitted mapped borrow.
			mapping := draftMap("wait.dat")
			owner := draftOwner(106, nil)
			read := make(chan struct{})
			done, release := draftWorker(func(resume <-chan struct{}) {
				Expect(owner.TryAcquire()).To(Succeed())
				defer owner.Release()
				_ = mapping.buffer.GetInt64Volatile(0)
				close(read)
				<-resume
				mapping.buffer.PutInt64Ordered(0, 97)
			})
			draftReceive(read, done)
			owner.RequestClose()
			var ctx context.Context
			var cancel context.CancelFunc
			if deadline {
				ctx, cancel = context.WithDeadline(context.Background(), time.Unix(0, 0))
			} else {
				ctx, cancel = context.WithCancel(context.Background())
				cancel()
			}
			defer cancel()
			err := owner.WaitClosed(ctx)
			Expect(errors.Is(err, cause)).To(BeTrue())
			Expect(errors.Is(err, ErrCleanupPending)).To(BeTrue())
			cleanup := mapping.cleanup(owner, TermUnmap, func() { Expect(mapping.buffer.GetInt64Volatile(0)).To(Equal(int64(97))) })
			draftPending(owner, cleanup)
			Expect(mapping.closeCalls).To(BeZero())
			Expect(owner.Status().State).NotTo(Equal(Complete))
			release()
			<-done
			draftComplete(owner, cleanup)
			Expect(errors.Is(owner.Status().WaitErr, cause)).To(BeTrue())
		}, Entry("canceled", false, context.Canceled), Entry("deadline expired", true, context.DeadlineExceeded),
	)

	It("quarantines failed native cleanup and retains parent ownership", func() {
		// Break: failed attempt releases parent, permits retry, or stays mutable.
		cnc := draftMap("quarantine-cnc.dat")
		term := draftMap("quarantine-term.dat")
		otherMap := draftMap("unrelated.dat")
		parent := draftOwner(107, nil)
		child := draftOwner(108, parent)
		other := draftOwner(109, nil)
		child.RequestClose()
		parent.RequestClose()
		other.RequestClose()
		cause := errors.New("injected native unmap failure")
		attempts := 0
		// Injection deliberately leaves the real map live. Its single final fixture
		// disposal is outside Owner and runs only after all assertions/worker joins.
		failure := func() error { attempts++; return cause }
		attempted, err := child.TryCleanup(failure)
		Expect(attempted).To(BeTrue())
		Expect(errors.Is(err, cause)).To(BeTrue())
		Expect(child.Status().State).To(Equal(FailedRetainedMapping))
		Expect(parent.Status().Children).To(Equal(uint32(1)))
		Expect(term.closed).To(BeFalse())
		// No map read on a failed production cleanup path: injected failure owns
		// fixture disposal but makes no assertion about arbitrary native failure.
		parentCleanup := cnc.cleanup(parent, CnCUnmap, func() {})
		draftPending(parent, parentCleanup)
		Expect(cnc.closeCalls).To(BeZero())
		sealed := child.Status()
		Expect(sealed.WaitErr).To(BeNil())
		late := errors.New("late-quarantine-report-only")
		report := child.RecordFailure(TermUnmap, late)
		Expect(errors.Is(report, ErrResultSealed)).To(BeTrue())
		Expect(errors.Is(report, late)).To(BeTrue())
		Expect(child.RecordFailure(TermUnmap, nil)).To(MatchError(ErrResultSealed))
		Expect(child.Status()).To(Equal(sealed))
		Expect(errors.Is(child.Status().Err, late)).To(BeFalse())
		Expect(parent.Status().Children).To(Equal(uint32(1)))
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		expired, expireCancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
		defer expireCancel()
		for _, ctx := range []context.Context{canceled, expired} {
			waitErr := child.WaitClosed(ctx)
			Expect(errors.Is(waitErr, cause)).To(BeTrue())
			Expect(errors.Is(waitErr, context.Canceled)).To(BeFalse())
			Expect(errors.Is(waitErr, context.DeadlineExceeded)).To(BeFalse())
			Expect(errors.Is(waitErr, ErrCleanupPending)).To(BeFalse())
			Expect(child.Status()).To(Equal(sealed))
			Expect(child.Status().WaitErr).To(BeNil())
			Expect(parent.Status().Children).To(Equal(uint32(1)))
		}
		for i := 0; i < 3; i++ {
			child.RequestClose()
			attempted, err = child.TryCleanup(failure)
			Expect(attempted).To(BeFalse())
			Expect(errors.Is(err, cause)).To(BeTrue())
			Expect(errors.Is(child.WaitClosed(context.Background()), cause)).To(BeTrue())
			Expect(child.Status()).To(Equal(sealed))
			Expect(parent.Status().Children).To(Equal(uint32(1)))
		}
		Expect(attempts).To(Equal(1))
		draftComplete(other, otherMap.cleanup(other, TermUnmap, func() {}))
		Expect(otherMap.closeCalls).To(Equal(1))
		Expect(parent.Status().State).NotTo(Equal(Complete))
	})

	It("releases mapped admission when the user body panics", func() {
		// Break: gate release is not deferred through a user panic.
		mapping := draftMap("panic.dat")
		owner := draftOwner(110, nil)
		func() {
			defer func() { Expect(recover()).To(Equal("user-body-panic")) }()
			Expect(owner.TryAcquire()).To(Succeed())
			defer owner.Release()
			mapping.buffer.PutInt64Ordered(0, 101)
			owner.RequestClose()
			panic("user-body-panic")
		}()
		Expect(owner.Status().Readers).To(BeZero())
		draftComplete(owner, mapping.cleanup(owner, TermUnmap, func() { Expect(mapping.buffer.GetInt64Volatile(0)).To(Equal(int64(101))) }))
	})
})
