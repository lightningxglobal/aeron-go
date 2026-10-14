package lifetime

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func draftOwner(id uint64, parent *Owner) *Owner {
	owner, err := NewOwner(id, 4, parent)
	Expect(err).NotTo(HaveOccurred())
	return owner
}

func draftPending(owner *Owner, cleanup func() error) {
	attempted, err := owner.TryCleanup(cleanup)
	Expect(attempted).To(BeFalse())
	Expect(errors.Is(err, ErrCleanupPending)).To(BeTrue())
}

func draftComplete(owner *Owner, cleanup func() error) {
	attempted, err := owner.TryCleanup(cleanup)
	Expect(attempted).To(BeTrue())
	Expect(err).NotTo(HaveOccurred())
	Expect(owner.Status().State).To(Equal(Complete))
}

var _ = Describe("mapping ownership results", func() {
	DescribeTable("rejects invalid construction before retaining parent ownership",
		func(id uint64, capacity uint32) {
			// Break: invalid child construction consumes a retained parent reference.
			parent := draftOwner(20, nil)
			child, err := NewOwner(id, capacity, parent)
			Expect(child).To(BeNil())
			Expect(err).To(MatchError(ErrInvalidLimits))
			Expect(parent.Status().Children).To(BeZero())
			Expect(parent.TryAcquire()).To(Succeed())
			parent.Release()
		},
		Entry("zero identity", uint64(0), uint32(4)),
		Entry("zero reader capacity", uint64(21), uint32(0)),
		Entry("both zero", uint64(0), uint32(0)),
	)

	It("rejects invalid stages without retaining an out-of-range cause", func() {
		// Break: invalid Stage indexes bounded storage or mutates the result.
		owner := draftOwner(22, nil)
		cause := errors.New("invalid-stage-report-only")
		before := owner.Status()
		for _, stage := range []Stage{Stage(6), Stage(255)} {
			report := owner.RecordFailure(stage, cause)
			Expect(errors.Is(report, ErrInvalidStage)).To(BeTrue())
			Expect(errors.Is(report, cause)).To(BeTrue())
			Expect(owner.RecordFailure(stage, nil)).To(MatchError(ErrInvalidStage))
			Expect(owner.Status()).To(Equal(before))
		}
		owner.RequestClose()
		draftComplete(owner, func() error { return nil })
		Expect(owner.Status().Err).To(BeNil())
	})

	It("rejects retained-child overflow without wrapping the cold count", func() {
		// Break: RetainChild wraps uint32, permitting cleanup of retained mappings.
		owner := draftOwner(23, nil)
		owner.mu.Lock()
		owner.children = math.MaxUint32
		owner.mu.Unlock()
		Expect(owner.RetainChild()).To(MatchError(ErrResourceLimit))
		Expect(owner.Status().Children).To(Equal(uint32(math.MaxUint32)))
		owner.ReleaseChild()
		Expect(owner.Status().Children).To(Equal(uint32(math.MaxUint32 - 1)))
	})

	It("rejects construction when retirement wins the retained-reference boundary", func() {
		// Break: NewOwner retains outside the same cold retirement boundary.
		// requestCloseLocked is the same private worker called by RequestClose.
		parent := draftOwner(24, nil)
		started := make(chan struct{})
		type constructionResult struct {
			child *Owner
			err   error
		}
		result := make(chan constructionResult, 1)
		parent.mu.Lock()
		locked := true
		done, release := draftWorker(func(resume <-chan struct{}) {
			close(started)
			child, err := NewOwner(25, 4, parent)
			result <- constructionResult{child, err}
		})
		DeferCleanup(func() {
			if locked {
				parent.mu.Unlock()
			}
		})
		draftReceive(started, done)
		parent.requestCloseLocked()
		parent.mu.Unlock()
		locked = false
		release()
		<-done
		observed := draftReceive(result, done)
		Expect(observed.child).To(BeNil())
		Expect(observed.err).To(MatchError(ErrClosed))
		Expect(parent.Status().Children).To(BeZero())
		Expect(parent.TryAcquire()).To(MatchError(ErrClosed))
		draftComplete(parent, func() error { return nil })
	})

	It("preserves exactly one child reference when construction wins retirement", func() {
		// Break: retirement invalidates or duplicates an already retained child.
		parent := draftOwner(26, nil)
		child := draftOwner(27, parent)
		Expect(parent.Status().Children).To(Equal(uint32(1)))
		parent.RequestClose()
		Expect(parent.TryAcquire()).To(MatchError(ErrClosed))
		rejected, err := NewOwner(28, 4, parent)
		Expect(rejected).To(BeNil())
		Expect(err).To(MatchError(ErrClosed))
		Expect(parent.Status().Children).To(Equal(uint32(1)))
		draftPending(parent, func() error { return nil })
		child.RequestClose()
		draftComplete(child, func() error { return nil })
		Expect(parent.Status().Children).To(BeZero())
		draftComplete(parent, func() error { return nil })
	})

	It("orders an unnamed cleanup failure after bounded explicit stage causes", func() {
		// Break: generic failure is dropped or assigned an invented map stage.
		owner := draftOwner(29, nil)
		stageCause := errors.New("explicit-stage-first")
		cleanupCause := errors.New("generic-cleanup-last")
		Expect(owner.RecordFailure(CnCUnmap, stageCause)).To(Succeed())
		owner.RequestClose()
		attempted, err := owner.TryCleanup(func() error { return cleanupCause })
		Expect(attempted).To(BeTrue())
		Expect(owner.Status().State).To(Equal(FailedRetainedMapping))
		Expect(errors.Is(err, stageCause)).To(BeTrue())
		Expect(errors.Is(err, cleanupCause)).To(BeTrue())
		Expect(strings.Index(err.Error(), stageCause.Error())).To(BeNumerically("<", strings.Index(err.Error(), cleanupCause.Error())))
		Expect(owner.Status().Err).To(Equal(err))
		Expect(owner.WaitClosed(context.Background())).To(Equal(err))
	})

	It("uses the configured reader bound independently for each owner", func() {
		// Break: Owner ignores its configured Gate or implicitly acquires parent.
		parent := draftOwner(30, nil)
		child, err := NewOwner(31, 1, parent)
		Expect(err).NotTo(HaveOccurred())
		Expect(child.TryAcquire()).To(Succeed())
		Expect(child.TryAcquire()).To(MatchError(ErrReaderLimit))
		Expect(child.Status().Readers).To(Equal(uint32(1)))
		Expect(parent.Status().Readers).To(BeZero())
		child.Release()
		Expect(child.TryAcquire()).To(Succeed())
		child.Release()
		child.RequestClose()
		draftComplete(child, func() error { return nil })
	})

	It("seals stage errors and historical wait errors into distinct stable results", func() {
		// Break: WaitClosed drops stages or TryCleanup includes observer cancellation.
		owner := draftOwner(32, nil)
		stageCause := errors.New("construction-stage")
		Expect(owner.RecordFailure(Construction, stageCause)).To(Succeed())
		owner.RequestClose()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		pending := owner.WaitClosed(ctx)
		Expect(errors.Is(pending, context.Canceled)).To(BeTrue())
		Expect(errors.Is(pending, ErrCleanupPending)).To(BeTrue())
		attempted, cleanupErr := owner.TryCleanup(func() error { return nil })
		Expect(attempted).To(BeTrue())
		Expect(errors.Is(cleanupErr, stageCause)).To(BeTrue())
		Expect(errors.Is(cleanupErr, context.Canceled)).To(BeFalse())
		sealed := owner.Status()
		Expect(sealed.State).To(Equal(Complete))
		Expect(sealed.Err).To(Equal(cleanupErr))
		Expect(sealed.WaitErr).To(MatchError(context.Canceled))
		waitErr := owner.WaitClosed(context.Background())
		Expect(errors.Is(waitErr, stageCause)).To(BeTrue())
		Expect(errors.Is(waitErr, context.Canceled)).To(BeTrue())
		Expect(errors.Is(waitErr, ErrCleanupPending)).To(BeFalse())
		expired, stop := context.WithDeadline(context.Background(), time.Unix(0, 0))
		defer stop()
		Expect(owner.WaitClosed(expired)).To(Equal(waitErr))
		Expect(owner.Status()).To(Equal(sealed))
	})

	It("does not claim cleanup on an open owner", func() {
		// Break: cleanup claims without testing retirement.
		owner := draftOwner(1, nil)
		calls := 0
		cleanup := func() error { calls++; return nil }
		draftPending(owner, cleanup)
		Expect(calls).To(BeZero())
		Expect(owner.Status().State).To(Equal(Open))
		Expect(owner.TryAcquire()).To(Succeed())
		owner.Release()
		owner.RequestClose()
		draftComplete(owner, cleanup)
		Expect(calls).To(Equal(1))
	})

	It("keeps retained children separate from admitted readers", func() {
		// Break: releasing a reader accidentally releases child ownership.
		parent := draftOwner(2, nil)
		child := draftOwner(3, parent)
		Expect(parent.Status().Children).To(Equal(uint32(1)))
		Expect(child.TryAcquire()).To(Succeed())
		Expect(parent.Status().Readers).To(BeZero())
		child.Release()
		parent.RequestClose()
		Expect(parent.TryAcquire()).To(MatchError(ErrClosed))
		Expect(parent.RetainChild()).To(MatchError(ErrClosed))
		calls := 0
		cleanup := func() error { calls++; return nil }
		draftPending(parent, cleanup)
		child.RequestClose()
		draftComplete(child, func() error { return nil })
		// Successful child sealing releases only NewOwner's own parent ref.
		Expect(parent.Status().Children).To(BeZero())
		draftComplete(parent, cleanup)
		Expect(calls).To(Equal(1))
	})

	It("allows cold callback queries without lock recursion", func() {
		// Break: TryCleanup holds the owner boundary across application cleanup.
		owner := draftOwner(4, nil)
		owner.RequestClose()
		draftComplete(owner, func() error {
			Expect(owner.Status().State).To(Equal(Draining))
			owner.RequestClose()
			return nil
		})
	})

	It("claims exactly one attempt before executing a paused cleanup callback", func() {
		// Break: attempt claim is stored after callback or a lock spans callback.
		owner := draftOwner(11, nil)
		owner.RequestClose()
		entered := make(chan struct{})
		completed := make(chan error, 1)
		done, release := draftWorker(func(resume <-chan struct{}) {
			attempted, err := owner.TryCleanup(func() error {
				close(entered)
				<-resume
				return nil
			})
			Expect(attempted).To(BeTrue())
			completed <- err
		})
		draftReceive(entered, done)
		calls := 0
		second := func() error { calls++; return nil }
		draftPending(owner, second)
		Expect(calls).To(BeZero())
		Expect(owner.Status().State).NotTo(Equal(Complete))
		owner.RequestClose()
		release()
		<-done
		Expect(draftReceive(completed, done)).To(Succeed())
		Expect(owner.Status().State).To(Equal(Complete))
	})

	It("separately releases a temporary construction reference", func() {
		// Break: successful child cleanup drops every retained parent reference.
		parent := draftOwner(12, nil)
		Expect(parent.RetainChild()).To(Succeed())
		child := draftOwner(13, parent)
		Expect(parent.Status().Children).To(Equal(uint32(2)))
		parent.RequestClose()
		child.RequestClose()
		draftComplete(child, func() error { return nil })
		Expect(parent.Status().Children).To(Equal(uint32(1)))
		calls := 0
		cleanup := func() error { calls++; return nil }
		draftPending(parent, cleanup)
		parent.ReleaseChild()
		draftComplete(parent, cleanup)
		Expect(calls).To(Equal(1))
	})

	DescribeTable("keeps the first unsuccessful wait separately from physical success",
		func(makeContext func() (context.Context, context.CancelFunc), cause error) {
			// Break: a context failure marks Complete or is erased during sealing.
			owner := draftOwner(5, nil)
			Expect(owner.TryAcquire()).To(Succeed())
			owner.RequestClose()
			ctx, cancel := makeContext()
			defer cancel()
			err := owner.WaitClosed(ctx)
			Expect(errors.Is(err, cause)).To(BeTrue())
			Expect(errors.Is(err, ErrCleanupPending)).To(BeTrue())
			Expect(owner.Status().State).NotTo(Equal(Complete))
			Expect(errors.Is(owner.Status().WaitErr, cause)).To(BeTrue())
			Expect(owner.Status().Err).To(BeNil())
			owner.Release()
			draftComplete(owner, func() error { return nil })
			Expect(errors.Is(owner.Status().WaitErr, cause)).To(BeTrue())
			// Sealed waits include the first historical unsuccessful wait.
			first := owner.WaitClosed(context.Background())
			Expect(errors.Is(first, cause)).To(BeTrue())
			Expect(errors.Is(first, ErrCleanupPending)).To(BeFalse())
			Expect(owner.WaitClosed(context.Background())).To(Equal(first))
		},
		Entry("cancellation", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}, context.Canceled),
		Entry("expired deadline", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Unix(0, 0))
		}, context.DeadlineExceeded),
	)

	It("preserves the first wait observation without confusing stage failure", func() {
		// Break: later canceled observers overwrite the first expired deadline.
		owner := draftOwner(6, nil)
		owner.RequestClose()
		expired, expireCancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
		defer expireCancel()
		Expect(errors.Is(owner.WaitClosed(expired), context.DeadlineExceeded)).To(BeTrue())
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		Expect(errors.Is(owner.WaitClosed(canceled), context.Canceled)).To(BeTrue())
		Expect(errors.Is(owner.Status().WaitErr, context.DeadlineExceeded)).To(BeTrue())
		Expect(errors.Is(owner.Status().WaitErr, context.Canceled)).To(BeFalse())
		draftComplete(owner, func() error { return nil })
	})

	It("seals a bounded first-cause aggregate in explicit stage order", func() {
		// Break: map iteration order, overwrite, or append-all history aggregation.
		owner := draftOwner(7, nil)
		stages := []Stage{Construction, DriverRelease, Snapshot, ConductorStop, TermUnmap, CnCUnmap}
		causes := []error{errors.New("construction-first"), errors.New("driver-first"),
			errors.New("snapshot-first"), errors.New("conductor-first"),
			errors.New("term-first"), errors.New("cnc-first")}
		duplicate := errors.New("duplicate-must-not-be-retained")
		Expect(owner.RecordFailure(Construction, nil)).To(Succeed())
		for i := len(stages) - 1; i >= 0; i-- {
			Expect(owner.RecordFailure(stages[i], causes[i])).To(Succeed())
			Expect(owner.RecordFailure(stages[i], duplicate)).To(Succeed())
		}
		owner.RequestClose()
		attempted, err := owner.TryCleanup(func() error { return nil })
		Expect(attempted).To(BeTrue())
		// Physical success remains Complete despite earlier recorded errors.
		Expect(owner.Status().State).To(Equal(Complete))
		sealed := owner.Status().Err
		Expect(errors.Is(sealed, duplicate)).To(BeFalse())
		previous := -1
		for _, cause := range causes {
			Expect(errors.Is(sealed, cause)).To(BeTrue())
			index := strings.Index(sealed.Error(), cause.Error())
			Expect(index).To(BeNumerically(">", previous))
			previous = index
		}
		Expect(err).To(Equal(sealed))
		Expect(owner.WaitClosed(context.Background())).To(Equal(sealed))
		before := owner.Status()
		late := errors.New("late-report-only")
		report := owner.RecordFailure(Snapshot, late)
		Expect(errors.Is(report, ErrResultSealed)).To(BeTrue())
		Expect(errors.Is(report, late)).To(BeTrue())
		Expect(owner.RecordFailure(Snapshot, nil)).To(MatchError(ErrResultSealed))
		Expect(owner.Status()).To(Equal(before))
		Expect(errors.Is(owner.Status().Err, late)).To(BeFalse())
	})

	It("does not infer a valid snapshot from successful native cleanup", func() {
		// Break: successful unmap clears absence of a proved final binding.
		owner := draftOwner(8, nil)
		Expect(owner.RecordFailure(Snapshot, ErrSnapshotUnavailable)).To(Succeed())
		owner.RequestClose()
		attempted, _ := owner.TryCleanup(func() error { return nil })
		Expect(attempted).To(BeTrue())
		Expect(owner.Status().State).To(Equal(Complete))
		Expect(errors.Is(owner.Status().Err, ErrSnapshotUnavailable)).To(BeTrue())
	})

	It("returns a sealed success even for an already canceled context", func() {
		// Break: WaitClosed selects ctx first without rechecking sealed completion.
		owner := draftOwner(9, nil)
		owner.RequestClose()
		draftComplete(owner, func() error { return nil })
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		Expect(owner.WaitClosed(ctx)).To(Succeed())
		Expect(owner.Status().WaitErr).To(BeNil())
	})

	DescribeTable("decides context observation against sealing at one result boundary",
		func(pendingFirst bool, cause error) {
			// Break: separate boundaries permit post-seal WaitErr mutation.
			// finishWait is the agreed private production helper used by WaitClosed
			// after context selection. This qualifies the boundary, not select timing.
			owner := draftOwner(10, nil)
			owner.RequestClose()
			selected := make(chan struct{})
			result := make(chan error, 1)
			done, release := draftWorker(func(resume <-chan struct{}) {
				close(selected)
				<-resume
				result <- owner.finishWait(cause)
			})
			draftReceive(selected, done)
			if pendingFirst {
				release()
				<-done
				err := draftReceive(result, done)
				Expect(errors.Is(err, cause)).To(BeTrue())
				Expect(errors.Is(err, ErrCleanupPending)).To(BeTrue())
				Expect(errors.Is(owner.Status().WaitErr, cause)).To(BeTrue())
				draftComplete(owner, func() error { return nil })
				Expect(errors.Is(owner.Status().WaitErr, cause)).To(BeTrue())
			} else {
				draftComplete(owner, func() error { return nil })
				release()
				<-done
				Expect(draftReceive(result, done)).To(Succeed())
				Expect(owner.Status().WaitErr).To(BeNil())
			}
		},
		Entry("pending first retains cancellation before sealing", true, context.Canceled),
		Entry("completion first ignores fresh cancellation", false, context.Canceled),
		Entry("pending first retains deadline before sealing", true, context.DeadlineExceeded),
		Entry("completion first ignores fresh deadline", false, context.DeadlineExceeded),
	)
})

// Real registry recycled-slot immutability is qualified by Task 3.
