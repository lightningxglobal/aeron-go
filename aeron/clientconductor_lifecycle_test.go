package aeron

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	aeronatomic "github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/driver"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestClientConductorConcurrentResourceAndClientClose(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprint(timeout), func(t *testing.T) {
			r := newTimeoutResources(t, nil)
			r.cc.errorHandler = func(error) {}
			r.proxy.On("ClientClose").Return(nil).Maybe()
			start := make(chan struct{})
			var wg sync.WaitGroup
			tasks := []func(){func() { _ = r.cc.Close() }, func() { _ = r.cc.Close() }}
			for i := range r.pubs {
				index := i
				tasks = append(tasks, func() { _ = r.pubs[index].Close() }, func() { _ = r.subs[index].Close() }, func() { _ = r.counters[index].Close() }, func() { _ = r.counters[index].Close() })
			}
			if timeout {
				tasks = append(tasks, func() { r.cc.OnClientTimeout(7) })
			}
			for _, task := range tasks {
				f := task
				wg.Add(1)
				go func() { defer wg.Done(); <-start; f() }()
			}
			close(start)
			closeTestWait(t, closeTestAsync(wg.Wait))
			for i := range r.images {
				assert.True(t, r.images[i].IsClosed())
				assert.True(t, r.subs[i].IsClosed())
				assert.True(t, r.pubs[i].IsClosed())
				assert.True(t, r.counters[i].IsClosed())
				assert.Zero(t, r.subs[i].ImageCount())
			}
			assert.Equal(t, 1, r.unclaimed.IncRef())
			r.unclaimed.DecRef()
			assert.Empty(t, r.cc.lingeringResources)
			r.proxy.AssertExpectations(t)
		})
	}
}

func TestClientConductorWaitsForPendingReleaseBeforeFinalDrain(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	sub, images := addCloseTestSubscription(cc, p, 1, 1, func(Image) { close(entered); <-resume }, nil)
	p.On("ClientClose").Return(nil).Once()
	// Reserve a real owner in its startup hook; it cannot publish ready during it.
	hookEntered, hookResume := make(chan struct{}), make(chan struct{})
	started := closeTestAsync(func() {
		_ = cc.startWithHook(idlestrategy.Busy{}, func() error { close(hookEntered); <-hookResume; return nil })
	})
	<-hookEntered
	released := closeTestAsync(func() { _ = sub.Close() })
	<-entered
	closed := closeTestAsync(func() { _ = cc.Close() })
	close(hookResume)
	select {
	case <-closed:
		t.Error("Close passed pending release")
	case <-time.After(20 * time.Millisecond):
	}
	assert.Zero(t, images[0].closes)
	close(resume)
	closeTestWait(t, released)
	closeTestWait(t, closed)
	closeTestWait(t, started)
	assert.Equal(t, 1, images[0].closes)
	assert.Zero(t, cc.pendingReleases)
	assert.False(t, cc.conductorRunning.Get())
}

func TestClientConductorCloseDuringStartHook(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	p.On("ClientClose").Return(nil).Once()
	result := make(chan error, 1)
	go func() {
		result <- cc.startWithHook(idlestrategy.Busy{}, func() error { close(entered); <-resume; return nil })
	}()
	<-entered
	assert.False(t, cc.conductorRunning.Get())
	done := closeTestAsync(func() { require.NoError(t, cc.Close()) })
	select {
	case <-done:
		t.Error("Close returned during hook")
	case <-time.After(20 * time.Millisecond):
	}
	close(resume)
	closeTestWait(t, done)
	assert.ErrorContains(t, <-result, "closed")
	assert.False(t, cc.running.Get())
	assert.False(t, cc.conductorRunning.Get())
	p.AssertExpectations(t)
}
func TestClientConductorStartAfterCloseDoesNotRevive(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	p.On("ClientClose").Return(nil).Once()
	require.NoError(t, cc.Close())
	called := false
	assert.ErrorContains(t, cc.startWithHook(idlestrategy.Busy{}, func() error { called = true; return nil }), "closed")
	cc.Start(idlestrategy.Busy{})
	assert.False(t, called)
	assert.False(t, cc.running.Get())
}
func TestClientConductorDuplicateStartDoesNotSpawnOwner(t *testing.T) {
	cc, _ := newCloseTestConductor(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	sentinel := errors.New("hook failed")
	done := closeTestAsync(func() {
		assert.Same(t, sentinel, cc.startWithHook(idlestrategy.Busy{}, func() error { close(entered); <-resume; return sentinel }))
	})
	<-entered
	assert.ErrorContains(t, cc.startWithHook(idlestrategy.Busy{}, func() error { t.Error("second hook called"); return nil }), "already started")
	cc.Start(idlestrategy.Busy{})
	close(resume)
	closeTestWait(t, done)
	assert.False(t, cc.conductorRunning.Get())
}
func TestClientConductorCloseImmediatelyAfterStart(t *testing.T) {
	for i := 0; i < 20; i++ {
		r := newTimeoutResources(t, nil)
		r.cc.errorHandler = func(error) {}
		r.proxy.On("ClientClose").Return(nil).Once()
		r.cc.Start(idlestrategy.Busy{})
		require.NoError(t, r.cc.Close())
		assert.False(t, r.cc.conductorRunning.Get())
		for _, image := range r.images {
			assert.True(t, image.IsClosed())
		}
	}
}
func TestClientConductorHookFailureFinalizes(t *testing.T) {
	for _, panics := range []bool{false, true} {
		t.Run(fmt.Sprint(panics), func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			_, images := addCloseTestSubscription(cc, p, 1, 2, nil, nil)
			sentinel := errors.New("hook failed")
			err := cc.startWithHook(idlestrategy.Busy{}, func() error {
				if panics {
					panic(sentinel)
				}
				return sentinel
			})
			if panics {
				assert.ErrorContains(t, err, "thread start hook panic")
			} else {
				assert.Same(t, sentinel, err)
			}
			assert.False(t, cc.running.Get())
			assert.False(t, cc.conductorRunning.Get())
			assert.Zero(t, cc.pendingReleases)
			for _, image := range images {
				assert.Equal(t, 1, image.closes)
			}
			require.NoError(t, cc.Close())
			p.AssertNotCalled(t, "ClientClose")
		})
	}
}

func TestClientConductorReleaseErrorsConsumeOwnership(t *testing.T) {
	for _, kind := range []string{"publication", "subscription", "counter"} {
		t.Run(kind, func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			sentinel := errors.New("remove failed")
			var closeResource func() error
			var images []*closeTestImage
			switch kind {
			case "publication":
				pub, buffers := newClaimTestPublication(t)
				buffers.IncRef()
				pub.conductor = cc
				pub.regID = 1
				cc.pubs = append(cc.pubs, &publicationStateDefn{regID: 1, publication: pub, buffers: buffers})
				p.On("RemovePublication", int64(1)).Return(sentinel).Once()
				closeResource = pub.Close
			case "subscription":
				sub, imgs := addCloseTestSubscription(cc, p, 1, 2, func(Image) { t.Error("failed Remove notified unavailable") }, sentinel)
				images = imgs
				closeResource = sub.Close
			case "counter":
				counter, err := NewCounter(1, cc, 0)
				require.NoError(t, err)
				cc.counters[1] = &counterStateDefn{counter: counter}
				p.On("RemoveCounter", int64(1)).Return(int64(0), sentinel).Once()
				closeResource = counter.Close
			}
			assert.Same(t, sentinel, closeResource())
			assert.NoError(t, closeResource())
			p.On("ClientClose").Return(nil).Once()
			require.NoError(t, cc.Close())
			for _, image := range images {
				assert.Equal(t, 1, image.closes)
			}
			assert.Empty(t, cc.pubs)
			assert.Empty(t, cc.subs)
			assert.Empty(t, cc.counters)
			p.AssertExpectations(t)
		})
	}
}
func TestClientConductorErrorHandlerCanReenter(t *testing.T) {
	for _, source := range []string{"remove", "endpoint"} {
		t.Run(source, func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			sentinel := errors.New("remove failed")
			removeError := error(nil)
			if source == "remove" {
				removeError = sentinel
			}
			_, images := addCloseTestSubscription(cc, p, 1, 1, nil, removeError)
			calls := 0
			cc.errorHandler = func(error) { _, _ = cc.FindSubscription(99); calls++ }
			p.On("ClientClose").Return(nil).Once()
			closeTestWait(t, closeTestAsync(func() {
				if source == "endpoint" {
					cc.OnChannelEndpointError(-1, "endpoint failed")
				}
				_ = cc.Close()
			}))
			assert.Equal(t, 1, calls)
			assert.Equal(t, 1, images[0].closes)
		})
	}
}

func TestClientConductorFinalizerTeardownPanicStillDrains(t *testing.T) {
	for _, original := range []bool{false, true} {
		for _, source := range []string{"image", "error"} {
			t.Run(fmt.Sprintf("%v/%s", original, source), func(t *testing.T) {
				cc, p := newCloseTestConductor(t)
				sentinel := errors.New("notify panic")
				first := errors.New("original panic")
				handler := UnavailableImageHandler(nil)
				removeError := error(nil)
				if source == "image" {
					handler = func(Image) { panic(sentinel) }
				} else {
					removeError = errors.New("remove failed")
					cc.errorHandler = func(error) { panic(sentinel) }
				}
				_, images := addCloseTestSubscription(cc, p, 1, 2, handler, removeError)
				_, more := addCloseTestSubscription(cc, p, 2, 2, handler, nil)
				images = append(images, more...)
				var value interface{}
				if original {
					value = first
				}
				assert.PanicsWithValue(t, func() interface{} {
					if original {
						return first
					}
					return sentinel
				}(), func() { cc.finalize(value, original) })
				for _, image := range images {
					assert.Equal(t, 1, image.closes)
				}
				assert.Zero(t, cc.pendingReleases)
				assert.Nil(t, cc.lingeringResources)
				assert.False(t, cc.conductorRunning.Get())
				closeTestWait(t, cc.closeDone)
				require.NoError(t, cc.Close())
				p.AssertNotCalled(t, "ClientClose")
				p.AssertExpectations(t)
			})
		}
	}
}
func TestClientConductorPhysicalErrorPanicStillDrains(t *testing.T) {
	for _, original := range []bool{false, true} {
		t.Run(fmt.Sprint(original), func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			first, second := errors.New("first panic"), errors.New("cleanup panic")
			handler := UnavailableImageHandler(nil)
			if original {
				handler = func(Image) { panic(first) }
			}
			_, images := addCloseTestSubscription(cc, p, 1, 3, handler, nil)
			images[0].closeError = errors.New("close failed")
			cc.errorHandler = func(error) { panic(second) }
			p.On("ClientClose").Return(nil).Once()
			expected := second
			if original {
				expected = first
			}
			assert.PanicsWithValue(t, expected, func() { _ = cc.Close() })
			for _, image := range images {
				assert.Equal(t, 1, image.closes)
			}
			require.NoError(t, cc.Close())
			p.AssertExpectations(t)
		})
	}
}
func TestClientConductorExpiryErrorHandlerPanicPreservesRemainingResources(t *testing.T) {
	for _, finish := range []string{"tick", "finalizer", "closer-panic"} {
		t.Run(finish, func(t *testing.T) {
			cc, _ := newCloseTestConductor(t)
			cc.resourceLingerTimeoutNs = 10
			sentinel := errors.New("close error")
			panicValue := errors.New("error handler panic")
			var order []string
			a, b, c, d := &closeTestImage{id: 1, closeError: sentinel}, &closeTestImage{id: 2}, &closeTestImage{id: 3}, &closeTestImage{id: 4}
			for _, img := range []*closeTestImage{a, b, c, d} {
				image := img
				image.onClose = func() { order = append(order, fmt.Sprint(image.id)) }
			}
			cc.lingeringResources = []lingerResourse{{0, a}, {100, d}, {0, b}, {0, c}}
			cc.errorHandler = func(err error) { assert.Same(t, sentinel, err); order = append(order, "error"); panic(panicValue) }
			if finish == "closer-panic" {
				a.onClose = func() { panic(panicValue) }
			}
			assert.PanicsWithValue(t, panicValue, func() { cc.onCheckManagedResources(20) })
			assert.Equal(t, 1, a.closes)
			assert.Zero(t, b.closes)
			assert.Zero(t, c.closes)
			assert.Len(t, cc.lingeringResources, 3)
			if finish == "closer-panic" {
				select {
				case <-cc.closeDone:
					t.Error("unconfirmed release published done")
				default:
				}
				return
			}
			assert.Equal(t, []string{"1", "error"}, order)
			cc.errorHandler = func(error) {}
			if finish == "tick" {
				cc.onCheckManagedResources(200)
			} else {
				cc.forceCloseResources()
			}
			for _, image := range []*closeTestImage{a, b, c, d} {
				assert.Equal(t, 1, image.closes)
			}
			assert.Nil(t, cc.lingeringResources)
		})
	}
}
func TestClientConductorLingerUnorderedDeadlinesAndReferenceRelease(t *testing.T) {
	cc, _ := newCloseTestConductor(t)
	cc.resourceLingerTimeoutNs = 10
	a, b := &closeTestImage{}, &closeTestImage{}
	refs := []lingerResourse{{100, a}, {0, b}}
	cc.lingeringResources = refs
	cc.onCheckManagedResources(20)
	assert.Zero(t, a.closes)
	assert.Equal(t, 1, b.closes)
	assert.Nil(t, refs[1].resource)
	cc.forceCloseResources()
	assert.Equal(t, 1, a.closes)
	assert.Nil(t, cc.lingeringResources)
}

type closeCounterHandler func(*counters.Reader, int64, int32)

func (f closeCounterHandler) Handle(r *counters.Reader, id int64, n int32) { f(r, id, n) }
func TestClientConductorHandlersRemainSerialized(t *testing.T) {
	for _, source := range []string{"same-sub", "other-sub", "ready", "counter", "error"} {
		t.Run(source, func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			entered, resume := make(chan struct{}), make(chan struct{})
			var active, max atomic.Int32
			var calls atomic.Int32
			handler := func(Image) {
				n := active.Add(1)
				if n > max.Load() {
					max.Store(n)
				}
				defer active.Add(-1)
				_, _ = cc.FindSubscription(99)
				if calls.Add(1) == 1 {
					close(entered)
					<-resume
				}
			}
			sub, images := addCloseTestSubscription(cc, p, 1, 2, handler, nil)
			var second func()
			switch source {
			case "same-sub":
				second = func() { _ = sub.Close() }
			case "other-sub":
				other, _ := addCloseTestSubscription(cc, p, 2, 1, handler, nil)
				second = func() { _ = other.Close() }
			case "ready":
				cc.subs = append(cc.subs, &subscriptionStateDefn{regID: 3})
				cc.onNewSubscriptionHandler = func(string, int32, int64) { handler(nil) }
				second = func() { cc.OnSubscriptionReady(3, -1) }
				p.On("RemoveSubscription", int64(3)).Return(nil).Once()
			case "counter":
				cc.availableCounterHandlers = append(cc.availableCounterHandlers, NewIdAndAvailablePair(1, closeCounterHandler(func(*counters.Reader, int64, int32) { handler(nil) })))
				second = func() { cc.OnAvailableCounter(99, 0) }
			case "error":
				cc.errorHandler = func(error) { handler(nil) }
				second = func() { cc.onError(errors.New("notification")) }
			}
			first := closeTestAsync(func() { cc.OnUnavailableImage(images[0].id, 1) })
			<-entered
			secondDone := closeTestAsync(second)
			select {
			case <-secondDone:
				t.Error("second handler completed through held gate")
			case <-time.After(20 * time.Millisecond):
			}
			assert.Equal(t, int32(1), calls.Load())
			close(resume)
			closeTestWait(t, first)
			closeTestWait(t, secondDone)
			p.On("ClientClose").Return(nil).Once()
			require.NoError(t, cc.Close())
			assert.Equal(t, int32(1), max.Load())
		})
	}
}

func TestClientConductorCallbackCloseUnsupportedWatchdog(t *testing.T) {
	const marker = "AERON_CALLBACK_CLOSE_CHILD"
	if os.Getenv(marker) == "1" {
		cc, p := newCloseTestConductor(t)
		var sub *Subscription
		sub, images := addCloseTestSubscription(cc, p, 1, 2, func(Image) { fmt.Println("entered"); _ = sub.Close(); fmt.Println("unexpected completion") }, nil)
		cc.OnUnavailableImage(images[0].id, 1)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestClientConductorCallbackCloseUnsupportedWatchdog$", "-test.timeout=30s")
	cmd.Env = append(os.Environ(), marker+"=1")
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	scan := bufio.NewScanner(pipe)
	entered := make(chan struct{})
	go func() {
		for scan.Scan() {
			if strings.Contains(scan.Text(), "entered") {
				close(entered)
				return
			}
		}
	}()
	closeTestWait(t, entered)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		t.Fatalf("unsupported reentry returned: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	require.NoError(t, cmd.Process.Kill())
	<-done
}

func TestClientConductorNotificationCapturesPreserveIdentity(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	var seen []Image
	var seenErrors []error
	_, images := addCloseTestSubscription(cc, p, 1, 2, func(image Image) { seen = append(seen, image) }, nil)
	a, b := errors.New("a"), errors.New("b")
	for i, sentinel := range []error{a, b} {
		id := int64(10 + i)
		_, buffers := newClaimTestPublication(t)
		buffers.IncRef()
		cc.pubs = append(cc.pubs, &publicationStateDefn{regID: id, buffers: buffers})
		p.On("RemovePublication", id).Return(sentinel).Once()
	}
	cc.errorHandler = func(err error) { seenErrors = append(seenErrors, err) }
	p.On("ClientClose").Return(nil).Once()
	require.NoError(t, cc.Close())
	require.Len(t, seen, 2)
	assert.Same(t, images[0], seen[0])
	assert.Same(t, images[1], seen[1])
	require.Len(t, seenErrors, 2)
	assert.Same(t, b, seenErrors[0])
	assert.Same(t, a, seenErrors[1])
}
func TestClientConductorCallbackPanicMatrix(t *testing.T) {
	for _, owner := range []bool{false, true} {
		for _, source := range []string{"image", "error"} {
			t.Run(fmt.Sprintf("%v/%s", owner, source), func(t *testing.T) {
				cc, p := newCloseTestConductor(t)
				sentinel := errors.New("callback panic")
				handler := UnavailableImageHandler(nil)
				removeError := error(nil)
				if source == "image" {
					handler = func(Image) { panic(sentinel) }
				} else {
					removeError = errors.New("remove error")
					cc.errorHandler = func(error) { panic(sentinel) }
				}
				_, images := addCloseTestSubscription(cc, p, 1, 2, handler, removeError)
				var started <-chan struct{}
				resume := make(chan struct{})
				if owner {
					entered := make(chan struct{})
					started = closeTestAsync(func() {
						_ = cc.startWithHook(idlestrategy.Busy{}, func() error { close(entered); <-resume; return nil })
					})
					<-entered
				}
				p.On("ClientClose").Return(nil).Once()
				assert.PanicsWithValue(t, sentinel, func() { _ = cc.Close() })
				if owner {
					close(resume)
					closeTestWait(t, started)
				}
				require.NoError(t, cc.Close())
				assert.Zero(t, cc.pendingReleases)
				assert.Nil(t, cc.lingeringResources)
				for _, image := range images {
					assert.Equal(t, 1, image.closes)
				}
				p.AssertExpectations(t)
			})
		}
	}
}
func TestClientConductorNilCallbackPanicIsPreserved(t *testing.T) {
	const marker = "AERON_NIL_PANIC_CHILD"
	if os.Getenv(marker) == "1" {
		cc, p := newCloseTestConductor(t)
		_, images := addCloseTestSubscription(cc, p, 1, 1, func(Image) { panic(nil) }, nil)
		images[0].closeError = errors.New("close error")
		secondary := errors.New("secondary panic")
		cc.errorHandler = func(error) { panic(secondary) }
		p.On("ClientClose").Return(nil).Once()
		returned := false
		func() {
			defer func() {
				value := recover()
				if returned || value != nil {
					t.Errorf("lost nil panic: returned=%v value=%v", returned, value)
				}
			}()
			_ = cc.Close()
			returned = true
		}()
		assert.Equal(t, 1, images[0].closes)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestClientConductorNilCallbackPanicIsPreserved$", "-test.timeout=10s")
	cmd.Env = append(os.Environ(), marker+"=1", "GODEBUG=panicnil=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("nil panic child failed: %v\n%s", err, out)
	}
}

func TestClientConductorClosedAdmissionAllCommands(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	p.On("ClientClose").Return(nil).Once()
	require.NoError(t, cc.Close())
	_, err := cc.AddPublication("aeron:ipc", 1)
	assert.Error(t, err)
	_, err = cc.AddExclusivePublication("aeron:ipc", 1)
	assert.Error(t, err)
	_, err = cc.AddSubscription("aeron:ipc", 1)
	assert.Error(t, err)
	_, err = cc.AddCounter(0, nil, 0, 0, nil, 0, 0)
	assert.Error(t, err)
	_, err = cc.AddCounterByLabel(0, "test")
	assert.Error(t, err)
	assert.Error(t, cc.AddDestination(1, "aeron:ipc"))
	assert.Error(t, cc.RemoveDestination(1, "aeron:ipc"))
	assert.Error(t, cc.AddRcvDestination(1, "aeron:ipc"))
	assert.Error(t, cc.RemoveRcvDestination(1, "aeron:ipc"))
	_, err = cc.FindPublication(1)
	assert.Error(t, err)
	_, err = cc.FindSubscription(1)
	assert.Error(t, err)
	_, err = cc.FindCounter(1)
	assert.Error(t, err)
}
func TestClientConductorImageCloseOrdering(t *testing.T) {
	for _, order := range []string{"available-close", "unavailable-close", "close-available", "close-unavailable"} {
		t.Run(order, func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			notifications := 0
			sub, images := addCloseTestSubscription(cc, p, 1, 1, func(Image) { notifications++ }, nil)
			next := &closeTestImage{id: 999}
			created := 0
			cc.imageFactory = func(int32, int64, string, int64, string, *aeronatomic.Buffer, int32) Image { created++; return next }
			event := func() {
				if strings.Contains(order, "unavailable") {
					cc.OnUnavailableImage(images[0].id, 1)
				} else {
					cc.OnAvailableImage(1, 1, "unused", "", 0, 1, 999)
				}
			}
			if strings.HasPrefix(order, "close") {
				require.NoError(t, sub.Close())
				event()
			} else {
				event()
				require.NoError(t, sub.Close())
			}
			cc.forceCloseResources()
			assert.Zero(t, sub.ImageCount())
			assert.Equal(t, 1, images[0].closes)
			expected := 1
			if order == "available-close" {
				expected = 2
				assert.Equal(t, 1, next.closes)
			}
			assert.Equal(t, expected, notifications)
			if order == "close-available" {
				assert.Zero(t, created)
			}
		})
	}
}
func TestClientConductorRealOwnerCallbackBarrier(t *testing.T) {
	r := newTimeoutResources(t, nil)
	r.cc.errorHandler = func(error) {}
	entered, resume := make(chan struct{}), make(chan struct{})
	r.cc.availableCounterHandlers = append(r.cc.availableCounterHandlers, NewIdAndAvailablePair(1, closeCounterHandler(func(*counters.Reader, int64, int32) { close(entered); <-resume })))
	// ON_COUNTER_READY contains correlation ID followed by counter ID.
	r.broadcast.PutInt32(0, 24)
	r.broadcast.PutInt32(4, driver.Events.OnCounterReady)
	r.broadcast.PutInt64(8, 99)
	r.broadcast.PutInt32(16, 0)
	r.broadcast.PutInt64(1024, 24)
	r.broadcast.PutInt64(1032, 24)
	r.proxy.On("ClientClose").Return(nil).Once()
	r.cc.Start(idlestrategy.Busy{})
	closeTestWait(t, entered)
	done := closeTestAsync(func() { require.NoError(t, r.cc.Close()) })
	select {
	case <-done:
		t.Error("Close returned while driver handler active")
	case <-time.After(20 * time.Millisecond):
	}
	assert.True(t, r.cc.conductorRunning.Get())
	for _, image := range r.images {
		assert.False(t, image.IsClosed())
	}
	close(resume)
	closeTestWait(t, done)
	assert.False(t, r.cc.conductorRunning.Get())
	for _, image := range r.images {
		assert.True(t, image.IsClosed())
	}
	r.proxy.AssertExpectations(t)
}
func TestSubscriptionSnapshotReadersDoNotRaceManagement(t *testing.T) {
	sub := NewSubscription(nil, "", 1, 1, -1, nil, nil)
	for i := 0; i < 8; i++ {
		sub.addImage(&closeTestImage{id: int64(i)})
	}
	start := make(chan struct{})
	done := closeTestAsync(func() {
		<-start
		for i := 0; i < 1000; i++ {
			for _, image := range sub.images.Get() {
				_ = image.CorrelationID()
			}
		}
	})
	close(start)
	for i := 0; i < 1000; i++ {
		image := sub.removeImage(int64(i % 8))
		sub.addImage(image)
	}
	closeTestWait(t, done)
}

type closeTestIdle func(int)

func (f closeTestIdle) Idle(n int) { f(n) }
func (f closeTestIdle) Reset()     {}
func TestClientConductorOwnerExitCleansResources(t *testing.T) {
	for _, exit := range []string{"inter-service", "heartbeat-invalid", "driver-inactive"} {
		t.Run(exit, func(t *testing.T) {
			r := newTimeoutResources(t, nil)
			if exit == "driver-inactive" {
				for _, call := range r.proxy.ExpectedCalls {
					call.Maybe()
				}
				r.proxy.On("TimeOfLastDriverKeepalive").Return(int64(0))
			} else if exit == "heartbeat-invalid" {
				heartbeat, err := counters.NewAtomicCounter(r.cc.counterReader, 0)
				require.NoError(t, err)
				r.cc.heartbeatTimestamp = heartbeat
				r.proxy.On("TimeOfLastDriverKeepalive").Return(time.Now().UnixMilli())
			}
			reported := false
			r.cc.errorHandler = func(err error) {
				if !reported {
					reported = true
					if exit != "driver-inactive" {
						assert.True(t, r.subs[0].IsClosed(), "timeout error must follow logical teardown")
					}
				}
			}
			idle := closeTestIdle(func(int) {
				if exit == "inter-service" {
					r.cc.timeOfLastDoWork = 0
				} else {
					r.cc.timeOfLastKeepalive = 0
				}
			})
			r.cc.Start(idle)
			closeTestWait(t, r.cc.closeDone)
			assert.True(t, reported)
			assert.False(t, r.cc.running.Get())
			assert.False(t, r.cc.conductorRunning.Get())
			for i := range r.images {
				assert.True(t, r.images[i].IsClosed())
				assert.True(t, r.pubs[i].IsClosed())
				assert.True(t, r.counters[i].IsClosed())
			}
			assert.Nil(t, r.cc.lingeringResources)
			assert.Zero(t, r.cc.pendingReleases)
			if exit == "driver-inactive" {
				for _, id := range []int64{100, 101, 600} {
					r.proxy.AssertNotCalled(t, "RemovePublication", id)
				}
				for _, id := range []int64{300, 301} {
					r.proxy.AssertNotCalled(t, "RemoveSubscription", id)
				}
				for _, id := range []int64{400, 401} {
					r.proxy.AssertNotCalled(t, "RemoveCounter", id)
				}
			} else {
				r.proxy.AssertExpectations(t)
			}
			r.proxy.AssertNotCalled(t, "ClientClose")
		})
	}
}

func TestClientConductorReinitializeAfterCompletedClose(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	p.On("ClientClose").Return(nil).Once()
	require.NoError(t, cc.Close())
	meta := counters.InitAndWrapMetaData(aeronatomic.MakeBuffer(make([]byte, 256*1024)), 0, 0, 0, 24*1024, 24*1024, 0)
	cc.Init(p, nil, time.Hour, time.Hour, time.Hour, time.Hour, meta)
	sentinel := errors.New("new hook ran")
	assert.Same(t, sentinel, cc.startWithHook(idlestrategy.Busy{}, func() error { return sentinel }))
}

func TestClientConductorAdmissionChecksClosedUnderAdminLock(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	p.On("AddPublication", "aeron:ipc", int32(1)).Return(int64(1), nil).Maybe()
	cc.adminLock.Lock()
	entered := make(chan struct{})
	result := make(chan error, 1)
	go func() { close(entered); _, err := cc.AddPublication("aeron:ipc", 1); result <- err }()
	<-entered
	select {
	case <-result:
		t.Error("AddPublication bypassed adminLock")
	case <-time.After(20 * time.Millisecond):
	}
	// This is the shutdown transition while an Add is waiting for the same lock.
	cc.resourcesClosed = true
	cc.running.Set(false)
	cc.adminLock.Unlock()
	assert.Error(t, <-result)
	p.AssertNotCalled(t, "AddPublication", "aeron:ipc", int32(1))
	require.NoError(t, cc.Close())
}

func TestClientConductorOwnerWaitsForMandatoryClientClose(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	hookEntered, hookResume := make(chan struct{}), make(chan struct{})
	started := closeTestAsync(func() {
		_ = cc.startWithHook(idlestrategy.Busy{}, func() error { close(hookEntered); <-hookResume; return nil })
	})
	<-hookEntered
	entered, resume := make(chan struct{}), make(chan struct{})
	p.On("ClientClose").Run(func(mock.Arguments) { close(entered); <-resume }).Return(nil).Once()
	first := closeTestAsync(func() { require.NoError(t, cc.Close()) })
	<-entered
	close(hookResume)
	second := closeTestAsync(func() { require.NoError(t, cc.Close()) })
	select {
	case <-cc.closeDone:
		t.Error("owner finalized before mandatory driver notification")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case <-second:
		t.Error("second Close passed incomplete mandatory tail")
	default:
	}
	close(resume)
	closeTestWait(t, first)
	closeTestWait(t, second)
	closeTestWait(t, started)
	p.AssertExpectations(t)
}

// The full owner path must retain an unconfirmed physical release across the
// owner's panic-to-error reporting and its guaranteed finalizer.
func TestClientConductorOwnerExpiryCloserPanicDoesNotPublishDone(t *testing.T) {
	for _, externalClose := range []bool{false, true} {
		t.Run(fmt.Sprint(externalClose), func(t *testing.T) {
			r := newTimeoutResources(t, nil)
			sentinel := errors.New("expiry physical release was not confirmed")
			entered, resume := make(chan struct{}), make(chan struct{})
			failed := &closeTestImage{onClose: func() { close(entered); <-resume; panic(sentinel) }}
			remaining := &closeTestImage{}
			r.cc.lingeringResources = []lingerResourse{{0, failed}, {0, remaining}}
			r.cc.resourceLingerTimeoutNs = 0
			var reported []error
			r.cc.errorHandler = func(err error) { reported = append(reported, err) }
			require.NoError(t, r.cc.reserveOwner())
			ownerStopped := closeTestAsync(func() { r.cc.run(closeTestIdle(func(int) { r.cc.timeOfLastCheckManagedResources = 0 })) })
			closeTestWait(t, entered)
			var firstClose chan error
			if externalClose {
				notified := make(chan struct{})
				r.proxy.On("ClientClose").Run(func(mock.Arguments) { close(notified) }).Return(nil).Once()
				firstClose = make(chan error, 1)
				go func() { firstClose <- r.cc.Close() }()
				closeTestWait(t, notified)
			}
			close(resume)
			closeTestWait(t, ownerStopped)
			select {
			case <-r.cc.closeDone:
				t.Error("done published after expiry physical Close panicked; release is unconfirmed")
			default:
			}
			assert.False(t, r.cc.conductorRunning.Get())
			assert.Equal(t, 1, failed.closes, "must not retry a Close with unknown completion")
			assert.Equal(t, 1, remaining.closes, "remaining physical resources must still be released")
			for _, image := range r.images {
				assert.True(t, image.IsClosed())
			}
			require.NotEmpty(t, reported)
			assert.Contains(t, reported[0].Error(), sentinel.Error())
			laterClose := make(chan error, 1)
			go func() { laterClose <- r.cc.Close() }()
			select {
			case err := <-laterClose:
				assert.ErrorContains(t, err, sentinel.Error())
			case <-time.After(2 * time.Second):
				t.Error("failed terminal cleanup did not return a diagnostic")
			}
			if externalClose {
				select {
				case err := <-firstClose:
					assert.ErrorContains(t, err, sentinel.Error())
				case <-time.After(2 * time.Second):
					t.Error("first Close did not observe terminal cleanup failure")
				}
			} else {
				r.proxy.AssertNotCalled(t, "ClientClose")
			}
			r.proxy.AssertExpectations(t)
		})
	}
}

func TestClientConductorFinalDrainCloserPanicStillReleasesRemaining(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	sentinel := errors.New("final drain release unconfirmed")
	_, images := addCloseTestSubscription(cc, p, 1, 3, nil, nil)
	images[0].onClose = func() { panic(sentinel) }
	p.On("ClientClose").Return(nil).Once()
	assert.PanicsWithValue(t, sentinel, func() { _ = cc.Close() })
	for _, image := range images {
		assert.Equal(t, 1, image.closes)
	}
	select {
	case <-cc.closeDone:
		t.Error("done published for unconfirmed final drain")
	default:
	}
	result := make(chan error, 1)
	go func() { result <- cc.Close() }()
	select {
	case err := <-result:
		assert.ErrorContains(t, err, sentinel.Error())
	case <-time.After(2 * time.Second):
		t.Error("second Close did not report failed final drain")
	}
	p.AssertExpectations(t)
}

func TestClientConductorRecoveredExpiryPanicCloseReportsFailure(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	sentinel := errors.New("recovered expiry release unconfirmed")
	failed := &closeTestImage{onClose: func() { panic(sentinel) }}
	remaining := &closeTestImage{}
	cc.lingeringResources = []lingerResourse{{0, failed}, {0, remaining}}
	cc.resourceLingerTimeoutNs = 0
	assert.PanicsWithValue(t, sentinel, func() { cc.onCheckManagedResources(1) })
	p.On("ClientClose").Return(nil).Once()
	assert.ErrorContains(t, cc.Close(), sentinel.Error())
	assert.Equal(t, 1, failed.closes)
	assert.Equal(t, 1, remaining.closes)
	select {
	case <-cc.closeDone:
		t.Error("recovered physical panic was forgotten")
	default:
	}
}
