package aeron

import (
	"errors"
	"fmt"
	"sync"
	stdatomic "sync/atomic"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/stretchr/testify/mock"
)

type recordingMutableIdler struct {
	active       stdatomic.Int32
	overlapped   stdatomic.Bool
	mu           sync.Mutex
	calls        []int
	zeroPreReset bool
}

func (i *recordingMutableIdler) Idle(workCount int) {
	if !i.active.CompareAndSwap(0, 1) {
		i.overlapped.Store(true)
	}
	defer i.active.Store(0)

	i.mu.Lock()
	if workCount == 0 && len(i.calls) == 0 {
		i.zeroPreReset = true
	}
	i.calls = append(i.calls, workCount)
	i.mu.Unlock()
	if workCount == 0 {
		time.Sleep(100 * time.Microsecond)
	}
}

func (i *recordingMutableIdler) snapshot() ([]int, bool, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]int(nil), i.calls...), i.zeroPreReset, i.overlapped.Load()
}

func newAwaitingIdleTestAeron(t *testing.T, awaiting *recordingMutableIdler) (*Aeron, *MockDriverProxy) {
	t.Helper()
	metaBuf := atomic.MakeBuffer(make([]byte, 256*1024))
	meta := counters.InitAndWrapMetaData(metaBuf, 0, 0, 0, 24*1024, 24*1024, 0)
	proxy := new(MockDriverProxy)
	client := &Aeron{context: NewContext().AwaitingIdleStrategy(awaiting)}
	client.conductor.Init(proxy, nil, time.Second, time.Second, time.Second, time.Second, meta)
	client.conductor.errorHandler = func(err error) { t.Errorf("unexpected conductor error: %v", err) }
	return client, proxy
}

func TestSynchronousAndDeprecatedAddsSerializeCompleteAwaitingLifecycle(t *testing.T) {
	idler := &recordingMutableIdler{}
	client, proxy := newAwaitingIdleTestAeron(t, idler)
	var nextID stdatomic.Int64
	nextID.Store(1000)
	var inFlight stdatomic.Int32
	var overlappedRegistration stdatomic.Bool
	begin := func() int64 {
		if inFlight.Add(1) != 1 {
			overlappedRegistration.Store(true)
		}
		return nextID.Add(1)
	}
	proxy.On("AddPublication", mock.Anything, mock.Anything).Return(
		func(string, int32) int64 { return begin() }, nil)
	proxy.On("AddExclusivePublication", mock.Anything, mock.Anything).Return(
		func(string, int32) int64 { return begin() }, nil)
	proxy.On("AddSubscription", mock.Anything, mock.Anything).Return(
		func(string, int32) int64 { return begin() }, nil)

	readyDone := make(chan struct{})
	go func() {
		defer close(readyDone)
		seen := make(map[int64]struct{}, 6)
		for len(seen) < 6 {
			var registrationID int64
			var publication bool
			client.conductor.adminLock.Lock()
			for _, state := range client.conductor.pubs {
				if _, ok := seen[state.regID]; !ok && state.status == RegistrationStatus.AwaitingMediaDriver {
					registrationID, publication = state.regID, true
					break
				}
			}
			if registrationID == 0 {
				for _, state := range client.conductor.subs {
					if _, ok := seen[state.regID]; !ok && state.status == RegistrationStatus.AwaitingMediaDriver {
						registrationID = state.regID
						break
					}
				}
			}
			client.conductor.adminLock.Unlock()
			if registrationID == 0 {
				time.Sleep(50 * time.Microsecond)
				continue
			}

			time.Sleep(time.Millisecond)
			client.conductor.adminLock.Lock()
			if publication {
				for _, state := range client.conductor.pubs {
					if state.regID == registrationID {
						state.publication = &Publication{}
						state.status = RegistrationStatus.RegisteredMediaDriver
						break
					}
				}
			} else {
				for _, state := range client.conductor.subs {
					if state.regID == registrationID {
						state.subscription = &Subscription{}
						state.status = RegistrationStatus.RegisteredMediaDriver
						break
					}
				}
			}
			seen[registrationID] = struct{}{}
			client.conductor.adminLock.Unlock()
			inFlight.Add(-1)
		}
	}()

	done := make(chan error, 6)
	go func() { _, err := client.AddPublication("aeron:ipc?alias=sync-pub", 101); done <- err }()
	go func() { _, err := client.AddExclusivePublication("aeron:ipc?alias=sync-exclusive", 102); done <- err }()
	go func() { _, err := client.AddSubscription("aeron:ipc?alias=sync-sub", 103); done <- err }()
	go func() {
		if publication := <-client.AddPublicationDeprecated("aeron:ipc?alias=deprecated-pub", 104); publication == nil {
			done <- fmt.Errorf("deprecated publication is nil")
		} else {
			done <- nil
		}
	}()
	go func() {
		if publication := <-client.AddExclusivePublicationDeprecated("aeron:ipc?alias=deprecated-exclusive", 105); publication == nil {
			done <- fmt.Errorf("deprecated exclusive publication is nil")
		} else {
			done <- nil
		}
	}()
	go func() {
		if subscription := <-client.AddSubscriptionDeprecated("aeron:ipc?alias=deprecated-sub", 106); subscription == nil {
			done <- fmt.Errorf("deprecated subscription is nil")
		} else {
			done <- nil
		}
	}()

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for completed := 0; completed < 6; completed++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-deadline.C:
			t.Fatal("concurrent synchronous Add calls deadlocked")
		}
	}
	select {
	case <-readyDone:
	case <-deadline.C:
		t.Fatal("ready driver did not finish")
	}

	calls, zeroPreReset, overlappedIdle := idler.snapshot()
	if zeroPreReset || overlappedIdle {
		t.Fatalf("awaiting idler lifecycle invalid: calls=%v zeroPreReset=%v overlapped=%v", calls, zeroPreReset, overlappedIdle)
	}
	resets := 0
	zeroAfterReset := false
	for _, workCount := range calls {
		switch workCount {
		case 1:
			if resets > 0 && !zeroAfterReset {
				t.Fatalf("await %d had no Idle(0) after reset: %v", resets, calls)
			}
			resets++
			zeroAfterReset = false
		case 0:
			zeroAfterReset = true
		default:
			t.Fatalf("unexpected awaiting work count %d", workCount)
		}
	}
	if resets != 6 || !zeroAfterReset {
		t.Fatalf("awaiting resets=%d finalWait=%v calls=%v; want six complete reset/wait lifecycles", resets, zeroAfterReset, calls)
	}
	if overlappedRegistration.Load() || inFlight.Load() != 0 {
		t.Fatalf("full Add/Find lifecycles overlapped: overlap=%v inFlight=%d", overlappedRegistration.Load(), inFlight.Load())
	}
	proxy.AssertExpectations(t)
}

func TestAsyncAddAndGetDoNotAcquireAwaitingLock(t *testing.T) {
	idler := &recordingMutableIdler{}
	client, proxy := newAwaitingIdleTestAeron(t, idler)
	var nextID stdatomic.Int64
	nextID.Store(2000)
	proxy.On("AddPublication", mock.Anything, mock.Anything).Return(
		func(string, int32) int64 { return nextID.Add(1) }, nil)
	proxy.On("AddExclusivePublication", mock.Anything, mock.Anything).Return(
		func(string, int32) int64 { return nextID.Add(1) }, nil)
	proxy.On("AddSubscription", mock.Anything, mock.Anything).Return(
		func(string, int32) int64 { return nextID.Add(1) }, nil)

	client.awaitingLock.Lock()
	defer client.awaitingLock.Unlock()
	done := make(chan error, 1)
	go func() {
		publicationID, err := client.AsyncAddPublication("aeron:ipc?alias=async-pub", 201)
		if err == nil {
			_, err = client.GetPublication(publicationID)
		}
		exclusiveID, exclusiveErr := client.AsyncAddExclusivePublication("aeron:ipc?alias=async-exclusive", 202)
		if exclusiveErr == nil {
			_, exclusiveErr = client.GetExclusivePublication(exclusiveID)
		}
		subscriptionID, subscriptionErr := client.AsyncAddSubscription("aeron:ipc?alias=async-sub", 203)
		if subscriptionErr == nil {
			_, subscriptionErr = client.GetSubscription(subscriptionID)
		}
		done <- fmt.Errorf("publication=%v exclusive=%v subscription=%v", err, exclusiveErr, subscriptionErr)
	}()

	select {
	case result := <-done:
		if result.Error() != "publication=<nil> exclusive=<nil> subscription=<nil>" {
			t.Fatal(result)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("AsyncAdd/Get blocked on awaitingLock")
	}
	if calls, _, _ := idler.snapshot(); len(calls) != 0 {
		t.Fatalf("AsyncAdd/Get used awaiting idle strategy: %v", calls)
	}
	proxy.AssertExpectations(t)
}

func TestDeprecatedAddErrorsReleaseAwaitingLockBeforeErrorHandler(t *testing.T) {
	tests := []struct {
		name   string
		method string
		call   func(*Aeron) bool
	}{
		{
			name:   "publication",
			method: "AddPublication",
			call: func(client *Aeron) bool {
				ch := client.AddPublicationDeprecated("aeron:ipc?alias=failed-pub", 301)
				value, open := <-ch
				_, stillOpen := <-ch
				return open && value == nil && !stillOpen
			},
		},
		{
			name:   "exclusive publication",
			method: "AddExclusivePublication",
			call: func(client *Aeron) bool {
				ch := client.AddExclusivePublicationDeprecated("aeron:ipc?alias=failed-exclusive", 302)
				value, open := <-ch
				_, stillOpen := <-ch
				return open && value == nil && !stillOpen
			},
		},
		{
			name:   "subscription",
			method: "AddSubscription",
			call: func(client *Aeron) bool {
				ch := client.AddSubscriptionDeprecated("aeron:ipc?alias=failed-sub", 303)
				value, open := <-ch
				_, stillOpen := <-ch
				return open && value == nil && !stillOpen
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, proxy := newAwaitingIdleTestAeron(t, &recordingMutableIdler{})
			initialErr := errors.New("initial deprecated Add failed")
			reentrantErr := errors.New("reentrant synchronous Add failed")
			proxy.On(test.method, mock.Anything, mock.Anything).Return(int64(0), initialErr).Once()
			proxy.On("AddPublication", mock.Anything, mock.Anything).Return(int64(0), reentrantErr).Once()

			handled := make(chan error, 1)
			client.conductor.errorHandler = func(got error) {
				if !errors.Is(got, initialErr) {
					handled <- fmt.Errorf("error handler got %v, want %v", got, initialErr)
					return
				}
				_, err := client.AddPublication("aeron:ipc?alias=reentrant", 304)
				if !errors.Is(err, reentrantErr) {
					handled <- fmt.Errorf("reentrant Add error=%v want=%v", err, reentrantErr)
					return
				}
				handled <- nil
			}

			completed := make(chan bool, 1)
			go func() { completed <- test.call(client) }()
			select {
			case valid := <-completed:
				if !valid {
					t.Fatal("failed Deprecated Add did not return one nil value and close its channel")
				}
			case <-time.After(time.Second):
				t.Fatal("error handler reentrant Add deadlocked on awaitingLock")
			}
			select {
			case err := <-handled:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("error handler did not complete")
			}

			if !client.awaitingLock.TryLock() {
				t.Fatal("awaitingLock remained held after Deprecated Add error")
			}
			client.awaitingLock.Unlock()
			proxy.AssertExpectations(t)
		})
	}
}
