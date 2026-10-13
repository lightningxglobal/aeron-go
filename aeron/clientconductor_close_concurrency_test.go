package aeron

import (
	"errors"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/stretchr/testify/mock"
	"sync"
	"testing"
	"time"
)

// This investigation-only test uses unknown IDs to isolate registry access
// from mmap, real MediaDriver processes, and resource-specific Close methods.
func TestClientConductorCloseUnknownDriverCallbacks(t *testing.T) {
	callbacks := []struct {
		name string
		call func(*ClientConductor)
	}{
		{"publication", func(cc *ClientConductor) { cc.OnNewPublication(1, 1, 0, 0, "unused", 99, 99) }},
		{"subscription", func(cc *ClientConductor) { cc.OnSubscriptionReady(99, 0) }},
		{"counter", func(cc *ClientConductor) { cc.OnAvailableCounter(99, 0) }},
		{"error", func(cc *ClientConductor) { cc.OnErrorResponse(99, 1, "unknown registration") }},
	}
	for _, cb := range callbacks {
		t.Run(cb.name, func(t *testing.T) {
			meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 256*1024)), 0, 0, 0, 24*1024, 24*1024, 0)
			proxy := new(MockDriverProxy)
			proxy.On("ClientClose").Return(nil).Once()
			cc := new(ClientConductor).Init(proxy, nil, time.Hour, time.Hour, time.Hour, time.Hour, meta)
			begin := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(3)
			go func() {
				defer wg.Done()
				<-begin
				for i := 0; i < 1000; i++ {
					cb.call(cc)
				}
			}()
			go func() {
				defer wg.Done()
				<-begin
				if err := cc.Close(); err != nil {
					t.Error(err)
				}
			}()
			go func() {
				defer wg.Done()
				<-begin
				if err := cc.Close(); err != nil {
					t.Error(err)
				}
			}()
			close(begin)
			wg.Wait()
			proxy.AssertExpectations(t)
		})
	}
}

func TestClientConductorCloseWaitsForAdminLock(t *testing.T) {
	proxy := new(MockDriverProxy)
	proxy.On("ClientClose").Return(nil).Once()
	meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 256*1024)), 0, 0, 0, 24*1024, 24*1024, 0)
	cc := new(ClientConductor).Init(proxy, nil, time.Hour, time.Hour, time.Hour, time.Hour, meta)
	cc.adminLock.Lock()
	done := make(chan error, 1)
	go func() { done <- cc.Close() }()
	select {
	case err := <-done:
		cc.adminLock.Unlock()
		t.Fatalf("Close completed while adminLock held: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cc.adminLock.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not finish after releasing adminLock")
	}
}

// closeTestImage keeps physical release observable without mapping thousands of files.
type closeTestImage struct {
	Image
	id         int64
	closes     int
	closeError error
	onClose    func()
}

func (i *closeTestImage) CorrelationID() int64 { return i.id }
func (i *closeTestImage) Close() error {
	i.closes++
	if i.onClose != nil {
		i.onClose()
	}
	return i.closeError
}
func (i *closeTestImage) IsClosed() bool { return i.closes != 0 }

func newCloseTestConductor(t *testing.T) (*ClientConductor, *MockDriverProxy) {
	t.Helper()
	meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 256*1024)), 0, 0, 0, 24*1024, 24*1024, 0)
	proxy := new(MockDriverProxy)
	cc := new(ClientConductor).Init(proxy, nil, time.Hour, time.Hour, time.Hour, time.Hour, meta)
	cc.errorHandler = func(error) {}
	return cc, proxy
}
func addCloseTestSubscription(cc *ClientConductor, p *MockDriverProxy, id int64, n int, handler UnavailableImageHandler, removeError error) (*Subscription, []*closeTestImage) {
	sub := NewSubscription(cc, "aeron:ipc", id, 1, -1, nil, handler)
	images := make([]*closeTestImage, n)
	for i := range images {
		images[i] = &closeTestImage{id: id*10000 + int64(i)}
		sub.addImage(images[i])
	}
	cc.subs = append(cc.subs, &subscriptionStateDefn{regID: id, status: RegistrationStatus.RegisteredMediaDriver, subscription: sub})
	p.On("RemoveSubscription", id).Return(removeError).Once()
	return sub, images
}
func closeTestWait(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("operation did not complete")
	}
}
func closeTestAsync(f func()) <-chan struct{} {
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	return done
}

func TestSubscriptionPublishedImagesRemainImmutable(t *testing.T) {
	sub := NewSubscription(nil, "", 1, 1, -1, nil, nil)
	a, b, c := &closeTestImage{id: 1}, &closeTestImage{id: 2}, &closeTestImage{id: 3}
	sub.images.Set([]Image{a, b, c})
	old := sub.images.Get()
	sub.removeImage(1)
	sub.addImage(&closeTestImage{id: 4})
	if old[0] != a || old[1] != b || old[2] != c {
		t.Fatal("published image snapshot was mutated")
	}
}
func TestSubscriptionCloseRetainsImagesUntilAdminLock(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	sub, images := addCloseTestSubscription(cc, p, 1, 2, nil, nil)
	cc.adminLock.Lock()
	started := make(chan struct{})
	done := closeTestAsync(func() { close(started); _ = sub.Close() })
	<-started
	select {
	case <-done:
		t.Error("Close passed held admin lock")
	case <-time.After(30 * time.Millisecond):
	}
	if sub.ImageCount() != 2 {
		t.Error("Close transferred images before acquiring admin lock")
	}
	cc.adminLock.Unlock()
	closeTestWait(t, done)
	cc.forceCloseResources()
	for _, i := range images {
		if i.closes != 1 {
			t.Errorf("image closes=%d", i.closes)
		}
	}
}
func TestClientConductorNeverStartedCloseDrainsResources(t *testing.T) {
	r := newTimeoutResources(t, nil)
	r.proxy.On("ClientClose").Return(nil).Once()
	if err := r.cc.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range r.images {
		if !r.images[i].IsClosed() {
			t.Error("image not drained")
		}
		if !r.pubs[i].IsClosed() || !r.subs[i].IsClosed() || !r.counters[i].IsClosed() {
			t.Error("handle remains open")
		}
	}
	if len(r.cc.lingeringResources) != 0 {
		t.Error("linger not drained")
	}
	r.proxy.AssertExpectations(t)
}
func TestClientConductorUnavailableHandlerCanReenter(t *testing.T) {
	for _, source := range []string{"release", "event", "client"} {
		t.Run(source, func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			called := false
			sub, images := addCloseTestSubscription(cc, p, 1, 1, func(Image) { _, _ = cc.FindSubscription(99); called = true }, nil)
			p.On("ClientClose").Return(nil).Once()
			done := closeTestAsync(func() {
				switch source {
				case "release":
					_ = sub.Close()
				case "event":
					cc.OnUnavailableImage(images[0].id, 1)
				case "client":
					_ = cc.Close()
				}
			})
			closeTestWait(t, done)
			if !called {
				t.Error("handler not called")
			}
			_ = cc.Close()
			if images[0].closes != 1 {
				t.Error("image not closed exactly once")
			}
		})
	}
}
func TestClientConductorCloseMoreThanLingerCapacity(t *testing.T) {
	for _, source := range []string{"external", "release", "timeout"} {
		t.Run(source, func(t *testing.T) {
			cc, p := newCloseTestConductor(t)
			sub, images := addCloseTestSubscription(cc, p, 1, 2050, nil, nil)
			p.On("ClientClose").Return(nil).Maybe()
			p.On("ClientID").Return(int64(7))
			closeTestWait(t, closeTestAsync(func() {
				switch source {
				case "release":
					_ = sub.Close()
				case "timeout":
					cc.OnClientTimeout(7)
				}
				_ = cc.Close()
			}))
			for _, i := range images {
				if i.closes != 1 {
					t.Fatalf("image %d closes=%d", i.id, i.closes)
				}
			}
		})
	}
}
func TestClientConductorConcurrentCloseFinalizesOnce(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	p.On("ClientClose").Run(func(mock.Arguments) { close(entered); <-resume }).Return(nil).Once()
	first := closeTestAsync(func() { _ = cc.Close() })
	<-entered
	second := closeTestAsync(func() { _ = cc.Close() })
	select {
	case <-second:
		t.Error("second Close returned before ClientClose completed")
	case <-time.After(30 * time.Millisecond):
	}
	close(resume)
	closeTestWait(t, first)
	closeTestWait(t, second)
	p.AssertExpectations(t)
}
func TestClientConductorCallbackPanicStillFinalizes(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	sentinel := errors.New("handler panic")
	_, images := addCloseTestSubscription(cc, p, 1, 2, func(Image) { panic(sentinel) }, nil)
	p.On("ClientClose").Return(nil).Once()
	func() {
		defer func() {
			if recover() != sentinel {
				t.Error("original panic lost")
			}
		}()
		_ = cc.Close()
	}()
	_ = cc.Close()
	p.AssertExpectations(t)
	for _, i := range images {
		if i.closes != 1 {
			t.Errorf("image closes=%d", i.closes)
		}
	}
}
func TestClientConductorRejectsRegistrationAfterClose(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	p.On("ClientClose").Return(nil).Once()
	_ = cc.Close()
	p.On("AddPublication", mock.Anything, mock.Anything).Return(int64(1), nil)
	if _, err := cc.AddPublication("aeron:ipc", 1); err == nil {
		t.Fatal("closed conductor accepted registration")
	}
}

func TestClientConductorLegacyReleaseSubscriptionRetainsImages(t *testing.T) {
	cc, p := newCloseTestConductor(t)
	sub, images := addCloseTestSubscription(cc, p, 1, 2, nil, nil)
	detached := sub.images.Empty()
	if err := cc.releaseSubscription(1, detached); err != nil {
		t.Fatal(err)
	}
	cc.forceCloseResources()
	for _, image := range images {
		if image.closes != 1 {
			t.Error("legacy release lost detached image")
		}
	}
}
