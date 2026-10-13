package aeron

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/broadcast"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/driver"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type timeoutResources struct {
	cc        *ClientConductor
	proxy     *MockDriverProxy
	broadcast *atomic.Buffer
	pubs      []*Publication
	subs      []*Subscription
	images    []*image
	counters  []*Counter
	unclaimed *logbuffer.LogBuffers
}

func newTimeoutResources(t *testing.T, unclaimedReleaseError error) timeoutResources {
	t.Helper()
	const broadcastCapacity = 1024
	bcast := atomic.MakeBuffer(make([]byte, broadcastCapacity+128))
	receiver, err := broadcast.NewReceiver(bcast)
	require.NoError(t, err)
	meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 256*1024)),
		0, 0, 0, 24*1024, 24*1024, 0)
	proxy := new(MockDriverProxy)
	proxy.On("ClientID").Return(int64(7)).Maybe()
	cc := new(ClientConductor).Init(proxy, broadcast.NewCopyReceiver(receiver),
		time.Hour, time.Hour, time.Hour, time.Hour, meta)
	resources := timeoutResources{cc: cc, proxy: proxy, broadcast: bcast}

	// These real resources represent completed driver readiness notifications.
	cc.pubs = append(cc.pubs, nil, new(publicationStateDefn).Init(Channel, 90, StreamId1, time.Now().UnixNano()))
	cc.subs = append(cc.subs, nil, new(subscriptionStateDefn).Init(Channel, 91, StreamId1, time.Now().UnixNano(), nil, nil))
	cc.counters[92] = nil
	cc.counters[93] = &counterStateDefn{status: RegistrationStatus.AwaitingMediaDriver}
	// A ready publication maps its buffers before the application calls FindPublication.
	_, resources.unclaimed = newClaimTestPublication(t)
	resources.unclaimed.IncRef()
	cc.pubs = append(cc.pubs, &publicationStateDefn{
		regID: 600, status: RegistrationStatus.RegisteredMediaDriver, buffers: resources.unclaimed,
	})
	proxy.On("RemovePublication", int64(600)).Return(unclaimedReleaseError).Once()
	for i := int64(0); i < 2; i++ {
		pub, lb := newClaimTestPublication(t)
		pub.conductor, pub.regID = cc, 100+i
		lb.IncRef()
		cc.pubs = append(cc.pubs, &publicationStateDefn{
			regID: pub.regID, status: RegistrationStatus.RegisteredMediaDriver, buffers: lb, publication: pub,
		})
		proxy.On("RemovePublication", pub.regID).Return(nil).Once()
		resources.pubs = append(resources.pubs, pub)

		_, imageBuffers := newClaimTestPublication(t)
		img := NewImage(SessionId1, 200+i, imageBuffers)
		img.subscriberPosition = NewPosition(cc.counterValuesBuffer, int32(i))
		sub := NewSubscription(cc, Channel, 300+i, StreamId1, -1, nil, nil)
		sub.addImage(img)
		cc.subs = append(cc.subs, &subscriptionStateDefn{
			regID: sub.RegistrationID(), status: RegistrationStatus.RegisteredMediaDriver, subscription: sub,
		})
		proxy.On("RemoveSubscription", sub.RegistrationID()).Return(nil).Once()
		resources.subs = append(resources.subs, sub)
		resources.images = append(resources.images, img)

		counter, err := NewCounter(400+i, cc, int32(i))
		require.NoError(t, err)
		cc.counters[counter.RegistrationId()] = &counterStateDefn{
			status: RegistrationStatus.RegisteredMediaDriver, counter: counter,
		}
		proxy.On("RemoveCounter", counter.RegistrationId()).Return(int64(500+i), nil).Once()
		resources.counters = append(resources.counters, counter)
	}
	return resources
}

func TestClientConductorOwnTimeoutClosesResources(t *testing.T) {
	for _, serviceExpired := range []bool{false, true} {
		name := "heartbeat remains current"
		if serviceExpired {
			name = "heartbeat service timeout follows driver event"
		}
		t.Run(name, func(t *testing.T) {
			r := newTimeoutResources(t, nil)
			var observedErrors []error
			callbackBeforeClose := false
			r.cc.errorHandler = func(err error) {
				observedErrors = append(observedErrors, err)
				if strings.Contains(err.Error(), "OnClientTimeout") {
					callbackBeforeClose = !r.pubs[0].IsClosed() && !r.subs[0].IsClosed() && !r.images[0].IsClosed()
					if serviceExpired {
						r.cc.timeOfLastDoWork = 0
					}
				}
			}
			unavailableAfterError := 0
			for _, sub := range r.subs {
				sub.unavailableImageHandler = func(Image) {
					if len(observedErrors) > 0 {
						unavailableAfterError++
					}
				}
			}
			// One ON_CLIENT_TIMEOUT broadcast record, with an eight-byte client ID.
			r.broadcast.PutInt32(0, 16)
			r.broadcast.PutInt32(4, driver.Events.OnClientTimeout)
			r.broadcast.PutInt64(8, 7)
			r.broadcast.PutInt64(1024, 16)
			r.broadcast.PutInt64(1032, 16)
			require.NoError(t, r.cc.reserveOwner())
			done := make(chan struct{})
			go func() {
				r.cc.run(idlestrategy.Busy{})
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("timeout event deadlocked conductor resource teardown")
			}
			require.NotEmpty(t, observedErrors)
			assert.Contains(t, observedErrors[0].Error(), "OnClientTimeout")
			assert.True(t, callbackBeforeClose, "error callback must precede resource teardown")
			assert.Equal(t, 2, unavailableAfterError)
			assert.False(t, r.cc.running.Get())
			assert.False(t, r.cc.conductorRunning.Get())
			for i := range r.pubs {
				assert.True(t, r.pubs[i].IsClosed(), "publication %d remains open", i)
				assert.True(t, r.subs[i].IsClosed(), "subscription %d remains open", i)
				assert.Zero(t, r.subs[i].ImageCount())
				assert.True(t, r.images[i].IsClosed(), "image %d was not released by deferred cleanup", i)
				assert.True(t, r.counters[i].IsClosed(), "counter %d remains open", i)
			}
			assert.Equal(t, 1, r.unclaimed.IncRef(), "ready publication without FindPublication retained its reference")
			r.unclaimed.DecRef()
			assert.Empty(t, r.cc.lingeringResources, "run must drain resources despite the one-hour linger timeout")
			r.proxy.AssertExpectations(t)
		})
	}
}

func TestClientConductorOtherTimeoutLeavesResourcesActive(t *testing.T) {
	r := newTimeoutResources(t, nil)
	errorsReported := 0
	r.cc.errorHandler = func(error) { errorsReported++ }
	r.cc.OnClientTimeout(8)
	assert.Zero(t, errorsReported)
	assert.True(t, r.cc.running.Get())
	assert.Empty(t, r.cc.lingeringResources)
	for i := range r.pubs {
		assert.False(t, r.pubs[i].IsClosed())
		assert.False(t, r.subs[i].IsClosed())
		assert.Equal(t, 1, r.subs[i].ImageCount())
		assert.False(t, r.images[i].IsClosed())
		assert.False(t, r.counters[i].IsClosed())
	}
	r.cc.closeAllResources(time.Now().UnixNano(), false)
	r.cc.forceCloseResources()
}

func TestClientConductorTimeoutReportsUnfoundPublicationReleaseError(t *testing.T) {
	releaseError := errors.New("driver publication removal failed")
	r := newTimeoutResources(t, releaseError)
	var observedErrors []error
	r.cc.errorHandler = func(err error) { observedErrors = append(observedErrors, err) }
	r.cc.OnClientTimeout(7)
	assert.Contains(t, observedErrors, releaseError)
	for i := range r.pubs {
		assert.True(t, r.pubs[i].IsClosed())
		assert.True(t, r.subs[i].IsClosed())
		assert.True(t, r.counters[i].IsClosed())
	}
	r.cc.forceCloseResources()
	r.proxy.AssertExpectations(t)
}
