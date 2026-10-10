package archive

import (
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/archive/codecs"
)

// Every receiving Archive must use its own decoding policy even after another
// Archive polls with the opposite policy. The packets contain out-of-range
// fields encoded without range checking, so the two policies must differ.
func TestArchiveDecodingUsesOwningRangeChecking(t *testing.T) {
	response := &codecs.ControlResponse{ControlSessionId: math.MinInt64, CorrelationId: 17, Code: codecs.ControlResponseCode.OK}
	signal := &codecs.RecordingSignalEvent{ControlSessionId: 7, CorrelationId: 17, RecordingId: math.MinInt64}
	challenge := &codecs.Challenge{ControlSessionId: math.MinInt64, CorrelationId: 17, EncodedChallenge: []byte("different")}
	descriptor := &codecs.RecordingDescriptor{ControlSessionId: 7, CorrelationId: 17, RecordingId: math.MinInt64}
	subscription := &codecs.RecordingSubscriptionDescriptor{ControlSessionId: 7, CorrelationId: 17, SubscriptionId: math.MinInt64}
	cases := []struct {
		name    string
		packet  encodable
		handler func(*Control, *atomic.Buffer)
	}{
		{"response", response, func(c *Control, b *atomic.Buffer) {
			controlFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"response signal", signal, func(c *Control, b *atomic.Buffer) {
			controlFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"connect", response, func(c *Control, b *atomic.Buffer) {
			ConnectionControlFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"connect challenge", challenge, func(c *Control, b *atomic.Buffer) {
			ConnectionControlFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"error response", response, func(c *Control, b *atomic.Buffer) { c.errorResponseFragmentHandler(b, 0, b.Capacity(), nil) }},
		{"error challenge", challenge, func(c *Control, b *atomic.Buffer) { c.errorResponseFragmentHandler(b, 0, b.Capacity(), nil) }},
		{"error descriptor", descriptor, func(c *Control, b *atomic.Buffer) { c.errorResponseFragmentHandler(b, 0, b.Capacity(), nil) }},
		{"error subscription", subscription, func(c *Control, b *atomic.Buffer) { c.errorResponseFragmentHandler(b, 0, b.Capacity(), nil) }},
		{"error signal", signal, func(c *Control, b *atomic.Buffer) { c.errorResponseFragmentHandler(b, 0, b.Capacity(), nil) }},
		{"poll response", response, func(c *Control, b *atomic.Buffer) { c.onFragment(b, 0, b.Capacity(), nil) }},
		{"poll signal", signal, func(c *Control, b *atomic.Buffer) { c.onFragment(b, 0, b.Capacity(), nil) }},
		{"descriptor", descriptor, func(c *Control, b *atomic.Buffer) {
			DescriptorFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"subscription", subscription, func(c *Control, b *atomic.Buffer) {
			DescriptorFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"descriptor response", response, func(c *Control, b *atomic.Buffer) {
			DescriptorFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
		{"descriptor signal", signal, func(c *Control, b *atomic.Buffer) {
			DescriptorFragmentHandler(&PollContext{c, 17}, b, 0, b.Capacity(), nil)
		}},
	}
	for _, tc := range cases {
		for _, enabled := range []bool{true, false} {
			t.Run(tc.name+policyName(enabled), func(t *testing.T) {
				var decodeErrors []error
				owner := newRangeCheckingControl(enabled, func(err error) { decodeErrors = append(decodeErrors, err) })
				other := newRangeCheckingControl(!enabled, nil)
				correlations.Store(int64(17), owner)
				defer correlations.Delete(int64(17))
				owner.State.state = ControlStateConnectRequestSent
				owner.archive.Options.AuthChallenge = []byte("expected")
				other.Results.IsPollComplete = true
				if n := other.Poll(); n != 0 {
					t.Fatalf("empty subscription returned %d fragments", n)
				}
				tc.handler(owner, encode(t, tc.packet))
				assertRangeCheckingErrors(t, enabled, decodeErrors)
			})
		}
	}
}

func TestRecordingEventsUseOwningRangeChecking(t *testing.T) {
	for _, tc := range []struct {
		name   string
		packet encodable
	}{
		{"started", &codecs.RecordingStarted{RecordingId: math.MinInt64}},
		{"progress", &codecs.RecordingProgress{RecordingId: math.MinInt64}},
		{"stopped", &codecs.RecordingStopped{RecordingId: math.MinInt64}},
	} {
		for _, enabled := range []bool{true, false} {
			t.Run(tc.name+policyName(enabled), func(t *testing.T) {
				var decodeErrors []error
				owner := newRangeCheckingControl(enabled, func(err error) { decodeErrors = append(decodeErrors, err) })
				other := newRangeCheckingControl(!enabled, nil)
				other.Results.IsPollComplete = true
				other.Poll()
				adapter := &RecordingEventsAdapter{archive: owner.archive}
				buffer := encode(t, tc.packet)
				adapter.reFragmentHandler(owner.archive.Listeners, buffer, 0, buffer.Capacity(), nil)
				assertRangeCheckingErrors(t, enabled, decodeErrors)
			})
		}
	}
}

// This exercises the original production writer (Poll) concurrently with a
// different Archive's real response decoder, without a mocked subscription.
func TestArchiveConcurrentPollDoesNotChangeOtherClientDecoding(t *testing.T) {
	owner := newRangeCheckingControl(true, nil)
	other := newRangeCheckingControl(false, nil)
	buffer := encode(t, &codecs.ControlResponse{ControlSessionId: 7, CorrelationId: 17, Code: codecs.ControlResponseCode.OK, RelevantId: 64})
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			other.Results.IsPollComplete = true
			other.Poll()
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			owner.Results.IsPollComplete = false
			owner.onFragment(buffer, 0, buffer.Capacity(), nil)
			if owner.Results.ControlResponse == nil || owner.Results.ControlResponse.RelevantId != 64 {
				t.Error("valid response did not preserve relevant ID")
				return
			}
		}
	}()
	close(start)
	wg.Wait()
}

func newRangeCheckingControl(enabled bool, onError func(error)) *Control {
	c := &Control{
		Subscription: aeron.NewSubscription(nil, "aeron:ipc", 1, 2, 3, nil, nil),
		archive:      &Archive{SessionID: 7, Options: &Options{RangeChecking: enabled}, Listeners: &ArchiveListeners{ErrorListener: onError}},
	}
	c.fragmentAssembler = aeron.NewControlledFragmentAssembler(c.onFragment, aeron.DefaultFragmentAssemblyBufferLength)
	return c
}

func policyName(enabled bool) string {
	if enabled {
		return " checked"
	}
	return " unchecked"
}

func assertRangeCheckingErrors(t *testing.T, enabled bool, observed []error) {
	t.Helper()
	if enabled {
		if len(observed) != 1 || !strings.Contains(observed[0].Error(), "Range check failed") {
			t.Fatalf("checked decoder errors: %v", observed)
		}
	} else if len(observed) != 0 {
		t.Fatalf("unchecked decoder errors: %v", observed)
	}
}
