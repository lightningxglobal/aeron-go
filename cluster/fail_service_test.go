package cluster

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

var errServiceFatalForTest = errors.New("service invariant failed")

func TestFailServiceInCallbackReturnsTheFailureAndClosesOnce(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.service.onStart = func(Cluster) { FailService(errServiceFatalForTest) }
	err := h.agent.StartAndRun()
	var termination *ClusterTermination
	if !errors.As(err, &termination) || termination.Expected || termination.Reclaimed || !errors.Is(err, errServiceFatalForTest) {
		t.Fatalf("StartAndRun = %#v, want a ClusterTermination wrapping the service failure", err)
	}
	// A failure inside OnStart precedes the startup ack: nothing is acked.
	h.assertActions(terminationActions{terminates: 1, acks: 0, aeronCloses: 1, logClosed: true, sessionsClosed: true})
}

func TestFailServiceStopsFurtherServiceDuty(t *testing.T) {
	h := newTerminationHarness(t, true)
	calls := 0
	h.agent.opts.ServiceDutyHook = func() (int, error) {
		calls++
		if calls == 1 {
			FailService(errServiceFatalForTest)
		}
		return 0, nil
	}
	err := h.agent.StartAndRun()
	if !errors.Is(err, errServiceFatalForTest) {
		t.Fatalf("StartAndRun = %v, want the service failure", err)
	}
	if calls != 1 {
		t.Fatalf("ServiceDutyHook calls = %d, want 1 (no duty after FailService)", calls)
	}
	h.assertActions(terminationActions{terminates: 1, acks: startupAcks, aeronCloses: 1, logClosed: true, sessionsClosed: true})
}

func TestFailServiceWithClosedAeronIsRuntimeLoss(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.service.onStart = func(Cluster) {
		h.runtime.closed = true
		FailService(errServiceFatalForTest)
	}
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrAeronClosed) || !errors.Is(err, errServiceFatalForTest) {
		t.Fatalf("StartAndRun = %v, want ErrAeronClosed joined with the service failure", err)
	}
}

func TestAgentTerminationDescribesItsReasonAndError(t *testing.T) {
	sentinel := agentTermination{reason: terminationFailure, err: errServiceFatalForTest}
	if _, ok := any(sentinel).(error); !ok {
		t.Fatalf("agentTermination does not implement error; an escaped panic prints %v", fmt.Sprint(sentinel))
	}
	text := fmt.Sprint(sentinel)
	if !strings.Contains(text, "failure") || !strings.Contains(text, errServiceFatalForTest.Error()) {
		t.Fatalf("agentTermination = %q, want its reason and error", text)
	}
}
