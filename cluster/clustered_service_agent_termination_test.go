package cluster

import (
	"errors"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
)

const terminationCommitRegistration = 77

type terminationRuntime struct {
	closed bool
	closes int
}

func (r *terminationRuntime) IsClosed() bool { return r.closed }
func (r *terminationRuntime) Close() error   { r.closes++; return nil }

type terminationSubscription struct {
	closed bool
	panic  any
}

func (s *terminationSubscription) IsClosed() bool { return s.closed }
func (s *terminationSubscription) Poll(term.FragmentHandler, int) int {
	if s.panic != nil {
		panic(s.panic)
	}
	return 0
}

type terminationService struct {
	snapshotSessionService
	terminates int
	roles      []Role
	onStart    func(Cluster)
}

func (s *terminationService) OnStart(cluster Cluster, _ aeron.Image) {
	if s.onStart != nil {
		s.onStart(cluster)
	}
}
func (s *terminationService) OnTerminate(Cluster)    { s.terminates++ }
func (s *terminationService) OnRoleChange(role Role) { s.roles = append(s.roles, role) }

// terminationImage is an allocation-free log image with a settable
// end-of-stream position.
type terminationImage struct {
	position, join, eos int64
	closed              bool
	closes              int
}

func (i *terminationImage) IsClosed() bool                                 { return i.closed }
func (*terminationImage) Poll(term.FragmentHandler, int) int               { return 0 }
func (*terminationImage) BoundedPoll(term.FragmentHandler, int64, int) int { return 0 }
func (*terminationImage) ControlledPoll(term.ControlledFragmentHandler, int) int {
	return 0
}
func (i *terminationImage) Position() int64                 { return i.position }
func (*terminationImage) IsEndOfStream() bool               { return false }
func (*terminationImage) SessionID() int32                  { return 11 }
func (*terminationImage) CorrelationID() int64              { return 0 }
func (*terminationImage) SubscriptionRegistrationID() int64 { return 0 }
func (*terminationImage) TermBufferLength() int32           { return 64 * 1024 }
func (*terminationImage) ActiveTransportCount() int32       { return 0 }
func (i *terminationImage) Close() error                    { i.closed = true; i.closes++; return nil }
func (i *terminationImage) JoinPosition() int64             { return i.join }
func (i *terminationImage) EndOfStreamPosition() int64      { return i.eos }

type terminationIdler struct {
	t      *testing.T
	idles  int
	onIdle func(int)
}

// idleGuard bounds every harness run so an ignored stop fails instead of hanging.
const idleGuard = 1000000

func (i *terminationIdler) Idle(int) {
	i.idles++
	if i.idles > idleGuard {
		i.t.Fatal("agent did not terminate within the idle guard")
	}
	if i.onIdle != nil {
		i.onIdle(i.idles)
	}
}

type terminationHarness struct {
	t             *testing.T
	agent         *ClusteredServiceAgent
	runtime       *terminationRuntime
	subscription  *terminationSubscription
	service       *terminationService
	image         *terminationImage
	idler         *terminationIdler
	values        *atomic.Buffer
	metadata      *atomic.Buffer
	offers        []uint16
	offerResult   int64
	failAfter     int
	sessionCloses int
}

// newTerminationHarness builds an agent over in-memory counters: a commit
// position counter (id 0) and a fresh-start recovery counter at logPos 100
// (id 1, omitted when withRecovery is false). It starts as a Leader with an
// open log image and one connected client session.
func newTerminationHarness(t *testing.T, withRecovery bool) *terminationHarness {
	t.Helper()
	h := &terminationHarness{t: t, offerResult: 1}
	h.values = atomic.MakeBuffer(make([]byte, counters.CounterLength*4))
	h.metadata = atomic.MakeBuffer(make([]byte, counters.MetadataLength*4))
	h.metadata.PutInt32(0, counters.RecordAllocated)
	h.metadata.PutInt32(counters.TypeIdOffset, commitPosCounterTypeId)
	h.values.PutInt64(counters.RegistrationIdOffset, terminationCommitRegistration)
	h.values.PutInt64(0, 100)
	if withRecovery {
		h.addRecoveryCounter()
	}
	reader := counters.NewReader(h.values, h.metadata)

	h.idler = &terminationIdler{t: t}
	opts := &Options{IdleStrategy: h.idler, Timeout: time.Second, LogFragmentLimit: 10}
	markFile, err := NewClusterMarkFile(filepath.Join(t.TempDir(), "cluster-mark-service-0.dat"))
	if err != nil {
		t.Fatal(err)
	}
	h.runtime = &terminationRuntime{}
	h.subscription = &terminationSubscription{}
	h.service = &terminationService{}
	h.image = &terminationImage{position: 100, join: 0, eos: math.MaxInt64}
	proxy := newConsensusModuleProxy(opts, nil)
	proxy.testOffer = func(buffer *atomic.Buffer, offset, _ int32) int64 {
		h.offers = append(h.offers, buffer.GetUInt16(offset+2))
		if h.failAfter > 0 && len(h.offers) > h.failAfter {
			return aeron.NotConnected
		}
		return h.offerResult
	}
	agent := &ClusteredServiceAgent{
		aeronClient:         &aeron.Aeron{},
		aeronRuntime:        h.runtime,
		opts:                opts,
		proxy:               proxy,
		counters:            reader,
		serviceAdapter:      &serviceAdapter{subscription: h.subscription},
		logAdapter:          &boundedLogAdapter{options: opts, image: h.image, maxLogPosition: math.MaxInt64},
		markFile:            markFile,
		role:                Leader,
		logEos:              h.image,
		activeLogJoined:     true,
		leadershipTermId:    NullValue,
		activeLogSessionId:  11,
		service:             h.service,
		logPosition:         NullPosition,
		terminationPosition: NullPosition,
		sessions:            map[int64]ClientSession{},
		sessionMsgHdrBuffer: atomic.MakeBuffer(make([]byte, 64)),
		clientSessionTestOps: &clientSessionTestOps{
			closePublication: func(*aeron.Publication) error { h.sessionCloses++; return nil },
		},
	}
	agent.serviceAdapter.agent = agent
	agent.logAdapter.agent = agent
	proxy.idleStrategy = agent
	agent.sessions[42] = &containerClientSession{id: 42, agent: agent, response: &aeron.Publication{}}
	h.agent = agent
	return h
}

func (h *terminationHarness) addRecoveryCounter() {
	offset := int32(counters.MetadataLength)
	h.metadata.PutInt32(offset, counters.RecordAllocated)
	h.metadata.PutInt32(offset+counters.TypeIdOffset, recoveryStateCounterTypeId)
	key := offset + counters.KeyOffset
	h.metadata.PutInt64(key, NullValue)
	h.metadata.PutInt64(key+8, 100)
	h.metadata.PutInt64(key+16, 0)
	h.metadata.PutInt32(key+24, 0)
}

func (h *terminationHarness) acks() int {
	count := 0
	for _, templateID := range h.offers {
		if templateID == serviceAckTemplateIdForTest {
			count++
		}
	}
	return count
}

// startupAcks is the ack recoverState sends before the duty loop.
const startupAcks = 1

const serviceAckTemplateIdForTest = 33

type terminationActions struct {
	terminates, acks, aeronCloses int
	logClosed, sessionsClosed     bool
}

func (h *terminationHarness) assertActions(want terminationActions) {
	h.t.Helper()
	got := terminationActions{
		terminates:     h.service.terminates,
		acks:           h.acks(),
		aeronCloses:    h.runtime.closes,
		logClosed:      h.image.closes == 1 && h.agent.logAdapter.image == nil,
		sessionsClosed: h.sessionCloses == 1,
	}
	if got != want {
		h.t.Fatalf("termination actions = %+v, want %+v", got, want)
	}
	if h.image.closes > 1 || h.sessionCloses > 1 {
		h.t.Fatalf("resources released twice: image=%d sessions=%d", h.image.closes, h.sessionCloses)
	}
	if ts := h.agent.markFile.flyweight.ActivityTimestamp.Get(); ts != NullValue {
		h.t.Fatalf("mark file activity = %d, want terminated (%d)", ts, NullValue)
	}
}

func TestStartAndRunStopRequestedReturnsStopAndReleasesOnce(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.service.onStart = func(Cluster) { requestStopForTest(h.agent) }
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrStopRequested) {
		t.Fatalf("StartAndRun = %v, want ErrStopRequested", err)
	}
	h.assertActions(terminationActions{terminates: 1, acks: startupAcks, aeronCloses: 1, logClosed: true, sessionsClosed: true})
}

func TestStopRequestedDuringRecoveryCounterWait(t *testing.T) {
	h := newTerminationHarness(t, false)
	h.idler.onIdle = func(idles int) {
		if idles == 3 {
			requestStopForTest(h.agent)
		}
		if idles > 1000 {
			t.Fatal("recovery wait ignored the stop request")
		}
	}
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrStopRequested) {
		t.Fatalf("StartAndRun = %v, want ErrStopRequested", err)
	}
	if h.idler.idles != 3 {
		t.Fatalf("idles = %d, want the stop observed at the requesting idle", h.idler.idles)
	}
	// The service never started, so OnTerminate is not called.
	h.assertActions(terminationActions{terminates: 0, acks: 0, aeronCloses: 1, logClosed: true, sessionsClosed: true})
}

func TestStopRequestedInsideCallbackThroughClusterIdleStrategy(t *testing.T) {
	h := newTerminationHarness(t, true)
	afterIdle := false
	h.agent.opts.ServiceDutyHook = func() (int, error) {
		requestStopForTest(h.agent)
		h.agent.IdleStrategy().Idle(0)
		afterIdle = true
		return 0, nil
	}
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrStopRequested) || afterIdle {
		t.Fatalf("StartAndRun = %v afterIdle=%t, want ErrStopRequested from the callback idle", err, afterIdle)
	}
	h.assertActions(terminationActions{terminates: 1, acks: startupAcks, aeronCloses: 1, logClosed: true, sessionsClosed: true})
}

func TestStopRequestedWhileProxySendIsBackPressured(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.offerResult = aeron.BackPressured
	h.idler.onIdle = func(idles int) {
		if idles == 5 {
			requestStopForTest(h.agent)
		}
		if idles > 1000 {
			t.Fatal("blocked send ignored the stop request")
		}
	}
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrStopRequested) {
		t.Fatalf("StartAndRun = %v, want ErrStopRequested", err)
	}
	// Recovery set the service active before its ack send blocked.
	h.assertActions(terminationActions{terminates: 1, acks: len(h.offers), aeronCloses: 1, logClosed: true, sessionsClosed: true})
}

func TestTerminationPositionTerminatesWithBoundedAck(t *testing.T) {
	for _, tc := range []struct {
		name     string
		position int64
		expected bool
	}{{"expected", 100, true}, {"unexpected position zero", 0, false}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTerminationHarness(t, true)
			h.failAfter = startupAcks
			h.service.onStart = func(Cluster) { h.agent.onServiceTerminationPosition(tc.position) }
			err := h.agent.StartAndRun()
			var termination *ClusterTermination
			if !errors.As(err, &termination) || termination.Expected != tc.expected || termination.Reclaimed || termination.Err != nil ||
				termination.LogPosition != 100 || termination.TerminationPosition != tc.position {
				t.Fatalf("StartAndRun = %#v, want termination expected=%t", err, tc.expected)
			}
			// One startup ack, then exactly five failing termination ack offers.
			h.assertActions(terminationActions{terminates: 1, acks: startupAcks + terminationAckAttempts, aeronCloses: 1, logClosed: true, sessionsClosed: true})
		})
	}
}

func TestCommitPositionReclaimedTerminates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reclaim func(*terminationHarness)
	}{
		{"reclaimed state", func(h *terminationHarness) { h.metadata.PutInt32(0, counters.RecordReclaimed) }},
		{"reused registration", func(h *terminationHarness) {
			h.values.PutInt64(counters.RegistrationIdOffset, terminationCommitRegistration+1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTerminationHarness(t, true)
			h.service.onStart = func(Cluster) { tc.reclaim(h) }
			err := h.agent.StartAndRun()
			var termination *ClusterTermination
			if !errors.As(err, &termination) || !termination.Reclaimed || termination.Expected || termination.Err != nil {
				t.Fatalf("StartAndRun = %#v, want reclaimed termination", err)
			}
			h.assertActions(terminationActions{terminates: 1, acks: startupAcks, aeronCloses: 1, logClosed: true, sessionsClosed: true})
		})
	}
}

func TestAeronClosedAbortsWithoutTerminateOrRelease(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.service.onStart = func(Cluster) { h.runtime.closed = true }
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrAeronClosed) {
		t.Fatalf("StartAndRun = %v, want ErrAeronClosed", err)
	}
	h.assertActions(terminationActions{terminates: 0, acks: startupAcks, aeronCloses: 1, logClosed: false, sessionsClosed: false})
}

func TestServiceSubscriptionClosedTerminates(t *testing.T) {
	t.Run("aeron open", func(t *testing.T) {
		h := newTerminationHarness(t, true)
		h.service.onStart = func(Cluster) { h.subscription.closed = true }
		err := h.agent.StartAndRun()
		var termination *ClusterTermination
		if !errors.As(err, &termination) || termination.Expected || termination.Reclaimed || !errors.Is(err, errServiceSubscriptionClosed) {
			t.Fatalf("StartAndRun = %#v, want subscription-closed failure", err)
		}
		h.assertActions(terminationActions{terminates: 1, acks: startupAcks, aeronCloses: 1, logClosed: true, sessionsClosed: true})
	})
	t.Run("aeron closed", func(t *testing.T) {
		h := newTerminationHarness(t, true)
		h.subscription.closed = true
		agent := h.agent
		// The subscription check is reached directly, as from a service poll.
		agent.isServiceActive = true
		h.runtime.closed = true
		err := func() (err error) {
			defer func() { err = agent.finish(err, recover()) }()
			agent.serviceAdapter.poll()
			return nil
		}()
		if !errors.Is(err, ErrAeronClosed) {
			t.Fatalf("closed subscription with closed Aeron = %v, want ErrAeronClosed", err)
		}
	})
}

func TestRunErrorIsClassifiedByVisibleRuntimeLoss(t *testing.T) {
	hookErr := errors.New("event transport failed")
	for _, tc := range []struct {
		name   string
		lose   func(*terminationHarness)
		expect func(error) bool
	}{
		{"runtime alive", func(*terminationHarness) {}, func(err error) bool {
			var termination *ClusterTermination
			return errors.Is(err, hookErr) && !errors.Is(err, ErrAeronClosed) && !errors.As(err, &termination)
		}},
		{"aeron closed", func(h *terminationHarness) { h.runtime.closed = true }, func(err error) bool {
			return errors.Is(err, hookErr) && errors.Is(err, ErrAeronClosed)
		}},
		{"commit reclaimed", func(h *terminationHarness) { h.metadata.PutInt32(0, counters.RecordReclaimed) }, func(err error) bool {
			var termination *ClusterTermination
			return errors.Is(err, hookErr) && errors.As(err, &termination) && termination.Reclaimed
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTerminationHarness(t, true)
			h.agent.opts.ServiceDutyHook = func() (int, error) {
				tc.lose(h)
				return 0, hookErr
			}
			if err := h.agent.StartAndRun(); !tc.expect(err) {
				t.Fatalf("StartAndRun = %v", err)
			}
			if h.runtime.closes != 1 {
				t.Fatalf("aeron closes = %d, want 1", h.runtime.closes)
			}
		})
	}
}

func TestForeignPanicIsNotRecovered(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.agent.opts.ServiceDutyHook = func() (int, error) { panic("service bug") }
	defer func() {
		if recovered := recover(); recovered != "service bug" {
			t.Fatalf("recovered %v, want the original panic", recovered)
		}
		if h.runtime.closes != 1 {
			t.Fatalf("aeron closes = %d, want 1", h.runtime.closes)
		}
	}()
	_ = h.agent.StartAndRun()
	t.Fatal("foreign panic was swallowed")
}

func TestIncompatibleLogAppVersionTerminatesInsteadOfPanicking(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.agent.opts.AppVersion = 1 << 16
	agent := h.agent
	err := func() (err error) {
		defer func() { err = agent.finish(err, recover()) }()
		agent.onNewLeadershipTermEvent(1, 0, 0, 0, 0, 0, 0, 2<<16)
		return nil
	}()
	var termination *ClusterTermination
	if !errors.As(err, &termination) || termination.Err == nil || termination.Expected {
		t.Fatalf("incompatible version = %#v, want failure termination", err)
	}
}

// F1: the driver marks a counter allocated before it writes the registration
// id; an id of 0 must be waited out, not captured.
func TestCommitPositionRegistrationIDZeroIsNotReady(t *testing.T) {
	h := newTerminationHarness(t, true)
	h.values.PutInt64(counters.RegistrationIdOffset, 0)
	h.idler.onIdle = func(idles int) {
		if idles == 3 {
			h.values.PutInt64(counters.RegistrationIdOffset, terminationCommitRegistration)
		}
	}
	// Stop only after several slow ticks have compared the registration id.
	var first time.Time
	h.agent.opts.ServiceDutyHook = func() (int, error) {
		if first.IsZero() {
			first = time.Now()
		}
		if time.Since(first) > 10*time.Millisecond {
			requestStopForTest(h.agent)
		}
		return 0, nil
	}
	err := h.agent.StartAndRun()
	if !errors.Is(err, ErrStopRequested) {
		t.Fatalf("StartAndRun = %v, want ErrStopRequested (no false reclamation)", err)
	}
	if h.agent.commitPosition.RegistrationId != terminationCommitRegistration || h.idler.idles < 3 {
		t.Fatalf("captured registration %d after %d idles, want %d once written",
			h.agent.commitPosition.RegistrationId, h.idler.idles, terminationCommitRegistration)
	}
}

func doWorkHarness(t *testing.T) *terminationHarness {
	t.Helper()
	h := newTerminationHarness(t, true)
	commit, err := counters.NewReadableRegisteredCounter(h.agent.counters, terminationCommitRegistration, 0)
	if err != nil {
		t.Fatal(err)
	}
	h.agent.commitPosition = commit
	h.agent.isServiceActive = true
	return h
}

func TestDoWorkTerminationClosesThenPanicsWithTheClassifiedError(t *testing.T) {
	h := doWorkHarness(t)
	requestStopForTest(h.agent)
	defer func() {
		recovered := recover()
		if err, ok := recovered.(error); !ok || !errors.Is(err, ErrStopRequested) {
			t.Fatalf("DoWork panic = %#v, want ErrStopRequested", recovered)
		}
		if _, sentinel := recovered.(agentTermination); sentinel {
			t.Fatal("DoWork leaked the private sentinel")
		}
		h.assertActions(terminationActions{terminates: 1, acks: 0, aeronCloses: 1, logClosed: true, sessionsClosed: true})
	}()
	h.agent.DoWork()
	t.Fatal("DoWork returned after a stop request")
}

func TestDoWorkReRaisesForeignPanicsAfterClosing(t *testing.T) {
	h := doWorkHarness(t)
	h.subscription.panic = "service bug"
	defer func() {
		if recovered := recover(); recovered != "service bug" {
			t.Fatalf("DoWork panic = %#v, want the original panic", recovered)
		}
		if h.runtime.closes != 1 {
			t.Fatalf("aeron closes = %d, want 1", h.runtime.closes)
		}
	}()
	h.agent.DoWork()
	t.Fatal("DoWork swallowed a foreign panic")
}
