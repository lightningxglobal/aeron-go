package cluster

import (
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
)

type joinedTestImage struct {
	*aeron.MockImage
	join int64
}

func (i *joinedTestImage) JoinPosition() int64 { return i.join }

func serviceProgressImage(join, consumed int64) *joinedTestImage {
	image := &aeron.MockImage{}
	image.On("Position").Return(consumed)
	return &joinedTestImage{MockImage: image, join: join}
}

func TestServiceProgressRequiresRecoveryJoinAndOneCommitSample(t *testing.T) {
	image := serviceProgressImage(100, 120)
	agent := &ClusteredServiceAgent{
		logAdapter:         &boundedLogAdapter{image: image},
		role:               Follower,
		memberId:           2,
		leadershipTermId:   7,
		activeLogSessionId: 11,
		logPosition:        112,
	}

	fresh := agent.serviceProgress(120)
	if fresh.CaughtUp || fresh.RecoveryComplete || fresh.ActiveLogJoined {
		t.Fatalf("fresh progress unexpectedly ready: %+v", fresh)
	}
	agent.recoveryComplete = true
	if progress := agent.serviceProgress(120); progress.CaughtUp {
		t.Fatalf("recovered service without active log is caught up: %+v", progress)
	}
	agent.activeLogJoined = true
	progress := agent.serviceProgress(120)
	if !progress.CaughtUp || progress.Role != Follower || progress.MemberID != 2 || progress.LeadershipTermID != 7 || progress.ActiveLogSessionID != 11 || progress.JoinPosition != 100 || progress.ConsumedPosition != 120 || progress.CommitPosition != 120 || progress.AppliedLogPosition != 112 {
		t.Fatalf("initial follower progress = %+v", progress)
	}
	if progress = agent.serviceProgress(128); progress.CaughtUp {
		t.Fatalf("commit advance did not withdraw readiness: %+v", progress)
	}
	image.MockImage.ExpectedCalls = nil
	image.On("Position").Return(int64(128))
	if progress = agent.serviceProgress(128); !progress.CaughtUp {
		t.Fatalf("consumed commit was not caught up: %+v", progress)
	}
	if progress = agent.serviceProgress(99); progress.CaughtUp {
		t.Fatalf("commit before join was accepted: %+v", progress)
	}
}

func TestPublicServiceProgressReadsTheCurrentCommitCounter(t *testing.T) {
	values := atomic.MakeBuffer(make([]byte, counters.CounterLength*2))
	metadata := atomic.MakeBuffer(make([]byte, counters.MetadataLength*2))
	reader := counters.NewReader(values, metadata)
	commit, err := counters.NewReadableCounter(reader, 0)
	if err != nil {
		t.Fatal(err)
	}
	values.PutInt64(0, 120)
	agent := &ClusteredServiceAgent{
		logAdapter:       &boundedLogAdapter{image: serviceProgressImage(100, 120)},
		commitPosition:   commit,
		recoveryComplete: true,
		activeLogJoined:  true,
	}
	if progress := agent.ServiceProgress(); !progress.CaughtUp || progress.CommitPosition != 120 {
		t.Fatalf("public progress = %+v", progress)
	}
	hookCalls := 0
	agent.opts = &Options{ServiceDutyHook: func() (int, error) {
		hookCalls++
		if progress := agent.ServiceProgress(); !progress.CaughtUp || progress.ConsumedPosition != 120 {
			t.Fatalf("duty hook progress = %+v", progress)
		}
		return 1, nil
	}}
	if work, err := agent.afterDuty(2); err != nil || work != 3 || hookCalls != 1 {
		t.Fatalf("duty hook = (%d, %v, calls=%d)", work, err, hookCalls)
	}
}

func TestPendingActiveLogJoinFailurePropagatesAndRetainsTheEvent(t *testing.T) {
	event := &activeLogEvent{logPosition: 100, logSessionId: 11, logStreamId: 12, logChannel: "aeron:ipc"}
	closed := 0
	agent := &ClusteredServiceAgent{
		activeLogEvent: event,
		logAdapter:     &boundedLogAdapter{},
		logPosition:    100,
		activeLogTestOps: &activeLogTestOps{
			addSubscription: func(string, int32) (*aeron.Subscription, error) { return &aeron.Subscription{}, nil },
			awaitImage: func(int32, *aeron.Subscription) aeron.Image {
				return serviceProgressImage(101, 192)
			},
			closeSubscription: func(*aeron.Subscription) error { closed++; return nil },
		},
	}
	if err := agent.processPendingActiveLog(); err == nil {
		t.Fatal("pending join continuity failure was swallowed")
	}
	if agent.activeLogEvent != event || closed != 1 {
		t.Fatalf("failed pending join: retained=%v closed=%d", agent.activeLogEvent == event, closed)
	}
}

func TestServiceProgressCloseAndRejoinWithdrawsUntilRestartTailCaughtUp(t *testing.T) {
	first := serviceProgressImage(100, 120)
	first.On("Close").Return(nil)
	agent := &ClusteredServiceAgent{
		logAdapter:         &boundedLogAdapter{image: first},
		service:            &closeLogJoinService{},
		role:               Leader,
		recoveryComplete:   true,
		activeLogJoined:    true,
		activeLogSessionId: 10,
		logPosition:        120,
	}
	if progress := agent.serviceProgress(120); !progress.CaughtUp {
		t.Fatalf("leader was not initially caught up: %+v", progress)
	}
	agent.closeLog()
	if progress := agent.serviceProgress(120); progress.CaughtUp || progress.ActiveLogJoined || progress.ActiveLogSessionID != int32(NullValue) {
		t.Fatalf("closed log retained readiness: %+v", progress)
	}

	restarted := serviceProgressImage(120, 120)
	agent.logAdapter.image = restarted
	agent.activeLogJoined = true
	agent.activeLogSessionId = 12
	if progress := agent.serviceProgress(128); progress.CaughtUp {
		t.Fatalf("restart tail was ready before consumption: %+v", progress)
	}
	restarted.MockImage.ExpectedCalls = nil
	restarted.On("Position").Return(int64(128))
	if progress := agent.serviceProgress(128); !progress.CaughtUp || progress.ActiveLogSessionID != 12 {
		t.Fatalf("restart tail did not become ready: %+v", progress)
	}
}

func TestServiceProgressLifecycleTransitionsAreFailClosed(t *testing.T) {
	agent := &ClusteredServiceAgent{leadershipTermId: NullValue, activeLogSessionId: int32(NullValue)}
	agent.completeRecovery(3)
	if !agent.recoveryComplete || agent.leadershipTermId != 3 {
		t.Fatalf("recovery transition failed: %+v", agent.serviceProgress(0))
	}
	agent.completeActiveLogJoin(11)
	if !agent.activeLogJoined || agent.activeLogSessionId != 11 {
		t.Fatalf("join transition failed: %+v", agent.serviceProgress(0))
	}
	agent.recordLeadershipTerm(4)
	if agent.leadershipTermId != 4 {
		t.Fatalf("leadership term = %d, want 4", agent.leadershipTermId)
	}
	agent.beginActiveLogJoin()
	if agent.activeLogJoined || agent.activeLogSessionId != int32(NullValue) || !agent.recoveryComplete {
		t.Fatalf("election join did not withdraw only active log: %+v", agent.serviceProgress(0))
	}
	agent.completeActiveLogJoin(12)
	agent.withdrawActiveLog(true)
	if agent.activeLogJoined || agent.recoveryComplete || agent.activeLogSessionId != int32(NullValue) {
		t.Fatalf("termination retained progress: %+v", agent.serviceProgress(0))
	}
}

func TestActiveLogContinuityUsesImmutableJoinPosition(t *testing.T) {
	image := serviceProgressImage(100, 192)
	event := &activeLogEvent{logPosition: 100}
	if err := validateActiveLogJoin(image, event, 100); err != nil {
		t.Fatalf("advanced image with exact join position rejected: %v", err)
	}
	image.join = 101
	if err := validateActiveLogJoin(image, event, 100); err == nil {
		t.Fatal("mismatched image join position accepted")
	}
	event.logPosition = 99
	image.join = 100
	if err := validateActiveLogJoin(image, event, 100); err == nil {
		t.Fatal("mismatched join event position accepted")
	}
}

func TestServiceProgressPolledLimitIsBoundToTheRoundTermAndLog(t *testing.T) {
	image := serviceProgressImage(100, 120)
	agent := &ClusteredServiceAgent{
		logAdapter:         &boundedLogAdapter{image: image},
		role:               Leader,
		leadershipTermId:   7,
		activeLogSessionId: 11,
		recoveryComplete:   true,
		activeLogJoined:    true,
	}
	if got := agent.serviceProgress(120).PolledLimit; got != NullPosition {
		t.Fatalf("PolledLimit before any poll = %d", got)
	}
	agent.polled = polledLimit{valid: true, limit: 120, sessionID: 11, termID: 7}
	// The commit tail moved during the poll: CaughtUp is withdrawn, PolledLimit still says
	// the round read everything it was given.
	progress := agent.serviceProgress(128)
	if progress.CaughtUp || progress.PolledLimit != 120 || progress.ConsumedPosition != 120 {
		t.Fatalf("commit tail moved in the round: %+v", progress)
	}
	for name, mutate := range map[string]func(){
		"term changed":       func() { agent.leadershipTermId = 8 },
		"log session change": func() { agent.activeLogSessionId = 12 },
		"log withdrawn":      func() { agent.activeLogJoined = false },
		"log closed":         func() { agent.logAdapter.image = nil },
	} {
		term, session, joined, adapter := agent.leadershipTermId, agent.activeLogSessionId, agent.activeLogJoined, agent.logAdapter
		image := agent.logAdapter.image
		mutate()
		if got := agent.serviceProgress(128).PolledLimit; got != NullPosition {
			t.Fatalf("%s: PolledLimit = %d, want NullPosition", name, got)
		}
		agent.leadershipTermId, agent.activeLogSessionId, agent.activeLogJoined, agent.logAdapter = term, session, joined, adapter
		adapter.image = image
	}
	agent.polled = polledLimit{}
	if got := agent.serviceProgress(128).PolledLimit; got != NullPosition {
		t.Fatalf("PolledLimit after a round without a poll = %d", got)
	}
}
