package cluster

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestSnapshotRestoreExposesSessionsToServiceOnStart(t *testing.T) {
	marshaller := codecs.NewSbeGoMarshaller()
	begin, err := codecs.SnapshotMarkerPacket(marshaller, true, snapshotTypeId, 0, 0, 0, codecs.SnapshotMark.BEGIN, codecs.ClusterTimeUnit.MILLIS, 0)
	frames := [][]byte{snapshotFrame(t, begin, err)}
	first, err := codecs.ClientSessionPacket(marshaller, true, 41, 104, []byte("aeron:ipc"), []byte("first"))
	frames = append(frames, snapshotFrame(t, first, err))
	second, err := codecs.ClientSessionPacket(marshaller, true, 7, 104, []byte("aeron:ipc"), []byte("second"))
	frames = append(frames, snapshotFrame(t, second, err))
	end, err := codecs.SnapshotMarkerPacket(marshaller, true, snapshotTypeId, 0, 0, 0, codecs.SnapshotMark.END, codecs.ClusterTimeUnit.MILLIS, 0)
	frames = append(frames, snapshotFrame(t, end, err))
	service := &snapshotSessionService{}
	adds := 0
	agent := &ClusteredServiceAgent{
		opts:     &Options{IdleStrategy: idlestrategy.Busy{}, AppVersion: 0},
		service:  service,
		sessions: make(map[int64]ClientSession),
		clientSessionTestOps: &clientSessionTestOps{
			addPublication: func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
				adds++
				return &aeron.Publication{}, nil
			},
		},
	}

	if err := agent.replaySnapshot(&snapshotTestImage{frames: frames}); err != nil {
		t.Fatalf("restore snapshot: %v", err)
	}
	if service.sessionOpenCalls != 0 {
		t.Fatalf("OnSessionOpen calls = %d, want 0 for restored sessions", service.sessionOpenCalls)
	}
	if len(service.sessionsAtStart) != 2 || !service.sessionsAtStart[7] || !service.sessionsAtStart[41] {
		t.Fatalf("sessions visible in OnStart = %v, want ids 7 and 41", service.sessionsAtStart)
	}
	if adds != 0 {
		t.Fatalf("snapshot restore publication adds = %d, want 0", adds)
	}
}

func TestClusteredServiceAgentSessionOpenConnectsOnlyAsLeader(t *testing.T) {
	for _, role := range []Role{Follower, Leader} {
		t.Run(fmt.Sprint(role), func(t *testing.T) {
			adds := 0
			agent := newSessionLifecycleAgent(role, &clientSessionTestOps{
				addPublication: func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
					adds++
					return &aeron.Publication{}, nil
				},
			})

			if err := agent.onSessionOpen(1, 10, 7, 20, 104, "aeron:ipc", nil); err != nil {
				t.Fatalf("open session: %v", err)
			}
			wantAdds := 0
			if role == Leader {
				wantAdds = 1
			}
			if adds != wantAdds {
				t.Fatalf("publication adds = %d, want %d for %v", adds, wantAdds, role)
			}
		})
	}
}

func TestClusteredServiceAgentRoleLifecycleManagesSessionPublications(t *testing.T) {
	adds := 0
	closes := 0
	agent := newSessionLifecycleAgent(Follower, &clientSessionTestOps{
		addPublication: func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
			adds++
			return &aeron.Publication{}, nil
		},
		closePublication: func(*aeron.Publication) error {
			closes++
			return nil
		},
	})
	for _, id := range []int64{7, 41} {
		session, err := newContainerClientSession(id, 104, "aeron:ipc", nil, agent)
		if err != nil {
			t.Fatalf("new session %d: %v", id, err)
		}
		agent.sessions[id] = session
	}

	if err := agent.onActiveLogJoined(Leader, false); err != nil {
		t.Fatalf("leader activation: %v", err)
	}
	if err := agent.onActiveLogJoined(Leader, false); err != nil {
		t.Fatalf("repeated leader activation: %v", err)
	}
	if adds != 2 || closes != 0 {
		t.Fatalf("leader activation: adds = %d, closes = %d; want 2, 0", adds, closes)
	}

	if err := agent.onActiveLogJoined(Follower, false); err != nil {
		t.Fatalf("demotion: %v", err)
	}
	if err := agent.onActiveLogJoined(Follower, false); err != nil {
		t.Fatalf("repeated demotion: %v", err)
	}
	if adds != 2 || closes != 2 {
		t.Fatalf("demotion: adds = %d, closes = %d; want 2, 2", adds, closes)
	}

	if err := agent.onActiveLogJoined(Leader, false); err != nil {
		t.Fatalf("leader reactivation: %v", err)
	}
	if adds != 4 || closes != 2 {
		t.Fatalf("reactivation: adds = %d, closes = %d; want 4, 2", adds, closes)
	}
}

func TestClusteredServiceAgentSessionCloseDisconnectsPublication(t *testing.T) {
	closes := 0
	agent := newSessionLifecycleAgent(Leader, &clientSessionTestOps{
		addPublication: func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
			return &aeron.Publication{}, nil
		},
		closePublication: func(*aeron.Publication) error {
			closes++
			return nil
		},
	})
	if err := agent.onSessionOpen(1, 10, 7, 20, 104, "aeron:ipc", nil); err != nil {
		t.Fatalf("open session: %v", err)
	}

	agent.onSessionClose(1, 11, 7, 21, codecs.CloseReason.CLIENT_ACTION)
	if closes != 1 {
		t.Fatalf("publication closes = %d, want 1", closes)
	}
}

func TestClusteredServiceAgentSessionPublicationsDisconnectOnClose(t *testing.T) {
	closes := 0
	agent := newSessionLifecycleAgent(Leader, &clientSessionTestOps{
		closePublication: func(*aeron.Publication) error {
			closes++
			return nil
		},
	})
	agent.sessions[7] = &containerClientSession{id: 7, agent: agent, response: &aeron.Publication{}}
	agent.sessions[41] = &containerClientSession{id: 41, agent: agent, response: &aeron.Publication{}}

	agent.onClose(terminationFailure)
	agent.onClose(terminationFailure)
	if closes != 2 {
		t.Fatalf("publication closes = %d, want 2", closes)
	}
}

func newSessionLifecycleAgent(role Role, ops *clientSessionTestOps) *ClusteredServiceAgent {
	return &ClusteredServiceAgent{
		aeronClient:          &aeron.Aeron{},
		role:                 role,
		service:              &snapshotSessionService{},
		sessions:             make(map[int64]ClientSession),
		clientSessionTestOps: ops,
	}
}

func TestForEachClientSessionStopsWhenVisitorReturnsFalse(t *testing.T) {
	agent := &ClusteredServiceAgent{sessions: make(map[int64]ClientSession)}
	agent.addSessionFromSnapshot(&containerClientSession{id: 1})
	agent.addSessionFromSnapshot(&containerClientSession{id: 2})

	visits := 0
	agent.ForEachClientSession(func(ClientSession) bool {
		visits++
		return false
	})

	if visits != 1 {
		t.Fatalf("visitor calls = %d, want 1", visits)
	}
}

func TestForEachClientSessionVisitsSessionsInAscendingIDOrder(t *testing.T) {
	for _, insertionOrder := range [][]int64{
		{41, 7, 23},
		{23, 41, 7},
	} {
		agent := &ClusteredServiceAgent{sessions: make(map[int64]ClientSession)}
		for _, id := range insertionOrder {
			agent.addSessionFromSnapshot(&containerClientSession{id: id})
		}

		var visited []int64
		agent.ForEachClientSession(func(session ClientSession) bool {
			visited = append(visited, session.Id())
			return true
		})

		want := []int64{7, 23, 41}
		if !reflect.DeepEqual(visited, want) {
			t.Fatalf("insertion order %v: visited session IDs = %v, want %v", insertionOrder, visited, want)
		}
	}
}

func snapshotFrame(t *testing.T, frame []byte, err error) []byte {
	t.Helper()
	if err != nil {
		t.Fatalf("encode snapshot frame: %v", err)
	}
	return frame
}

type snapshotTestImage struct {
	frames [][]byte
	next   int
}

func (i *snapshotTestImage) Poll(handler term.FragmentHandler, fragmentLimit int) int {
	if i.next >= len(i.frames) || fragmentLimit == 0 {
		return 0
	}
	frame := i.frames[i.next]
	i.next++
	handler(atomic.MakeBuffer(frame), 0, int32(len(frame)), &logbuffer.Header{})
	return 1
}

func (*snapshotTestImage) IsClosed() bool { return false }
func (i *snapshotTestImage) BoundedPoll(handler term.FragmentHandler, _ int64, fragmentLimit int) int {
	return i.Poll(handler, fragmentLimit)
}
func (i *snapshotTestImage) ControlledPoll(handler term.ControlledFragmentHandler, fragmentLimit int) int {
	if i.next >= len(i.frames) || fragmentLimit == 0 {
		return 0
	}
	fragment := newSnapshotFragment(i.frames[i.next], testUnfragmented, int32(i.next)*64)
	action := handler(atomic.MakeBuffer(fragment.payload), 0, int32(len(fragment.payload)), fragment.header(64*1024))
	if action == term.ControlledPollActionAbort {
		return 0
	}
	i.next++
	return 1
}
func (*snapshotTestImage) Position() int64                   { return 0 }
func (*snapshotTestImage) IsEndOfStream() bool               { return false }
func (*snapshotTestImage) SessionID() int32                  { return 0 }
func (*snapshotTestImage) CorrelationID() int64              { return 0 }
func (*snapshotTestImage) SubscriptionRegistrationID() int64 { return 0 }
func (*snapshotTestImage) TermBufferLength() int32           { return 64 * 1024 }
func (*snapshotTestImage) ActiveTransportCount() int32       { return 0 }
func (*snapshotTestImage) Close() error                      { return nil }

type snapshotSessionService struct {
	sessionsAtStart  map[int64]bool
	sessionOpenCalls int
}

func (s *snapshotSessionService) OnStart(cluster Cluster, _ aeron.Image) {
	s.sessionsAtStart = make(map[int64]bool)
	cluster.ForEachClientSession(func(session ClientSession) bool {
		s.sessionsAtStart[session.Id()] = true
		return true
	})
}
func (s *snapshotSessionService) OnSessionOpen(ClientSession, int64)                        { s.sessionOpenCalls++ }
func (*snapshotSessionService) OnSessionClose(ClientSession, int64, codecs.CloseReasonEnum) {}
func (*snapshotSessionService) OnSessionMessage(ClientSession, int64, *atomic.Buffer, int32, int32, *logbuffer.Header) {
}
func (*snapshotSessionService) OnTimerEvent(int64, int64)         {}
func (*snapshotSessionService) OnTakeSnapshot(*aeron.Publication) {}
func (*snapshotSessionService) OnRoleChange(Role)                 {}
func (*snapshotSessionService) OnTerminate(Cluster)               {}
func (*snapshotSessionService) OnNewLeadershipTermEvent(int64, int64, int64, int64, int32, int32, codecs.ClusterTimeUnitEnum, int32) {
}
