package cluster

import (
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
	agent := &ClusteredServiceAgent{
		opts:     &Options{IdleStrategy: idlestrategy.Busy{}, AppVersion: 0},
		service:  service,
		sessions: make(map[int64]ClientSession),
		newSnapshotSession: func(id int64, streamID int32, channel string, principal []byte, agent *ClusteredServiceAgent) (*containerClientSession, error) {
			return &containerClientSession{id: id, responseStreamId: streamID, responseChannel: channel, encodedPrincipal: principal, agent: agent}, nil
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
func (*snapshotTestImage) ControlledPoll(term.ControlledFragmentHandler, int) int { return 0 }
func (*snapshotTestImage) Position() int64                                        { return 0 }
func (*snapshotTestImage) IsEndOfStream() bool                                    { return false }
func (*snapshotTestImage) SessionID() int32                                       { return 0 }
func (*snapshotTestImage) CorrelationID() int64                                   { return 0 }
func (*snapshotTestImage) SubscriptionRegistrationID() int64                      { return 0 }
func (*snapshotTestImage) TermBufferLength() int32                                { return 0 }
func (*snapshotTestImage) ActiveTransportCount() int32                            { return 0 }
func (*snapshotTestImage) Close() error                                           { return nil }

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
