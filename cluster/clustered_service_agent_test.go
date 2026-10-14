package cluster

import (
	"errors"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/archive"
	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestClusteredServiceAgentCallsDutyHookWithoutFragments(t *testing.T) {
	calls := 0
	agent := &ClusteredServiceAgent{opts: &Options{
		IdleStrategy: idlestrategy.Busy{},
		ServiceDutyHook: func() (int, error) {
			calls++
			return 7, nil
		},
	}}
	if got, err := agent.afterDuty(0); err != nil || got != 7 {
		t.Fatalf("idle duty = (%d, %v), want (7, nil)", got, err)
	}
	if calls != 1 {
		t.Fatalf("hook calls = %d, want 1", calls)
	}
}

func TestClusteredServiceAgentSnapshotReusesServiceAeronClient(t *testing.T) {
	client := &aeron.Aeron{}
	ctx := aeron.NewContext()
	opts := archive.DefaultOptions()
	want := errors.New("stop after identity check")
	calls := 0
	agent := &ClusteredServiceAgent{
		aeronClient: client,
		aeronCtx:    ctx,
		opts:        &Options{ArchiveOptions: opts},
		snapshotTestOps: &snapshotTestOps{
			archiveFactory: func(gotOpts *archive.Options, gotCtx *aeron.Context, gotClient *aeron.Aeron) (snapshotArchive, error) {
				calls++
				if gotOpts != opts || gotCtx != ctx || gotClient != client {
					t.Fatalf("snapshot Archive did not receive the service client and configuration")
				}
				return nil, want
			},
		},
	}
	if _, err := agent.openSnapshotArchive(); !errors.Is(err, want) {
		t.Fatalf("openSnapshotArchive error = %v, want %v", err, want)
	}
	if calls != 1 {
		t.Fatalf("snapshot Archive factory calls = %d, want 1", calls)
	}
}

func TestClusteredServiceAgentReturnsDutyHookError(t *testing.T) {
	want := errors.New("control owner fault")
	agent := &ClusteredServiceAgent{opts: &Options{
		IdleStrategy:    idlestrategy.Busy{},
		ServiceDutyHook: func() (int, error) { return 0, want },
	}}
	if _, err := agent.afterDuty(0); !errors.Is(err, want) {
		t.Fatalf("idle duty error = %v, want %v", err, want)
	}
}

type snapshotArchiveStub struct {
	startReplayErr error
	addSubErr      error
	addPubErr      error
	closeErr       error
	pollErr        error
	poll           func()
	closeCalls     int
}

func (s *snapshotArchiveStub) StartReplay(int64, int64, int64, string, int32) (int64, error) {
	return 7, s.startReplayErr
}
func (s *snapshotArchiveStub) AddSubscription(string, int32) (*aeron.Subscription, error) {
	return &aeron.Subscription{}, s.addSubErr
}
func (s *snapshotArchiveStub) AddRecordedPublication(string, int32) (*aeron.Publication, error) {
	return &aeron.Publication{}, s.addPubErr
}
func (s *snapshotArchiveStub) PollForErrorResponse() (int, error) {
	if s.poll != nil {
		s.poll()
	}
	return 0, s.pollErr
}
func (s *snapshotArchiveStub) Close() error {
	s.closeCalls++
	return s.closeErr
}

func TestClusteredServiceAgentLoadSnapshotJoinsOperationAndCloseErrors(t *testing.T) {
	opErr := errors.New("replay snapshot")
	subCloseErr := errors.New("close replay subscription")
	archiveCloseErr := errors.New("close snapshot archive")
	arch := &snapshotArchiveStub{closeErr: archiveCloseErr}
	subCloseCalls := 0
	agent := &ClusteredServiceAgent{
		opts:     &Options{ArchiveOptions: archive.DefaultOptions(), ReplayChannel: "aeron:ipc", ReplayStreamId: 1},
		aeronCtx: aeron.NewContext(), aeronClient: &aeron.Aeron{},
		snapshotTestOps: &snapshotTestOps{
			archiveFactory:    func(*archive.Options, *aeron.Context, *aeron.Aeron) (snapshotArchive, error) { return arch, nil },
			awaitImage:        func(int32, *aeron.Subscription) aeron.Image { return nil },
			replay:            func(aeron.Image) error { return opErr },
			closeSubscription: func(*aeron.Subscription) error { subCloseCalls++; return subCloseErr },
		},
	}
	err := agent.loadSnapshot(42)
	for _, want := range []error{opErr, subCloseErr, archiveCloseErr} {
		if !errors.Is(err, want) {
			t.Fatalf("loadSnapshot error = %v, want joined %v", err, want)
		}
	}
	if subCloseCalls != 1 || arch.closeCalls != 1 {
		t.Fatalf("close calls = subscription:%d archive:%d, want 1 each", subCloseCalls, arch.closeCalls)
	}
}

func TestClusteredServiceAgentLoadSnapshotSuccessClosesResources(t *testing.T) {
	arch := &snapshotArchiveStub{}
	replayCalls, subCloseCalls := 0, 0
	agent := &ClusteredServiceAgent{
		opts:     &Options{ArchiveOptions: archive.DefaultOptions(), ReplayChannel: "aeron:ipc", ReplayStreamId: 1},
		aeronCtx: aeron.NewContext(), aeronClient: &aeron.Aeron{},
		snapshotTestOps: &snapshotTestOps{
			archiveFactory:    func(*archive.Options, *aeron.Context, *aeron.Aeron) (snapshotArchive, error) { return arch, nil },
			awaitImage:        func(int32, *aeron.Subscription) aeron.Image { return nil },
			replay:            func(aeron.Image) error { replayCalls++; return nil },
			closeSubscription: func(*aeron.Subscription) error { subCloseCalls++; return nil },
		},
	}
	if err := agent.loadSnapshot(42); err != nil {
		t.Fatalf("loadSnapshot: %v", err)
	}
	if replayCalls != 1 || subCloseCalls != 1 || arch.closeCalls != 1 {
		t.Fatalf("calls = replay:%d subscriptionClose:%d archiveClose:%d, want 1 each", replayCalls, subCloseCalls, arch.closeCalls)
	}
}

func TestClusteredServiceAgentTakeSnapshotJoinsOperationAndCloseErrors(t *testing.T) {
	opErr := errors.New("write snapshot")
	pubCloseErr := errors.New("close recorded publication")
	archiveCloseErr := errors.New("close snapshot archive")
	arch := &snapshotArchiveStub{closeErr: archiveCloseErr}
	pubCloseCalls := 0
	agent := &ClusteredServiceAgent{
		opts:     &Options{ArchiveOptions: archive.DefaultOptions(), SnapshotChannel: "aeron:ipc", SnapshotStreamId: 2},
		aeronCtx: aeron.NewContext(), aeronClient: &aeron.Aeron{},
		snapshotTestOps: &snapshotTestOps{
			archiveFactory:   func(*archive.Options, *aeron.Context, *aeron.Aeron) (snapshotArchive, error) { return arch, nil },
			awaitRecordingID: func(int32) (int64, error) { return 91, nil },
			write:            func(*aeron.Publication, int64, int64) error { return opErr },
			closePublication: func(*aeron.Publication) error { pubCloseCalls++; return pubCloseErr },
		},
	}
	_, err := agent.takeSnapshot(10, 11)
	for _, want := range []error{opErr, pubCloseErr, archiveCloseErr} {
		if !errors.Is(err, want) {
			t.Fatalf("takeSnapshot error = %v, want joined %v", err, want)
		}
	}
	if pubCloseCalls != 1 || arch.closeCalls != 1 {
		t.Fatalf("close calls = publication:%d archive:%d, want 1 each", pubCloseCalls, arch.closeCalls)
	}
}

func TestClusteredServiceAgentTakeSnapshotSuccessClosesResources(t *testing.T) {
	arch := &snapshotArchiveStub{}
	writeCalls, awaitCompleteCalls, pubCloseCalls := 0, 0, 0
	agent := &ClusteredServiceAgent{
		opts:     &Options{ArchiveOptions: archive.DefaultOptions(), SnapshotChannel: "aeron:ipc", SnapshotStreamId: 2},
		aeronCtx: aeron.NewContext(), aeronClient: &aeron.Aeron{},
		snapshotTestOps: &snapshotTestOps{
			archiveFactory:   func(*archive.Options, *aeron.Context, *aeron.Aeron) (snapshotArchive, error) { return arch, nil },
			awaitRecordingID: func(int32) (int64, error) { return 91, nil },
			write:            func(*aeron.Publication, int64, int64) error { writeCalls++; return nil },
			awaitRecordingComplete: func(_ snapshotArchive, sessionID int32, recordingID int64, _ *aeron.Publication) error {
				awaitCompleteCalls++
				if recordingID != 91 {
					t.Fatalf("recording ID = %d, want 91", recordingID)
				}
				if pubCloseCalls != 0 {
					t.Fatal("publication closed before snapshot recording completed")
				}
				return nil
			},
			closePublication: func(*aeron.Publication) error { pubCloseCalls++; return nil },
		},
	}
	recordingID, err := agent.takeSnapshot(10, 11)
	if err != nil || recordingID != 91 {
		t.Fatalf("takeSnapshot = (%d, %v), want (91, nil)", recordingID, err)
	}
	if writeCalls != 1 || awaitCompleteCalls != 1 || pubCloseCalls != 1 || arch.closeCalls != 1 {
		t.Fatalf("calls = write:%d awaitComplete:%d publicationClose:%d archiveClose:%d, want 1 each", writeCalls, awaitCompleteCalls, pubCloseCalls, arch.closeCalls)
	}
}

func TestClusteredServiceAgentDoesNotAcknowledgeIncompleteSnapshotRecording(t *testing.T) {
	want := errors.New("snapshot recording stalled")
	arch := &snapshotArchiveStub{}
	pubCloseCalls := 0
	agent := &ClusteredServiceAgent{
		opts:     &Options{ArchiveOptions: archive.DefaultOptions(), SnapshotChannel: "aeron:ipc", SnapshotStreamId: 2},
		aeronCtx: aeron.NewContext(), aeronClient: &aeron.Aeron{},
		snapshotTestOps: &snapshotTestOps{
			archiveFactory:         func(*archive.Options, *aeron.Context, *aeron.Aeron) (snapshotArchive, error) { return arch, nil },
			awaitRecordingID:       func(int32) (int64, error) { return 91, nil },
			write:                  func(*aeron.Publication, int64, int64) error { return nil },
			awaitRecordingComplete: func(snapshotArchive, int32, int64, *aeron.Publication) error { return want },
			closePublication:       func(*aeron.Publication) error { pubCloseCalls++; return nil },
		},
	}
	agent.onServiceAction(11, 10, 12, codecs.ClusterAction.SNAPSHOT)
	if pubCloseCalls != 1 || arch.closeCalls != 1 {
		t.Fatalf("close calls = publication:%d archive:%d, want 1 each", pubCloseCalls, arch.closeCalls)
	}
	if agent.nextAckId != 0 {
		t.Fatalf("next ACK ID = %d, want 0 after failed snapshot", agent.nextAckId)
	}
}

func TestClusteredServiceAgentWaitsForSnapshotRecordingPosition(t *testing.T) {
	const sessionID int32 = 17
	const recordingID int64 = 91
	const targetPosition int64 = 128

	newAgent := func(position int64, timeout time.Duration) (*ClusteredServiceAgent, *atomic.Buffer, *atomic.Buffer) {
		values := atomic.MakeBuffer(make([]byte, 2*counters.CounterLength))
		metadata := atomic.MakeBuffer(make([]byte, 2*counters.MetadataLength))
		metadata.PutInt32Ordered(0, counters.RecordAllocated)
		metadata.PutInt32(counters.TypeIdOffset, archive.RECORDING_POSITION_COUNTER_TYPE_ID)
		metadata.PutInt64(counters.KeyOffset+archive.RECORDING_ID_OFFSET, recordingID)
		metadata.PutInt32(counters.KeyOffset+archive.SESSION_ID_OFFSET, sessionID)
		values.PutInt64Ordered(0, position)
		return &ClusteredServiceAgent{
			opts:                     &Options{Timeout: timeout, IdleStrategy: idlestrategy.Busy{}},
			counters:                 counters.NewReader(values, metadata),
			cachedTimeMs:             time.Now().UnixMilli(),
			markFileUpdateDeadlineMs: 1<<63 - 1,
		}, values, metadata
	}

	t.Run("delayed completion", func(t *testing.T) {
		agent, values, _ := newAgent(targetPosition-1, time.Second)
		polls := 0
		arch := &snapshotArchiveStub{poll: func() {
			polls++
			values.PutInt64Ordered(0, targetPosition)
		}}
		if err := agent.awaitSnapshotRecordingPosition(arch, sessionID, recordingID, targetPosition); err != nil {
			t.Fatalf("await snapshot recording: %v", err)
		}
		if polls != 1 {
			t.Fatalf("Archive polls = %d, want 1 before completion", polls)
		}
	})

	t.Run("archive error", func(t *testing.T) {
		want := errors.New("archive recorder failed")
		agent, _, _ := newAgent(targetPosition-1, time.Second)
		err := agent.awaitSnapshotRecordingPosition(&snapshotArchiveStub{pollErr: want}, sessionID, recordingID, targetPosition)
		if !errors.Is(err, want) {
			t.Fatalf("await snapshot recording error = %v, want %v", err, want)
		}
	})

	t.Run("recording stops", func(t *testing.T) {
		agent, _, metadata := newAgent(targetPosition-1, time.Second)
		arch := &snapshotArchiveStub{poll: func() { metadata.PutInt32Ordered(0, counters.RecordReclaimed) }}
		if err := agent.awaitSnapshotRecordingPosition(arch, sessionID, recordingID, targetPosition); err == nil || !errors.Is(err, errSnapshotRecordingStopped) {
			t.Fatalf("await snapshot recording error = %v, want %v", err, errSnapshotRecordingStopped)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		agent, _, _ := newAgent(targetPosition-1, 0)
		if err := agent.awaitSnapshotRecordingPosition(&snapshotArchiveStub{}, sessionID, recordingID, targetPosition); err == nil || !errors.Is(err, errSnapshotRecordingTimeout) {
			t.Fatalf("await snapshot recording error = %v, want %v", err, errSnapshotRecordingTimeout)
		}
	})
}
