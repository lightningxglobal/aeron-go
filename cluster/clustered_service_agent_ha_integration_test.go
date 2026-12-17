//go:build aeron

package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	ab "github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/cluster/codecs"
)

type haMember struct {
	Member                                        int
	AeronDir, ClusterDir, ControlChannel          string
	CMStream, ServiceStream                       int32
	ArchiveRequestChannel, ArchiveResponseChannel string
	ArchiveRequestStream, ArchiveResponseStream   int32
	SnapshotChannel, ReplayChannel                string
	SnapshotStream, ReplayStream                  int32
}
type haManifest struct {
	ClientDir, Ingress string
	Members            []haMember
}
type haHandle struct {
	Registration, Original int64
	AeronSession, Stream   int32
	Channel                string
	Pointer                string
	Closed                 bool
}
type haStatus struct {
	Phase, Instance       string
	Client                int64
	Time                  int64
	Principal             string
	Progress              ServiceProgress
	Session               int64
	OpenCount, CloseCount int
	Barrier               string
	PreviewHits           int
	Offer                 int64
	Handle                *haHandle
	Retired               []haHandle
	LeaderLogEnds         int
}
type haService struct {
	snapshotSessionService
	barrier string
	offer   int64
	closes  int
	preview int64
	hits    int
}

func (s *haService) OnSessionMessagePreview(_, _, position int64, _ *ab.Buffer, _, _ int32) bool {
	s.preview = position
	return true
}

func (s *haService) OnSessionMessage(session ClientSession, _ int64, buffer *ab.Buffer, offset, length int32, header *logbuffer.Header) {
	if s.preview == header.Position() {
		s.hits++
	}
	s.barrier = string(buffer.GetBytesArray(offset, length))
	s.offer = session.Offer(buffer, offset, length, nil)
}
func (s *haService) OnSessionClose(ClientSession, int64, codecs.CloseReasonEnum) { s.closes++ }
func haWrite(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".tmp", data, 0600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
func haRead(path string, value any) bool {
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, value) == nil
}
func TestGoServiceHAHelper(t *testing.T) {
	root := os.Getenv("AERON_HA_ROOT")
	if root == "" {
		t.Skip("subprocess entry point")
	}
	member, err := strconv.Atoi(os.Getenv("AERON_HA_MEMBER"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest haManifest
	if !haRead(filepath.Join(root, "manifest.json"), &manifest) {
		t.Fatal("manifest missing")
	}
	cfg := manifest.Members[member]
	path := filepath.Join(root, fmt.Sprintf("service-%d.json", member))
	instance := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	publish := func(phase string) {
		if err := haWrite(path, haStatus{Phase: phase, Instance: instance}); err != nil {
			t.Fatal(err)
		}
		fmt.Println(phase, instance)
	}
	publish("HELPER_BOOTED")
	opts := NewOptions()
	opts.ClusterDir = cfg.ClusterDir
	opts.ControlChannel, opts.ConsensusModuleStreamId, opts.ServiceStreamId = cfg.ControlChannel, cfg.CMStream, cfg.ServiceStream
	opts.SnapshotChannel, opts.SnapshotStreamId = cfg.SnapshotChannel, cfg.SnapshotStream
	opts.ReplayChannel, opts.ReplayStreamId = cfg.ReplayChannel, cfg.ReplayStream
	opts.ArchiveOptions.RequestChannel, opts.ArchiveOptions.RequestStream = cfg.ArchiveRequestChannel, cfg.ArchiveRequestStream
	opts.ArchiveOptions.ResponseChannel, opts.ArchiveOptions.ResponseStream = cfg.ArchiveResponseChannel, cfg.ArchiveResponseStream
	service := &haService{}
	var clientError atomic.Pointer[string]
	ctx := aeron.NewContext().AeronDir(cfg.AeronDir).ErrorHandler(func(err error) {
		message := err.Error()
		clientError.Store(&message)
		fmt.Fprintln(os.Stderr, message)
	})
	agent, err := NewClusteredServiceAgent(ctx, opts, service)
	if err != nil {
		t.Fatal(err)
	}
	// Count leader-log closures on the duty thread; snapshots report it.
	leaderLogEnds := 0
	agent.activeLogTestOps = &activeLogTestOps{leaderLogEnded: func() { leaderLogEnds++ }}
	publish("HELPER_CONSTRUCTED")
	var snapshot atomic.Pointer[haStatus]
	var stopping atomic.Bool
	// Only this duty thread touches the agent or its handles. The writer receives
	// fresh immutable values and does no service work.
	handles := make(map[int64]*aeron.Publication)
	descriptions := make(map[int64]haHandle)
	next := time.Time{}
	opts.ServiceDutyHook = func() (int, error) {
		if problem := clientError.Load(); problem != nil {
			return 0, fmt.Errorf("Aeron service client: %s", *problem)
		}
		if time.Now().Before(next) {
			return 0, nil
		}
		next = time.Now().Add(20 * time.Millisecond)
		st := &haStatus{Phase: "DUTY", Time: time.Now().UnixMilli(), Instance: instance, Client: agent.aeronClient.ClientID(), Progress: agent.ServiceProgress(), Session: -1,
			OpenCount: service.sessionOpenCalls, CloseCount: service.closes, Barrier: service.barrier, PreviewHits: service.hits, Offer: service.offer, LeaderLogEnds: leaderLogEnds}
		for _, clientSession := range agent.sessions {
			session := clientSession.(*containerClientSession)
			st.Session = session.Id()
			st.Principal = fmt.Sprintf("%x", session.EncodedPrincipal())
			if p := session.response; p != nil {
				h := haHandle{p.RegistrationID(), p.OriginalRegistrationID(), p.SessionID(), session.ResponseStreamId(), session.ResponseChannel(), fmt.Sprintf("%p", p), p.IsClosed()}
				st.Handle = &h
				handles[h.Registration] = p
				descriptions[h.Registration] = h
			}
		}
		for registration, p := range handles {
			if st.Handle == nil || st.Handle.Registration != registration {
				h := descriptions[registration]
				h.Closed = p.IsClosed()
				st.Retired = append(st.Retired, h)
			}
		}
		snapshot.Store(st)
		return 0, nil
	}
	go func() {
		for {
			time.Sleep(10 * time.Millisecond)
			if st := snapshot.Load(); st != nil {
				if err := haWrite(path, st); err != nil {
					fmt.Fprintln(os.Stderr, err)
					return
				}
			}
			if _, err := os.Stat(filepath.Join(root, "stop-services")); err == nil {
				stopping.Store(true)
				agent.RequestStop()
				return
			}
		}
	}()
	if err := haServiceExitError(agent.StartAndRun(), stopping.Load()); err != nil {
		t.Fatal(err)
	}
}

// haServiceExitError accepts only the agent's own stop result, and only after
// the fixture requested the stop.
func haServiceExitError(err error, stopping bool) error {
	if stopping && err == ErrStopRequested {
		return nil
	}
	return err
}

func TestGoServiceHAStopPreservesUnexpectedError(t *testing.T) {
	want := errors.New("real Aeron client failure during stop")
	if got := haServiceExitError(want, true); got != want {
		t.Fatalf("stopping swallowed real service error: got %v", got)
	}
	if got := haServiceExitError(ErrStopRequested, true); got != nil {
		t.Fatalf("explicit cooperative stop: %v", got)
	}
	if got := haServiceExitError(ErrStopRequested, false); got != ErrStopRequested {
		t.Fatal("accepted stop without a request")
	}
}
