//go:build aeron

package cluster

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/cluster/codecs"
)

// Component integration: role/session events are direct inputs; publications,
// egress traffic and counter reclamation all use the real Java MediaDriver.
func TestClusteredServiceAgentResponsePublicationRealDriverCycles(t *testing.T) {
	java, jar := task3QualifiedJavaRuntime(t)
	root := t.TempDir()
	dir := filepath.Join(root, "aeron")
	logPath := filepath.Join(root, "driver.log")
	driverLog, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = driverLog.Close() })
	driver := exec.Command(java,
		"--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
		"-Daeron.dir="+dir, "-Daeron.threading.mode=SHARED",
		"-Daeron.term.buffer.length=64k", "-Daeron.ipc.term.buffer.length=64k",
		"-Daeron.publication.linger.timeout=100ms", "-Daeron.timer.interval=10ms",
		"-cp", jar, "io.aeron.driver.MediaDriver")
	driver.Stdout, driver.Stderr = driverLog, driverLog
	if err := driver.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		task3StopDriver(t, driver)
		if t.Failed() {
			output, _ := os.ReadFile(logPath)
			t.Logf("Java driver output:\n%s", output)
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for {
		data, err := os.ReadFile(filepath.Join(dir, counters.CncFile))
		if err == nil && len(data) >= 4 && int32(binary.LittleEndian.Uint32(data)) == counters.CurrentCncVersion {
			break
		}
		if time.Now().After(deadline) {
			output, _ := os.ReadFile(logPath)
			t.Fatalf("driver CnC startup: %v\n%s", err, output)
		}
		time.Sleep(time.Millisecond)
	}
	client, err := aeron.Connect(aeron.NewContext().AeronDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Aeron client: %v", err)
		}
	})
	metadata, mapping, err := counters.MapFile(filepath.Join(dir, counters.CncFile))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mapping.Close(); err != nil {
			t.Errorf("close counter mapping: %v", err)
		}
	})
	reader := counters.NewReader(metadata.ValuesBuf.Get(), metadata.MetaDataBuf.Get())
	streams := []int32{11040, 11041}
	receivers := make([]*aeron.Subscription, 2)
	channels := make([]string, 2)
	for i := range receivers {
		channels[i] = fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", task3ReserveUDPPort(t))
		receivers[i], err = client.AddSubscription(channels[i], streams[i])
		if err != nil {
			t.Fatal(err)
		}
		sub := receivers[i]
		t.Cleanup(func() {
			if err := sub.Close(); err != nil {
				t.Errorf("close response subscription: %v", err)
			}
		})
	}
	service := &publicationCycleRecordingService{}
	agent := &ClusteredServiceAgent{
		aeronClient: client, counters: reader, opts: NewOptions(), service: service,
		role: Follower, sessions: make(map[int64]ClientSession),
		sessionMsgHdrBuffer: codecs.MakeClusterMessageBuffer(SessionMessageHeaderTemplateId, SessionMessageHdrBlockLength),
	}
	agent.sessionMsgHdrBuffer.PutInt64(SBEHeaderLength, 7)
	t.Cleanup(func() { agent.onClose(terminationFailure) })
	awaitResponseCounterGroups(t, "initial baseline", reader, streams, receivers, nil)
	sessions := make([]*containerClientSession, 2)
	for i := range sessions {
		if err := agent.onSessionOpen(7, int64(i+1), int64(41+i), 301, streams[i], channels[i], []byte{byte(i + 1)}); err != nil {
			t.Fatal(err)
		}
		sessions[i] = agent.sessions[int64(41+i)].(*containerClientSession)
		if sessions[i].response != nil {
			t.Fatal("Follower session open created a response handle")
		}
		if result := sessions[i].Offer(atomic.MakeBuffer([]byte("follower")), 0, 8, nil); result != ClientSessionMockedOffer {
			t.Fatalf("Follower offer = %d", result)
		}
	}
	if len(agent.sessions) != 2 || service.sessionOpenCalls != 2 {
		t.Fatal("Follower did not retain both logical sessions")
	}
	awaitResponseCounterGroups(t, "Follower open baseline", reader, streams, receivers, nil)
	for end := time.Now().Add(50 * time.Millisecond); time.Now().Before(end); {
		for _, sub := range receivers {
			if sub.Poll(func(*atomic.Buffer, int32, int32, *logbuffer.Header) { t.Error("Follower delivered egress") }, 10) != 0 {
				t.Fatal("Follower produced response fragments")
			}
		}
		time.Sleep(time.Millisecond)
	}
	var previous []*aeron.Publication
	var handles []*aeron.Publication
	var groups []responsePublicationGroup
	for cycle := 1; cycle <= 20; cycle++ {
		handles, groups = promoteResponseSessions(t, agent, sessions, previous)
		leaderCounters := awaitResponseCounterGroups(t, fmt.Sprintf("cycle %d Leader", cycle), reader, streams, receivers, groups)
		t.Logf("cycle=%d Leader counters=%+v", cycle, leaderCounters)
		for i, session := range sessions {
			t.Logf("cycle=%d client=%d clusterSession=%d stream=%d channel=%s handle=%p registration=%d original=%d aeronSession=%d closed=%v",
				cycle, client.ClientID(), session.Id(), session.ResponseStreamId(), session.ResponseChannel(), handles[i], handles[i].RegistrationID(), groups[i].original, groups[i].session, handles[i].IsClosed())
			offerAndReceiveResponse(t, agent, session, receivers[i], fmt.Sprintf("cycle-%d-session-%d", cycle, i), cycle%2 == 0)
		}
		if err := agent.onActiveLogJoined(Leader, false); err != nil {
			t.Fatal(err)
		}
		for i, session := range sessions {
			if session.response != handles[i] || session.response.RegistrationID() != handles[i].RegistrationID() {
				t.Fatal("repeated Leader activation changed the response handle")
			}
		}
		repeatedCounters := awaitResponseCounterGroups(t, fmt.Sprintf("cycle %d repeated Leader", cycle), reader, streams, receivers, groups)
		for i, counter := range leaderCounters {
			if counter.Id != repeatedCounters[i].Id || counter.TypeId != repeatedCounters[i].TypeId || counter.group != repeatedCounters[i].group || counter.registration != repeatedCounters[i].registration {
				t.Fatal("repeated Leader activation changed counter allocations")
			}
		}
		for repeat := 0; repeat < 2; repeat++ {
			if err := agent.onActiveLogJoined(Follower, false); err != nil {
				t.Fatal(err)
			}
		}
		for i, session := range sessions {
			if !handles[i].IsClosed() || session.response != nil {
				t.Fatal("Follower retained a response handle or left its old handle open")
			}
			if agent.sessions[session.Id()] != session || !bytes.Equal(session.EncodedPrincipal(), []byte{byte(i + 1)}) {
				t.Fatal("demotion changed logical session or principal")
			}
			if result := session.Offer(atomic.MakeBuffer([]byte("follower")), 0, 8, nil); result != ClientSessionMockedOffer {
				t.Fatalf("demoted Follower offer = %d", result)
			}
		}
		awaitResponseCounterGroups(t, fmt.Sprintf("cycle %d demotion reclaimed originals %v", cycle, groups), reader, streams, receivers, nil)
		t.Logf("cycle=%d retired originals=%v response groups=0 counters=0", cycle, groups)
		previous = handles
	}
	handles, groups = promoteResponseSessions(t, agent, sessions, previous)
	awaitResponseCounterGroups(t, "final Leader", reader, streams, receivers, groups)
	agent.onSessionClose(7, 3, sessions[0].Id(), 302, codecs.CloseReason.CLIENT_ACTION)
	if len(agent.sessions) != 1 || agent.sessions[sessions[0].Id()] != nil || len(service.closed) != 1 || service.closed[0] != sessions[0].Id() || !handles[0].IsClosed() || sessions[0].response != nil || handles[1].IsClosed() {
		t.Fatal("sequenced session close did not release only the closed session")
	}
	awaitResponseCounterGroups(t, "sequenced session close", reader, streams, receivers, groups[1:])
	agent.onClose(terminationFailure)
	agent.onClose(terminationFailure)
	if !handles[1].IsClosed() || sessions[1].response != nil {
		t.Fatal("onClose retained the remaining response handle")
	}
	awaitResponseCounterGroups(t, "final response baseline", reader, streams, receivers, nil)
	t.Log("20 cycles and sequenced session/onClose cleanup returned all response groups to baseline")
}

type publicationCycleRecordingService struct {
	snapshotSessionService
	closed []int64
}

func (s *publicationCycleRecordingService) OnSessionClose(session ClientSession, _ int64, _ codecs.CloseReasonEnum) {
	s.closed = append(s.closed, session.Id())
}

type responsePublicationGroup struct {
	original int64
	stream   int32
	session  int32
}

type responseCounterObservation struct {
	group responsePublicationGroup
	counters.Counter
	owner        int64
	registration int64
}

func responsePublicationCounters(reader *counters.Reader, streams []int32) []responseCounterObservation {
	var observed []responseCounterObservation
	reader.Scan(func(counter counters.Counter) {
		switch counter.TypeId {
		case 1, 12, 2, 9, 13, 19:
		default:
			return
		}
		stream, err := reader.GetKeyPartInt32(counter.Id, 12)
		if err != nil || (stream != streams[0] && stream != streams[1]) {
			return
		}
		original, err := reader.GetKeyPartInt64(counter.Id, 0)
		if err != nil {
			return
		}
		session, err := reader.GetKeyPartInt32(counter.Id, 8)
		registration := reader.GetCounterRegistrationId(counter.Id)
		// A reused counter slot belongs to its current registration, not its old ID.
		if err != nil || registration != original || !reader.IsCounterAllocated(counter.Id) {
			return
		}
		observed = append(observed, responseCounterObservation{
			group: responsePublicationGroup{original, stream, session}, Counter: counter,
			owner: reader.GetCounterOwnerId(counter.Id), registration: registration,
		})
	})
	return observed
}

func awaitResponseCounterGroups(t *testing.T, step string, reader *counters.Reader, streams []int32, receivers []*aeron.Subscription, want []responsePublicationGroup) []responseCounterObservation {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		observed := responsePublicationCounters(reader, streams)
		types := make(map[responsePublicationGroup]map[int32]int)
		for _, counter := range observed {
			if types[counter.group] == nil {
				types[counter.group] = make(map[int32]int)
			}
			types[counter.group][counter.TypeId]++
		}
		matches := len(types) == len(want) && len(observed) == 6*len(want)
		for _, group := range want {
			for _, typeID := range []int32{1, 12, 2, 9, 13, 19} {
				matches = matches && types[group][typeID] == 1
			}
		}
		if matches {
			return observed
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: response counter groups did not settle: want=%v observed=%+v", step, want, observed)
		}
		for _, sub := range receivers {
			sub.Poll(func(*atomic.Buffer, int32, int32, *logbuffer.Header) {}, 10)
		}
		time.Sleep(time.Millisecond)
	}
}

func promoteResponseSessions(t *testing.T, agent *ClusteredServiceAgent, sessions []*containerClientSession, previous []*aeron.Publication) ([]*aeron.Publication, []responsePublicationGroup) {
	t.Helper()
	if err := agent.onActiveLogJoined(Leader, false); err != nil {
		t.Fatal(err)
	}
	handles := make([]*aeron.Publication, len(sessions))
	groups := make([]responsePublicationGroup, len(sessions))
	for i, session := range sessions {
		handles[i] = session.response
		if handles[i] == nil || (previous != nil && handles[i] == previous[i]) {
			t.Fatal("promotion did not create a fresh response handle")
		}
		deadline := time.Now().Add(5 * time.Second)
		for !handles[i].IsConnected() && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if !handles[i].IsConnected() {
			t.Fatal("Leader response did not connect")
		}
		groups[i] = responsePublicationGroup{handles[i].OriginalRegistrationID(), handles[i].StreamID(), handles[i].SessionID()}
		if previous != nil && groups[i].original == previous[i].OriginalRegistrationID() {
			t.Fatal("promotion reused an unreclaimed original publication")
		}
	}
	return handles, groups
}

func offerAndReceiveResponse(t *testing.T, agent *ClusteredServiceAgent, session *containerClientSession, receiver *aeron.Subscription, text string, useClaim bool) {
	t.Helper()
	payload := atomic.MakeBuffer([]byte(text))
	deadline := time.Now().Add(5 * time.Second)
	offered, received := false, false
	for !received && time.Now().Before(deadline) {
		if !offered {
			var result int64
			if useClaim {
				var claim logbuffer.Claim
				if _, _, handled := session.TryClaim(payload.Capacity(), nil); handled {
					t.Fatal("nil claim attempted to reserve a frame")
				}
				if _, _, handled := session.TryClaim(session.response.MaxPayloadLength(), &claim); handled {
					t.Fatal("oversized response attempted a claim")
				}
				body, pos, handled := session.TryClaim(payload.Capacity(), &claim)
				if !handled {
					t.Fatal("small response did not use claim")
				}
				result = pos
				if body != nil {
					if len(body) != len(text) || cap(body) != len(text) {
						claim.Abort()
						t.Fatal("claim exposed bytes outside the response")
					}
					copy(body, text)
					claim.Commit()
				}
			} else {
				result = session.Offer(payload, 0, payload.Capacity(), nil)
			}
			if result > 0 {
				offered = true
			} else if result != aeron.BackPressured && result != aeron.AdminAction {
				t.Fatalf("Leader response offer = %d", result)
			}
		}
		receiver.Poll(func(buffer *atomic.Buffer, offset, length int32, _ *logbuffer.Header) {
			if length != 32+int32(len(text)) || buffer.GetInt64(offset+8) != 7 || buffer.GetInt64(offset+16) != session.Id() || buffer.GetInt64(offset+24) != agent.clusterTime || string(buffer.GetBytesArray(offset+32, int32(len(text)))) != text || received {
				t.Fatal("received response header/payload mismatch or duplicate")
			}
			received = true
		}, 10)
		time.Sleep(time.Millisecond)
	}
	if !offered || !received {
		t.Fatalf("Leader response offered=%v received=%v", offered, received)
	}
}
