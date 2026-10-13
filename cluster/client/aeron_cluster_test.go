package client

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/broadcast"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/driver"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	rb "github.com/lirm/aeron-go/aeron/ringbuffer"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
)

type leaderTransitionListener struct {
	disconnections []string
	errors         []string
	errorSessionID int64
	terminal       bool
}

func (*leaderTransitionListener) OnConnect(*AeronCluster) {}
func (l *leaderTransitionListener) OnDisconnect(_ *AeronCluster, details string) {
	l.disconnections = append(l.disconnections, details)
}
func (*leaderTransitionListener) OnMessage(*AeronCluster, int64, *atomic.Buffer, int32, int32, *logbuffer.Header) {
}
func (*leaderTransitionListener) OnNewLeader(*AeronCluster, int64, int32) {}
func (l *leaderTransitionListener) OnError(ac *AeronCluster, details string) {
	l.errors = append(l.errors, details)
	l.errorSessionID = ac.ClusterSessionId()
	l.terminal = ac.IsClosed()
}

func newLeaderTransitionTestClient(t *testing.T) (*AeronCluster, *leaderTransitionListener, *testCredentialsSupplier) {
	t.Helper()
	listener := &leaderTransitionListener{}
	supplier := &testCredentialsSupplier{credentials: []byte("original-credentials"), calls: 1}
	opts := NewOptions()
	opts.CredentialsSupplier = supplier
	ac := newAeronClusterState(opts, listener)
	ac.state = clientConnected
	ac.clusterSessionId = 11
	ac.leadershipTermId = 7
	ac.leaderMemberId = 1
	ac.ingressPub = newConnectTestPublication(t)
	ac.memberByIdMap[1] = &memberIngress{memberId: 1, endpoint: "old", publication: ac.ingressPub}
	ac.egressSub = aeron.NewSubscription(nil, "aeron:ipc", 1, 102, -1, nil, nil)
	return ac, listener, supplier
}

func newLeaderTransitionTestImages(t *testing.T) (
	*aeron.Subscription,
	aeron.Image,
	aeron.Image,
	func(int32, int64, int32) aeron.Image,
	func(int64),
) {
	t.Helper()
	cnc := atomic.MakeBuffer(make([]byte, 8192))
	metadata := counters.InitAndWrapMetaData(cnc, 0, 1024+12*64, 1024+2*64, 1024, 1024, 0)
	var commandRing rb.ManyToOne
	commandRing.Init(metadata.ToDriverBuf.Get())
	var proxy driver.Proxy
	proxy.Init(&commandRing)
	receiver, err := broadcast.NewReceiver(metadata.ToClientsBuf.Get())
	if err != nil {
		t.Fatal(err)
	}
	var conductor aeron.ClientConductor
	conductor.Init(&proxy, broadcast.NewCopyReceiver(receiver), time.Hour, time.Duration(1<<62), time.Hour, time.Hour, metadata)
	t.Cleanup(func() {
		if err := conductor.Close(); err != nil {
			t.Error(err)
		}
	})
	registrationID, err := conductor.AddSubscription("aeron:ipc", 102)
	if err != nil {
		t.Fatal(err)
	}
	conductor.OnSubscriptionReady(registrationID, -1)
	subscription, err := conductor.FindSubscription(registrationID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := subscription.Close(); err != nil {
			t.Error(err)
		}
	})

	newImage := func(sessionID int32, correlationID int64, positionID int32) aeron.Image {
		filename := filepath.Join(t.TempDir(), fmt.Sprintf("egress-%d-logbuffers.bin", sessionID))
		logLength := logbuffer.TermMinLength*logbuffer.PartitionCount + logbuffer.LogMetaDataLength
		if err := os.WriteFile(filename, make([]byte, logLength), 0o600); err != nil {
			t.Fatal(err)
		}
		conductor.OnAvailableImage(102, sessionID, filename, "test", positionID, registrationID, correlationID)
		image := subscription.ImageBySessionID(sessionID)
		if image == nil {
			t.Fatalf("session %d image was not added", sessionID)
		}
		return image
	}
	current := newImage(101, 1001, 0)
	other := newImage(202, 2002, 1)
	started := make(chan struct{}, 1)
	conductor.Start(connectTestConductorIdle{started: started})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("conductor did not start")
	}
	removeImage := func(correlationID int64) {
		conductor.OnUnavailableImage(correlationID, registrationID)
	}
	return subscription, current, other, newImage, removeImage
}

func TestNewLeaderTimeoutFailsClosedWithoutStartingNewSession(t *testing.T) {
	ac, listener, supplier := newLeaderTransitionTestClient(t)
	ac.onDisconnected()
	ac.awaitTimeoutTime = time.Now().Add(-time.Millisecond).UnixMilli()

	if work := ac.Poll(); work != 1 {
		t.Fatalf("timeout work=%d, want 1", work)
	}
	if !ac.IsClosed() || !listener.terminal || listener.errorSessionID != 11 {
		t.Fatalf("timeout state=%v terminal=%v error session=%d", ac.state, listener.terminal, listener.errorSessionID)
	}
	if len(listener.errors) != 1 || len(listener.disconnections) != 1 {
		t.Fatalf("timeout notifications: errors=%v disconnections=%v", listener.errors, listener.disconnections)
	}
	for i := 0; i < 3; i++ {
		ac.Poll()
	}
	if supplier.calls != 1 || len(listener.errors) != 1 || len(listener.disconnections) != 1 || ac.state != clientClosed {
		t.Fatalf("terminal transition retried: credential calls=%d errors=%v disconnections=%v state=%v",
			supplier.calls, listener.errors, listener.disconnections, ac.state)
	}
}

func TestEgressImageCloseStartsBoundedNewLeaderTransition(t *testing.T) {
	ac, listener, _ := newLeaderTransitionTestClient(t)
	publication := ac.ingressPub
	ac.egressSub, ac.egressImage, _, _, _ = newLeaderTransitionTestImages(t)
	if err := ac.egressImage.Close(); err != nil {
		t.Fatal(err)
	}
	if !ac.egressSub.IsConnected() {
		t.Fatal("the unrelated egress image is not open")
	}

	if work := ac.Poll(); work != 1 {
		t.Fatalf("egress close work=%d, want 1", work)
	}
	if ac.state != clientAwaitNewLeader || ac.ingressPub != nil || !publication.IsClosed() {
		t.Fatalf("egress close state=%v ingress=%v closed=%v", ac.state, ac.ingressPub, publication.IsClosed())
	}
	if ac.awaitTimeoutTime <= time.Now().UnixMilli() || len(listener.errors) != 0 {
		t.Fatalf("egress close did not start a bounded transition: deadline=%d errors=%v", ac.awaitTimeoutTime, listener.errors)
	}

	ac.awaitTimeoutTime = time.Now().Add(-time.Millisecond).UnixMilli()
	if work := ac.Poll(); work != 1 || !ac.IsClosed() || len(listener.errors) != 1 {
		t.Fatalf("bounded transition did not terminate: work=%d state=%v errors=%v", work, ac.state, listener.errors)
	}
}

func testTransportHeader(sessionID int32) *logbuffer.Header {
	buffer := atomic.MakeBuffer(make([]byte, logbuffer.DataFrameHeader.Length))
	return new(logbuffer.Header).Wrap(buffer.Ptr(), buffer.Capacity()).SetSessionId(sessionID)
}

func encodeClusterEvent(t *testing.T, event interface {
	SbeBlockLength() uint16
	SbeTemplateId() uint16
	SbeSchemaId() uint16
	SbeSchemaVersion() uint16
	Encode(*codecs.SbeGoMarshaller, io.Writer, bool) error
}) *atomic.Buffer {
	t.Helper()
	header := codecs.MessageHeader{
		BlockLength: event.SbeBlockLength(),
		TemplateId:  event.SbeTemplateId(),
		SchemaId:    event.SbeSchemaId(),
		Version:     event.SbeSchemaVersion(),
	}
	writer := new(bytes.Buffer)
	marshaller := codecs.NewSbeGoMarshaller()
	if err := header.Encode(marshaller, writer); err != nil {
		t.Fatal(err)
	}
	if err := event.Encode(marshaller, writer, true); err != nil {
		t.Fatal(err)
	}
	return atomic.MakeBuffer(writer.Bytes())
}

func TestConnectSuccessWithRemovedSourceImageStartsNewLeaderTransition(t *testing.T) {
	ac, _, _ := newLeaderTransitionTestClient(t)
	subscription, _, _, addImage, removeImage := newLeaderTransitionTestImages(t)
	ac.egressSub = subscription
	const sourceSessionID int32 = 303
	const sourceCorrelationID int64 = 3003
	addImage(sourceSessionID, sourceCorrelationID, 2)
	removeImage(sourceCorrelationID)
	if ac.egressSub.ImageBySessionID(sourceSessionID) != nil || !ac.egressSub.IsConnected() {
		t.Fatal("source image removal fixture is invalid")
	}
	ac.state = clientAwaitConnectReply
	ac.correlationId = 42
	ac.clusterSessionId = cluster.NullValue
	event := &codecs.SessionEvent{
		ClusterSessionId: 11,
		CorrelationId:    42,
		LeadershipTermId: 7,
		LeaderMemberId:   1,
		Code:             codecs.EventCode.OK,
		Version:          int32(protocolSemanticVersion),
	}
	buffer := encodeClusterEvent(t, event)

	ac.onFragment(buffer, 0, buffer.Capacity(), testTransportHeader(sourceSessionID))
	if !ac.IsConnected() || ac.ClusterSessionId() != 11 {
		t.Fatal("connect-success message was not applied before the image check")
	}
	if work := ac.pollEgress(10); work != 1 || ac.state != clientAwaitNewLeader {
		t.Fatalf("missing connect-success image work=%d state=%v", work, ac.state)
	}
}

func TestNewLeaderWithRemovedSourceImageReplacesOldImageAndStartsTransition(t *testing.T) {
	ac, _, _ := newLeaderTransitionTestClient(t)
	subscription, oldImage, _, addImage, removeImage := newLeaderTransitionTestImages(t)
	ac.egressSub, ac.egressImage = subscription, oldImage
	const sourceSessionID int32 = 303
	const sourceCorrelationID int64 = 3003
	addImage(sourceSessionID, sourceCorrelationID, 2)
	removeImage(sourceCorrelationID)
	if ac.egressImage.IsClosed() || !ac.egressSub.IsConnected() {
		t.Fatal("old-image fixture is not open")
	}
	ac.state = clientAwaitNewLeader
	event := &codecs.NewLeaderEvent{
		ClusterSessionId: 11,
		LeadershipTermId: 8,
		LeaderMemberId:   2,
		IngressEndpoints: []byte("1=old,2=new"),
	}
	ac.opts.IngressEndpoints = "1=old,2=new"
	ac.memberByIdMap[2] = &memberIngress{memberId: 2, endpoint: "new", publication: newConnectTestPublication(t)}
	buffer := encodeClusterEvent(t, event)

	ac.onFragment(buffer, 0, buffer.Capacity(), testTransportHeader(sourceSessionID))
	if ac.LeadershipTermId() != 8 || ac.LeaderMemberId() != 2 {
		t.Fatal("NewLeader message was not applied before the image check")
	}
	if work := ac.pollEgress(10); work != 1 || ac.state != clientAwaitNewLeader {
		t.Fatalf("missing NewLeader image work=%d state=%v", work, ac.state)
	}
}

func TestValidNewLeaderKeepsSessionAndSkipsAuthentication(t *testing.T) {
	ac, listener, supplier := newLeaderTransitionTestClient(t)
	ac.onDisconnected()
	ac.opts.IngressEndpoints = "1=old,2=new"
	ac.memberByIdMap[2] = &memberIngress{memberId: 2, endpoint: "new", publication: newConnectTestPublication(t)}
	event := codecs.NewLeaderEvent{
		ClusterSessionId: 11,
		LeadershipTermId: 8,
		LeaderMemberId:   2,
		IngressEndpoints: []byte("1=old,2=new"),
	}
	writer := new(bytes.Buffer)
	if err := event.Encode(ac.marshaller, writer, true); err != nil {
		t.Fatal(err)
	}
	buffer := atomic.MakeBuffer(writer.Bytes())

	ac.onNewLeaderEvent(buffer, 0, buffer.Capacity(), event.SbeSchemaVersion(), event.SbeBlockLength())
	if work := ac.Poll(); work != 1 {
		t.Fatalf("new leader connection work=%d, want 1", work)
	}
	if !ac.IsConnected() || ac.ClusterSessionId() != 11 || ac.LeadershipTermId() != 8 || ac.LeaderMemberId() != 2 {
		t.Fatalf("new leader changed session or failed to reconnect: state=%v session=%d term=%d leader=%d",
			ac.state, ac.ClusterSessionId(), ac.LeadershipTermId(), ac.LeaderMemberId())
	}
	if supplier.calls != 1 || len(listener.errors) != 0 {
		t.Fatalf("new leader reauthenticated or failed: credential calls=%d errors=%v", supplier.calls, listener.errors)
	}
}

func TestAeronClusterCodecsAreIsolatedPerClient(t *testing.T) {
	const iterations = 1000

	clients := []*AeronCluster{
		newAeronClusterState(NewOptions(), nil),
		newAeronClusterState(NewOptions(), nil),
	}
	events := []*atomic.Buffer{
		encodeSessionEvent(t, 101),
		encodeSessionEvent(t, 202),
	}

	start := make(chan struct{})
	errs := make(chan error, len(clients))
	var wg sync.WaitGroup
	for i, ac := range clients {
		wg.Add(1)
		go func(ac *AeronCluster, event *atomic.Buffer, responseChannel string) {
			defer wg.Done()
			<-start
			for iteration := 0; iteration < iterations; iteration++ {
				encoded, err := ac.encodeConnectRequest(int64(iteration+1), responseChannel)
				if err != nil {
					errs <- fmt.Errorf("encode connect request: %w", err)
					return
				}
				if encoded.Capacity() <= cluster.SBEHeaderLength {
					errs <- fmt.Errorf("encoded connect request is too short: %d", encoded.Capacity())
					return
				}
				ac.onFragment(event, 0, event.Capacity(), nil)
			}
		}(ac, events[i], fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", 9000+i))
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func encodeSessionEvent(t *testing.T, correlationID int64) *atomic.Buffer {
	t.Helper()

	event := codecs.SessionEvent{
		ClusterSessionId: 1,
		CorrelationId:    correlationID,
		LeadershipTermId: 2,
		LeaderMemberId:   0,
		Code:             codecs.EventCode.ERROR,
		Version:          int32(protocolSemanticVersion),
		Detail:           []byte("ignored test event"),
	}
	header := codecs.MessageHeader{
		BlockLength: event.SbeBlockLength(),
		TemplateId:  event.SbeTemplateId(),
		SchemaId:    event.SbeSchemaId(),
		Version:     event.SbeSchemaVersion(),
	}
	marshaller := codecs.NewSbeGoMarshaller()
	writer := new(bytes.Buffer)
	if err := header.Encode(marshaller, writer); err != nil {
		t.Fatalf("encode session event header: %v", err)
	}
	if err := event.Encode(marshaller, writer, true); err != nil {
		t.Fatalf("encode session event: %v", err)
	}
	return atomic.MakeBuffer(writer.Bytes())
}
