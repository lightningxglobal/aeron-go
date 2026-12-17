package cluster

import (
	"errors"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestContainerClientSessionConnectDisconnectLifecycle(t *testing.T) {
	publications := []*aeron.Publication{{}, {}}
	adds := 0
	closes := 0
	agent := &ClusteredServiceAgent{
		clientSessionTestOps: &clientSessionTestOps{
			addPublication: func(_ *aeron.Aeron, channel string, streamID int32) (*aeron.Publication, error) {
				if channel != "aeron:ipc" || streamID != 104 {
					t.Fatalf("add publication = (%q, %d), want (aeron:ipc, 104)", channel, streamID)
				}
				publication := publications[adds]
				adds++
				return publication, nil
			},
			closePublication: func(publication *aeron.Publication) error {
				if publication != publications[closes] {
					t.Fatalf("closed publication %p, want %p", publication, publications[closes])
				}
				closes++
				return nil
			},
		},
	}
	session, err := newContainerClientSession(7, 104, "aeron:ipc", nil, agent)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}

	if err := session.connect(nil); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := session.connect(nil); err != nil {
		t.Fatalf("idempotent connect: %v", err)
	}
	if adds != 1 || session.response != publications[0] {
		t.Fatalf("after connect: adds = %d, response = %p; want one add and first publication", adds, session.response)
	}

	session.disconnect()
	session.disconnect()
	if closes != 1 || session.response != nil {
		t.Fatalf("after disconnect: closes = %d, response = %p; want one close and nil response", closes, session.response)
	}
	if err := session.connect(nil); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if adds != 2 || session.response != publications[1] {
		t.Fatalf("after reconnect: adds = %d, response = %p; want two adds and second publication", adds, session.response)
	}
}

func TestContainerClientSessionConnectReturnsRegistrationError(t *testing.T) {
	want := errors.New("registration failed")
	agent := &ClusteredServiceAgent{
		clientSessionTestOps: &clientSessionTestOps{
			addPublication: func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
				return nil, want
			},
		},
	}
	session := &containerClientSession{responseChannel: "aeron:ipc", responseStreamId: 104, agent: agent}

	if err := session.connect(nil); !errors.Is(err, want) {
		t.Fatalf("connect error = %v, want %v", err, want)
	}
	if session.response != nil {
		t.Fatal("failed connect retained a publication")
	}
}

func TestContainerClientSessionConstructorDoesNotConnect(t *testing.T) {
	agent := &ClusteredServiceAgent{}

	session, err := newContainerClientSession(7, 104, "aeron:ipc", []byte("principal"), agent)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	if session.response != nil {
		t.Fatal("new session connected a response publication")
	}
}

func TestContainerClientSessionOfferFollowsRoleAndConnection(t *testing.T) {
	agent := &ClusteredServiceAgent{
		role:                Follower,
		sessionMsgHdrBuffer: codecs.MakeClusterMessageBuffer(SessionMessageHeaderTemplateId, SessionMessageHdrBlockLength),
	}
	session := &containerClientSession{id: 7, agent: agent}
	payload := atomic.MakeBuffer([]byte("payload"))

	if result := session.Offer(payload, 0, payload.Capacity(), nil); result != ClientSessionMockedOffer {
		t.Fatalf("follower offer = %d, want %d", result, ClientSessionMockedOffer)
	}
	agent.role = Leader
	if result := session.Offer(payload, 0, payload.Capacity(), nil); result != aeron.NotConnected {
		t.Fatalf("leader offer without publication = %d, want %d", result, aeron.NotConnected)
	}
}

func TestSessionClaimDoesNotExposeStaleBody(t *testing.T) {
	agent := &ClusteredServiceAgent{role: Follower}
	s := containerClientSession{agent: agent}
	var claim logbuffer.Claim
	if b, pos, handled := s.TryClaim(4, &claim); b != nil || pos != ClientSessionMockedOffer || !handled {
		t.Fatalf("follower: %v %d %v", b, pos, handled)
	}
	agent.role = Leader
	if b, pos, handled := s.TryClaim(4, &claim); b != nil || pos != aeron.NotConnected || !handled {
		t.Fatalf("disconnected: %v %d %v", b, pos, handled)
	}
	agent.sessionMsgHdrBuffer = codecs.MakeClusterMessageBuffer(SessionMessageHeaderTemplateId, SessionMessageHdrBlockLength)
	s.response = &aeron.Publication{}
	for _, n := range []int32{-1, 0, 1<<31 - 1} {
		if b, pos, handled := s.TryClaim(n, &claim); b != nil || pos != 0 || handled {
			t.Fatalf("length %d: %v %d %v", n, b, pos, handled)
		}
	}
}
