package client

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
)

// The interface keeps missing APIs a behavior failure rather than a build error.
func closeLocalForTest(t *testing.T, ac *AeronCluster) {
	t.Helper()
	closer, ok := interface{}(ac).(interface{ CloseLocal() })
	if !ok {
		t.Fatal("AeronCluster has no protocol-free local cleanup API")
	}
	closer.CloseLocal()
}

func TestSendKeepAliveIdlesOnlyBetweenAttempts(t *testing.T) {
	ac, _, idle := newCloseTestClient(t)
	if ac.SendKeepAlive() {
		t.Fatal("backpressured keepalive reported success")
	}
	if idle.calls != 2 {
		t.Fatalf("idle calls = %d, want 2 between three attempts", idle.calls)
	}
}

func TestCloseLocalReleasesAllMemberPublicationsFromEveryState(t *testing.T) {
	for state := clientDisconnected; state <= clientClosed; state++ {
		t.Run(fmt.Sprint(state), func(t *testing.T) {
			ac, offers, idle := newCloseTestClient(t, 64)
			leader, other := ac.ingressPub, newConnectTestPublication(t)
			ac.leaderMemberId = 1
			members := []*memberIngress{{memberId: 1, publication: leader}, {memberId: 2, publication: other}, {memberId: 3, publication: leader}}
			for _, member := range members {
				ac.memberByIdMap[member.memberId] = member
			}
			ac.state = state
			ac.connectRequestBuffer = atomic.MakeBuffer([]byte{1})
			ac.challengeResponseBuffer = atomic.MakeBuffer([]byte{2})
			ac.authenticationDeadline = time.Now().Add(time.Minute)
			ac.nextAuthenticationOfferTime = time.Now().Add(time.Second)
			ac.authenticationOfferAttempts = 3
			ac.supplyingCredentials = true
			ac.correlationId = 13
			ac.awaitTimeoutTime = 42
			ac.nextRetryConnectTime = 99
			closeLocalForTest(t, ac)
			closeLocalForTest(t, ac)
			ac.Close()
			if len(offers.offers) != 0 || idle.calls != 0 {
				t.Fatalf("local close offers=%d idle=%d", len(offers.offers), idle.calls)
			}
			if !leader.IsClosed() || !other.IsClosed() {
				t.Fatal("local close left a member publication open")
			}
			for _, member := range members {
				if member.publication != nil {
					t.Fatal("local close retained a member publication reference")
				}
			}
			if !ac.IsClosed() || ac.ingressPub != nil || ac.egressSub != nil || ac.aeronClient != nil || len(ac.memberByIdMap) != 0 {
				t.Fatal("local close retained owned resources")
			}
			if ac.connectRequestBuffer != nil || ac.challengeResponseBuffer != nil || !ac.authenticationDeadline.IsZero() || !ac.nextAuthenticationOfferTime.IsZero() || ac.authenticationOfferAttempts != 0 || ac.supplyingCredentials || ac.correlationId != cluster.NullValue || ac.clusterSessionId != cluster.NullValue || ac.awaitTimeoutTime != 0 || ac.nextRetryConnectTime != 0 {
				t.Fatal("local close retained authentication or reconnect state")
			}
			if ac.Poll() != 0 || ac.Offer(atomic.MakeBuffer([]byte{1}), 0, 1) != aeron.NotConnected || ac.TryCloseSession() || tryKeepAliveForTest(t, ac) || ac.SendKeepAlive() {
				t.Fatal("local close allowed subsequent activity")
			}
		})
	}
}

func TestCloseLocalWithNilIngressStillClosesMembers(t *testing.T) {
	ac, offers, _ := newCloseTestClient(t)
	publication := ac.ingressPub
	ac.memberByIdMap[2] = &memberIngress{memberId: 2, publication: publication}
	ac.ingressPub = nil
	closeLocalForTest(t, ac)
	if !publication.IsClosed() || len(offers.offers) != 0 {
		t.Fatal("nil ingress prevented member cleanup")
	}
}

func TestCloseThenCloseLocalDoesNotResend(t *testing.T) {
	ac, offers, _ := newCloseTestClient(t, 64, 64)
	other := newConnectTestPublication(t)
	ac.memberByIdMap[2] = &memberIngress{memberId: 2, publication: other}
	ac.Close()
	closeLocalForTest(t, ac)
	ac.Close()
	if len(offers.offers) != 1 || !other.IsClosed() {
		t.Fatalf("offers=%d non-leader closed=%v", len(offers.offers), other.IsClosed())
	}
}

func TestCloseLocalAfterClosedSessionEvent(t *testing.T) {
	ac, offers, _ := newCloseTestClient(t, 64)
	publication := ac.ingressPub
	event := codecs.SessionEvent{ClusterSessionId: 11, Code: codecs.EventCode.CLOSED, Detail: []byte("session closed")}
	writer := new(bytes.Buffer)
	if err := event.Encode(ac.marshaller, writer, true); err != nil {
		t.Fatal(err)
	}
	buffer := atomic.MakeBuffer(writer.Bytes())
	ac.onSessionEvent(buffer, 0, buffer.Capacity(), event.SbeSchemaVersion(), event.SbeBlockLength())
	if !ac.IsClosed() || publication.IsClosed() {
		t.Fatal("fixture did not reach protocol CLOSED with resources still open")
	}
	closeLocalForTest(t, ac)
	if !publication.IsClosed() || ac.ingressPub != nil || len(offers.offers) != 0 {
		t.Fatal("protocol CLOSED skipped local resource cleanup")
	}
}

func TestCloseLocalAfterAuthenticationFailure(t *testing.T) {
	ac, offers, _ := newCloseTestClient(t, 64)
	publication := ac.ingressPub
	ac.state = clientAwaitConnectReply
	ac.failAuthentication(errors.New("terminal authentication test failure"))
	if !ac.IsClosed() || publication.IsClosed() {
		t.Fatal("fixture did not reach terminal authentication state with resources")
	}
	closeLocalForTest(t, ac)
	if !publication.IsClosed() || len(offers.offers) != 0 {
		t.Fatal("authentication failure prevented local cleanup")
	}
}

func TestPendingClosePollThenCloseLocalDoesNotResend(t *testing.T) {
	ac, offers, _ := newCloseTestClient(t, 64)
	publication := ac.ingressPub
	ac.state = clientPendingClose
	if work := ac.Poll(); work != 1 {
		t.Fatalf("pending close work=%d", work)
	}
	closeLocalForTest(t, ac)
	ac.Close()
	if !publication.IsClosed() || len(offers.offers) != 0 {
		t.Fatal("pending cleanup sent a session close request")
	}
}
