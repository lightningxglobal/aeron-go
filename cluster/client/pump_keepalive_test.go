package client

import (
	"bytes"
	"fmt"
	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
	"testing"
)

func tryKeepAliveForTest(t *testing.T, ac *AeronCluster) bool {
	t.Helper()
	sender, ok := interface{}(ac).(interface{ TrySendKeepAlive() bool })
	if !ok {
		t.Fatal("AeronCluster has no single-offer keepalive API")
	}
	return sender.TrySendKeepAlive()
}

func newKeepAliveTestClient(t *testing.T, results ...int64) (*AeronCluster, *closeTestOffers, *closeTestIdle) {
	t.Helper()
	ac, _, idle := newCloseTestClient(t)
	offers := &closeTestOffers{results: results}
	ac.keepAliveOffer = offers.offer
	ac.keepAliveBuffer.PutInt64(cluster.SBEHeaderLength, 7)
	ac.keepAliveBuffer.PutInt64(cluster.SBEHeaderLength+8, 11)
	ac.leaderMemberId = 1
	ac.memberByIdMap[1] = &memberIngress{memberId: 1, publication: ac.ingressPub}
	return ac, offers, idle
}

func TestTrySendKeepAliveUsesOneOfferAndTracksResult(t *testing.T) {
	for _, tc := range []struct {
		result  int64
		success bool
		state   clientState
		closes  bool
	}{
		{64, true, clientConnected, false}, {aeron.BackPressured, false, clientConnected, false},
		{aeron.AdminAction, false, clientConnected, false}, {aeron.NotConnected, false, clientAwaitNewLeader, true},
		{aeron.PublicationClosed, false, clientAwaitNewLeader, true}, {aeron.MaxPositionExceeded, false, clientPendingClose, true},
		{0, false, clientConnected, false}, {-99, false, clientConnected, false},
	} {
		t.Run(fmt.Sprint(tc.result), func(t *testing.T) {
			ac, offers, idle := newKeepAliveTestClient(t, tc.result, 64)
			publication, member := ac.ingressPub, ac.memberByIdMap[1]
			if got := tryKeepAliveForTest(t, ac); got != tc.success {
				t.Fatalf("success=%v want %v", got, tc.success)
			}
			if len(offers.offers) != 1 || idle.calls != 0 {
				t.Fatalf("offers=%d idle=%d want 1/0", len(offers.offers), idle.calls)
			}
			if ac.state != tc.state || publication.IsClosed() != tc.closes {
				t.Fatalf("state=%v closed=%v", ac.state, publication.IsClosed())
			}
			if tc.closes && (ac.ingressPub != nil || member.publication != nil) {
				t.Fatal("terminal result retained leader publication")
			}
		})
	}
}

func TestTrySendKeepAliveRequiresConnectedIngress(t *testing.T) {
	for state := clientDisconnected; state <= clientClosed; state++ {
		if state == clientConnected {
			continue
		}
		t.Run(fmt.Sprint(state), func(t *testing.T) {
			ac, offers, idle := newKeepAliveTestClient(t, 64)
			ac.state = state
			if tryKeepAliveForTest(t, ac) || len(offers.offers) != 0 || idle.calls != 0 || ac.state != state {
				t.Fatal("non-connected keepalive attempted ingress")
			}
		})
	}
	ac, offers, idle := newKeepAliveTestClient(t, 64)
	ac.ingressPub = nil
	if tryKeepAliveForTest(t, ac) || len(offers.offers) != 0 || idle.calls != 0 {
		t.Fatal("nil ingress keepalive attempted ingress")
	}
}

func TestTrySendKeepAlivePreservesWireBytesAndUpdatedTerm(t *testing.T) {
	ac, offers, _ := newKeepAliveTestClient(t, 64, 64)
	if !tryKeepAliveForTest(t, ac) {
		t.Fatal("first keepalive failed")
	}
	// Literal schema-v8 header (block length 16, template 5, schema 111, version 8), term 7, session 11.
	want := []byte{16, 0, 5, 0, 111, 0, 8, 0, 7, 0, 0, 0, 0, 0, 0, 0, 11, 0, 0, 0, 0, 0, 0, 0}
	if !bytes.Equal(offers.offers[0], want) {
		t.Fatalf("keepalive bytes=%x want %x", offers.offers[0], want)
	}
	// Exercise the actual leader event and Poll transition before offering again.
	ac.opts.IngressEndpoints = "1=old,2=new"
	ac.memberByIdMap[1].endpoint = "old"
	ac.memberByIdMap[2] = &memberIngress{memberId: 2, endpoint: "new", publication: newConnectTestPublication(t)}
	event := codecs.NewLeaderEvent{ClusterSessionId: 11, LeadershipTermId: 9, LeaderMemberId: 2, IngressEndpoints: []byte("1=old,2=new")}
	writer := new(bytes.Buffer)
	if err := event.Encode(ac.marshaller, writer, true); err != nil {
		t.Fatal(err)
	}
	buffer := atomic.MakeBuffer(writer.Bytes())
	ac.onNewLeaderEvent(buffer, 0, buffer.Capacity(), event.SbeSchemaVersion(), event.SbeBlockLength())
	if work := ac.Poll(); work != 1 || !ac.IsConnected() {
		t.Fatalf("new leader connection work=%d state=%v", work, ac.state)
	}
	if !tryKeepAliveForTest(t, ac) {
		t.Fatal("updated-term keepalive failed")
	}
	want[8] = 9
	if !bytes.Equal(offers.offers[1], want) {
		t.Fatalf("updated-term bytes=%x want %x", offers.offers[1], want)
	}
}

func TestSendKeepAliveBoundsAttemptsAndStopsOnTerminalResults(t *testing.T) {
	for _, tc := range []struct {
		name          string
		results       []int64
		success       bool
		offers, idles int
		state         clientState
	}{
		{"retry-success", []int64{aeron.BackPressured, aeron.AdminAction, 64}, true, 3, 2, clientConnected},
		{"pressure", []int64{aeron.BackPressured, aeron.BackPressured, aeron.BackPressured, 64}, false, 3, 2, clientConnected},
		{"success", []int64{64}, true, 1, 0, clientConnected},
		{"second-success", []int64{aeron.AdminAction, 64}, true, 2, 1, clientConnected},
		{"not-connected", []int64{aeron.NotConnected, 64}, false, 1, 0, clientAwaitNewLeader},
		{"closed", []int64{aeron.PublicationClosed, 64}, false, 1, 0, clientAwaitNewLeader},
		{"max-position", []int64{aeron.MaxPositionExceeded, 64}, false, 1, 0, clientPendingClose},
		{"zero", []int64{0, 64}, false, 1, 0, clientConnected},
		{"unknown", []int64{-99, 64}, false, 1, 0, clientConnected},
		{"terminal-after-pressure", []int64{aeron.BackPressured, aeron.NotConnected, 64}, false, 2, 1, clientAwaitNewLeader},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ac, offers, idle := newKeepAliveTestClient(t, tc.results...)
			if got := ac.SendKeepAlive(); got != tc.success {
				t.Fatalf("success=%v want %v", got, tc.success)
			}
			if len(offers.offers) != tc.offers || idle.calls != tc.idles || ac.state != tc.state {
				t.Fatalf("offers=%d idle=%d state=%v want %d/%d/%v", len(offers.offers), idle.calls, ac.state, tc.offers, tc.idles, tc.state)
			}
		})
	}
}
