//go:build aeron

package client

import (
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
)

func TestJavaClusterFailoverPreservesAuthenticatedPrincipal(t *testing.T) {
	fixture := startJavaAuthFixture(t, 3)
	credentials := &javaAuthCredentials{
		initial:  []byte("failover-ok"),
		response: func([]byte) []byte { return nil },
	}
	client, listener := connectJavaAuthClient(t, fixture, credentials)
	awaitJavaAuthConnected(t, client, listener)
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-failover"), 0)
	originalSessionID := client.ClusterSessionId()
	originalTermID := client.LeadershipTermId()
	originalLeaderID := client.LeaderMemberId()
	initialCalls, challengeCalls := credentials.callCounts()
	fixture.commandAndAwait(t, "STOP_LEADER", "LEADER_STOPPED")
	pollJavaAuthUntil(t, client, func() bool {
		_, newLeaders, _, errors := listener.snapshot()
		if len(errors) != 0 {
			t.Fatalf("failover cluster error: %v", errors)
		}
		return newLeaders > 0 && client.IsConnected()
	})
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-failover"), 1)
	afterInitialCalls, afterChallengeCalls := credentials.callCounts()
	if client.ClusterSessionId() != originalSessionID {
		t.Fatalf("cluster session changed across failover: got %d want %d", client.ClusterSessionId(), originalSessionID)
	}
	if client.LeadershipTermId() <= originalTermID || client.LeaderMemberId() == originalLeaderID {
		t.Fatalf("leader did not change: term %d->%d leader %d->%d",
			originalTermID, client.LeadershipTermId(), originalLeaderID, client.LeaderMemberId())
	}
	if afterInitialCalls != initialCalls || afterChallengeCalls != challengeCalls {
		t.Fatalf("authentication supplier called during failover: initial %d->%d challenge %d->%d",
			initialCalls, afterInitialCalls, challengeCalls, afterChallengeCalls)
	}
}

func TestJavaClusterLeaderLossTimeoutFailsClosedWithoutNewSession(t *testing.T) {
	fixture := startJavaAuthFixture(t, 3)
	credentials := &javaAuthCredentials{
		initial:  []byte("failover-ok"),
		response: func([]byte) []byte { return nil },
	}
	client, listener := connectJavaAuthClient(t, fixture, credentials)
	client.opts.NewLeaderTimeout = 250 * time.Millisecond
	awaitJavaAuthConnected(t, client, listener)
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-failover"), 0)
	originalSessionID := client.ClusterSessionId()
	initialCalls, challengeCalls := credentials.callCounts()
	fixture.commandAndAwait(t, "STOP_CLUSTER", "CLUSTER_STOPPED")

	pollJavaAuthUntil(t, client, func() bool { return client.IsClosed() })
	for i := 0; i < 3; i++ {
		client.Poll()
	}
	afterInitialCalls, afterChallengeCalls := credentials.callCounts()
	_, newLeaders, messages, errors := listener.snapshot()
	disconnections := listener.disconnectionSnapshot()
	if afterInitialCalls != initialCalls || afterChallengeCalls != challengeCalls {
		t.Fatalf("leader timeout reauthenticated: initial %d->%d challenge %d->%d",
			initialCalls, afterInitialCalls, challengeCalls, afterChallengeCalls)
	}
	if newLeaders != 0 || len(messages) != 1 {
		t.Fatalf("unexpected post-loss activity: new leaders=%d messages=%q", newLeaders, messages)
	}
	if len(errors) != 1 || len(disconnections) != 1 || !strings.Contains(errors[0], "timed out waiting for new leader") {
		t.Fatalf("leader timeout notifications were not explicit and singular: errors=%v disconnections=%v",
			errors, disconnections)
	}
	if client.ClusterSessionId() != originalSessionID {
		t.Fatalf("terminal transition changed session ID: got %d want %d", client.ClusterSessionId(), originalSessionID)
	}
	client.CloseLocal()
}

func TestJavaClusterLeaderLossTimeoutReleasesOwnedResources(t *testing.T) {
	fixture := startJavaAuthFixture(t, 3)
	credentials := &javaAuthCredentials{initial: []byte("failover-ok"), response: func([]byte) []byte { return nil }}
	client, listener := connectJavaAuthClient(t, fixture, credentials)
	t.Cleanup(client.CloseLocal)
	client.opts.NewLeaderTimeout = 250 * time.Millisecond
	awaitJavaAuthConnected(t, client, listener)
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-failover"), 0)
	owned, egress, leader := client.aeronClient, client.egressSub, client.ingressPub
	other, err := owned.AddPublication("aeron:ipc?term-length=64k", 105)
	if err != nil {
		t.Fatal(err)
	}
	client.memberByIdMap[99] = &memberIngress{memberId: 99, publication: other}
	sessionID := client.ClusterSessionId()
	initialCalls, challengeCalls := credentials.callCounts()
	closeOffers := 0
	client.closeOffer = func(*atomic.Buffer) int64 { closeOffers++; return 64 }
	fixture.commandAndAwait(t, "STOP_CLUSTER", "CLUSTER_STOPPED")
	pollJavaAuthUntil(t, client, func() bool { return client.IsClosed() })
	for i := 0; i < 3; i++ {
		client.Poll()
	}
	if !owned.IsClosed() || !egress.IsClosed() || !leader.IsClosed() || !other.IsClosed() {
		t.Fatal("leader timeout left an owned Aeron client, egress subscription, or member publication open")
	}
	if client.aeronClient != nil || client.egressSub != nil || client.ingressPub != nil || len(client.memberByIdMap) != 0 {
		t.Fatal("leader timeout retained owned resource references")
	}
	afterInitialCalls, afterChallengeCalls := credentials.callCounts()
	_, newLeaders, messages, errors := listener.snapshot()
	if client.ClusterSessionId() != sessionID || closeOffers != 0 || afterInitialCalls != initialCalls || afterChallengeCalls != challengeCalls {
		t.Fatal("leader timeout changed session or sent a close/connect request")
	}
	if newLeaders != 0 || len(messages) != 1 || len(errors) != 1 || len(listener.disconnectionSnapshot()) != 1 {
		t.Fatalf("terminal activity or notifications repeated: leaders=%d messages=%q errors=%v", newLeaders, messages, errors)
	}
	client.CloseLocal()
}
