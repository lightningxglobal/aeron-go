package client

import (
	"bytes"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type closeTestOffers struct {
	results []int64
	offers  [][]byte
}

func (o *closeTestOffers) offer(buffer *atomic.Buffer) int64 {
	o.offers = append(o.offers, append([]byte(nil), buffer.GetBytesArray(0, buffer.Capacity())...))
	if len(o.results) == 0 {
		return aeron.BackPressured
	}
	result := o.results[0]
	o.results = o.results[1:]
	return result
}

type closeTestIdle struct{ calls int }

func (i *closeTestIdle) Idle(int) { i.calls++ }

func newCloseTestClient(t *testing.T, results ...int64) (*AeronCluster, *closeTestOffers, *closeTestIdle) {
	t.Helper()
	idle := &closeTestIdle{}
	opts := NewOptions()
	opts.IdleStrategy = idle
	client := newAeronClusterState(opts, &connectTestListener{})
	client.ingressPub = newConnectTestPublication(t)
	client.state = clientConnected
	client.leadershipTermId = 7
	client.clusterSessionId = 11
	offers := &closeTestOffers{results: append([]int64(nil), results...)}
	client.closeOffer = offers.offer
	return client, offers, idle
}

func expectedCloseRequest() []byte {
	buffer := codecs.MakeClusterMessageBuffer(cluster.SessionCloseRequestTemplateId, 16)
	buffer.PutInt64(cluster.SBEHeaderLength, 7)
	buffer.PutInt64(cluster.SBEHeaderLength+8, 11)
	return buffer.GetBytesArray(0, buffer.Capacity())
}

func TestTryCloseSessionSucceedsWithinThreeOffers(t *testing.T) {
	client, offers, idle := newCloseTestClient(t, aeron.BackPressured, aeron.AdminAction, 64)

	if !client.TryCloseSession() {
		t.Fatal("close request was not reported successful")
	}
	if len(offers.offers) != 3 {
		t.Fatalf("close offers = %d, want 3", len(offers.offers))
	}
	for i, offer := range offers.offers {
		if !bytes.Equal(offer, expectedCloseRequest()) {
			t.Fatalf("close offer %d changed bytes: %x", i, offer)
		}
	}
	if idle.calls != 0 {
		t.Fatalf("close request idled %d times", idle.calls)
	}
}

func TestTryCloseSessionReportsPersistentBackpressure(t *testing.T) {
	client, offers, idle := newCloseTestClient(t,
		aeron.BackPressured, aeron.AdminAction, aeron.BackPressured, aeron.AdminAction)

	if client.TryCloseSession() {
		t.Fatal("persistently pressured close request reported success")
	}
	if len(offers.offers) != 3 {
		t.Fatalf("close offers = %d, want bounded 3", len(offers.offers))
	}
	if idle.calls != 0 {
		t.Fatalf("close request idled %d times", idle.calls)
	}
}

func TestTryCloseSessionDoesNotRetryAfterSuccessfulOffer(t *testing.T) {
	client, offers, idle := newCloseTestClient(t, 64, aeron.BackPressured)

	if !client.TryCloseSession() {
		t.Fatal("successful close request reported failure")
	}
	if len(offers.offers) != 1 {
		t.Fatalf("close offers = %d, want 1", len(offers.offers))
	}
	if idle.calls != 0 {
		t.Fatalf("close request idled %d times", idle.calls)
	}
}

func TestTryCloseSessionDoesNotRetryTerminalPublicationResults(t *testing.T) {
	for _, result := range []int64{aeron.NotConnected, aeron.PublicationClosed, -99} {
		t.Run(aeronResultName(result), func(t *testing.T) {
			client, offers, idle := newCloseTestClient(t, result, 64)

			if client.TryCloseSession() {
				t.Fatal("terminal close result reported success")
			}
			if len(offers.offers) != 1 {
				t.Fatalf("close offers = %d, want 1", len(offers.offers))
			}
			if idle.calls != 0 {
				t.Fatalf("close request idled %d times", idle.calls)
			}
			if result == aeron.NotConnected || result == aeron.PublicationClosed {
				if client.state != clientAwaitNewLeader || client.ingressPub != nil {
					t.Fatalf("disconnect result left state=%v publication=%v", client.state, client.ingressPub)
				}
			}
		})
	}
}

func TestTryCloseSessionMaxPositionEntersPendingCloseThenPollCleansUp(t *testing.T) {
	client, offers, idle := newCloseTestClient(t, aeron.MaxPositionExceeded, 64)
	publication := client.ingressPub
	client.connectRequestBuffer = atomic.MakeBuffer([]byte{1})
	client.challengeResponseBuffer = atomic.MakeBuffer([]byte{2})
	client.authenticationDeadline = time.Now().Add(time.Minute)
	client.authenticationOfferAttempts = 2
	client.nextAuthenticationOfferTime = time.Now().Add(time.Second)
	client.correlationId = 13

	if client.TryCloseSession() {
		t.Fatal("maximum-position close result reported success")
	}
	if client.IsConnected() || client.state != clientPendingClose {
		t.Fatalf("maximum position left state=%v connected=%v", client.state, client.IsConnected())
	}
	if client.ingressPub != nil || !publication.IsClosed() {
		t.Fatal("maximum position did not close and clear ingress publication")
	}
	if len(offers.offers) != 1 || idle.calls != 0 {
		t.Fatalf("maximum-position close offers=%d idle=%d, want 1 and 0", len(offers.offers), idle.calls)
	}

	if work := client.Poll(); work != 1 {
		t.Fatalf("pending-close Poll work=%d, want 1", work)
	}
	if !client.IsClosed() || client.connectRequestBuffer != nil || client.challengeResponseBuffer != nil ||
		client.correlationId != cluster.NullValue || client.clusterSessionId != cluster.NullValue ||
		!client.authenticationDeadline.IsZero() || client.authenticationOfferAttempts != 0 ||
		!client.nextAuthenticationOfferTime.IsZero() {
		t.Fatal("pending-close Poll did not complete local and authentication cleanup")
	}
	if len(offers.offers) != 1 {
		t.Fatalf("pending Close sent another close request: offers=%d", len(offers.offers))
	}
}

func TestTryCloseSessionReturnsFalseWhenDisconnected(t *testing.T) {
	client, offers, idle := newCloseTestClient(t, 64)
	client.state = clientAwaitNewLeader

	if client.TryCloseSession() {
		t.Fatal("disconnected client reported close request success")
	}
	if len(offers.offers) != 0 || idle.calls != 0 {
		t.Fatalf("disconnected close performed offers=%d idle=%d", len(offers.offers), idle.calls)
	}
}

func TestCloseStillReleasesResourcesWhenCloseRequestBackpressured(t *testing.T) {
	core, entries := observer.New(zap.WarnLevel)
	originalSugar := logger.Sugar()
	logger.SetSugar(zap.New(core).Sugar())
	t.Cleanup(func() { logger.SetSugar(originalSugar) })

	client, offers, idle := newCloseTestClient(t,
		aeron.BackPressured, aeron.AdminAction, aeron.BackPressured, aeron.AdminAction)
	publication := client.ingressPub
	client.Close()

	if !client.IsClosed() || client.ingressPub != nil || !publication.IsClosed() {
		t.Fatal("Close did not release the local ingress publication")
	}
	if len(offers.offers) != 3 || idle.calls != 0 {
		t.Fatalf("Close request offers=%d idle=%d, want 3 and 0", len(offers.offers), idle.calls)
	}
	logs := entries.All()
	if len(logs) != 1 || logs[0].Message != "cluster session close request was not sent" {
		t.Fatalf("close failure logs=%v, want one visible warning", logs)
	}
}

func aeronResultName(result int64) string {
	switch result {
	case aeron.NotConnected:
		return "not-connected"
	case aeron.PublicationClosed:
		return "publication-closed"
	case aeron.MaxPositionExceeded:
		return "max-position-exceeded"
	default:
		return "unknown-negative"
	}
}
