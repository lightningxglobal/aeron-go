//go:build aeron

package client

import (
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	aeronatomic "github.com/lirm/aeron-go/aeron/atomic"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// Using the constructor verifies that the owned Aeron client and egress are real
// resources, including when the protocol state is already CLOSED.
func TestJavaClusterCloseLocalReleasesOwnedResources(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	for _, state := range []clientState{clientConnected, clientClosed} {
		ac, listener := connectJavaAuthClient(t, fixture, &javaAuthCredentials{initial: []byte("direct-ok"), response: func([]byte) []byte { return nil }})
		awaitJavaAuthConnected(t, ac, listener)
		position := ac.ingressPub.Position()
		if !tryKeepAliveForTest(t, ac) {
			t.Fatal("real publication did not accept keepalive")
		}
		if advance := ac.ingressPub.Position() - position; advance != 64 {
			t.Fatalf("real keepalive advanced %d bytes, want one 64-byte aligned frame", advance)
		}
		owned, egress, leader := ac.aeronClient, ac.egressSub, ac.ingressPub
		other, err := owned.AddPublication("aeron:ipc?term-length=64k", 105)
		if err != nil {
			t.Fatal(err)
		}
		ac.memberByIdMap[99] = &memberIngress{memberId: 99, publication: other}
		ac.state = state
		calls := 0
		ac.closeOffer = func(*aeronatomic.Buffer) int64 { calls++; return 64 }
		closeLocalForTest(t, ac)
		closeLocalForTest(t, ac)
		ac.Close()
		if calls != 0 {
			t.Fatalf("local cleanup sent %d close requests", calls)
		}
		if !owned.IsClosed() || !egress.IsClosed() || !leader.IsClosed() || !other.IsClosed() {
			t.Fatal("local cleanup left a real owned resource open")
		}
		if ac.aeronClient != nil || ac.egressSub != nil || ac.ingressPub != nil || len(ac.memberByIdMap) != 0 {
			t.Fatal("local cleanup retained owned references")
		}
	}
}

// The conductor owns cleanup after driver loss and reports release failures
// through the Aeron ErrorHandler before CloseLocal closes the remaining resources.
func TestJavaClusterCloseLocalContinuesAfterDriverLoss(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	listener := &javaAuthListener{}
	options := NewOptions()
	options.IngressChannel = "aeron:udp"
	options.IngressEndpoints = fixture.ingressEndpoints
	options.CredentialsSupplier = &javaAuthCredentials{initial: []byte("direct-ok"), response: func([]byte) []byte { return nil }}
	notifications := make(chan error, 16)
	ctx := aeron.NewContext().AeronDir(fixture.clientAeronDir).MediaDriverTimeout(time.Second).ErrorHandler(func(err error) { notifications <- err })
	ac, err := NewAeronCluster(ctx, options, listener)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ac.Close)
	awaitJavaAuthConnected(t, ac, listener)
	owned, egress, leader := ac.aeronClient, ac.egressSub, ac.ingressPub
	// This member uses a healthy independent conductor: it must still be closed
	// after the conductor reports the real leader resource release failure.
	other := newConnectTestPublication(t)
	ac.memberByIdMap[99] = &memberIngress{memberId: 99, publication: other}
	if err := fixture.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	// Await all three notifications so the conductor has taken release ownership.
	// The initial heartbeat notification alone does not establish that ordering.
	for i := 0; i < 3; i++ {
		select {
		case err := <-notifications:
			if i == 0 {
				if !strings.Contains(err.Error(), "MediaDriver keepalive") {
					t.Fatalf("expected driver-loss notification, got %v", err)
				}
			} else if err.Error() != "driver is inactive" {
				t.Fatalf("expected publication/subscription release failure, got %v", err)
			}
		case <-deadline.C:
			t.Fatalf("received %d of 3 driver-loss and release notifications", i)
		}
	}
	core, entries := observer.New(zap.WarnLevel)
	original := logger.Sugar()
	logger.SetSugar(zap.New(core).Sugar())
	t.Cleanup(func() { logger.SetSugar(original) })
	closeLocalForTest(t, ac)
	if !owned.IsClosed() || !leader.IsClosed() || !egress.IsClosed() || !other.IsClosed() {
		t.Fatal("release failure prevented remaining cleanup")
	}

	n := entries.Len()
	closeLocalForTest(t, ac)
	ac.Close()
	if entries.Len() != n {
		t.Fatal("repeated cleanup retried failed releases")
	}
	select {
	case err := <-notifications:
		t.Fatalf("cleanup repeated an error notification: %v", err)
	default:
	}
}
