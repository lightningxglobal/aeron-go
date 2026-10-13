//go:build aeron

package client

import (
	"sync/atomic"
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

// A stopped driver makes real Publication/Subscription.Close return errors.
// The owner closes outside the error handler after the timeout notification.
func TestJavaClusterCloseLocalContinuesAfterDriverLoss(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	listener := &javaAuthListener{}
	options := NewOptions()
	options.IngressChannel = "aeron:udp"
	options.IngressEndpoints = fixture.ingressEndpoints
	options.CredentialsSupplier = &javaAuthCredentials{initial: []byte("direct-ok"), response: func([]byte) []byte { return nil }}
	var notifications atomic.Int32
	ctx := aeron.NewContext().AeronDir(fixture.clientAeronDir).MediaDriverTimeout(time.Second).ErrorHandler(func(error) { notifications.Add(1) })
	ac, err := NewAeronCluster(ctx, options, listener)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ac.Close)
	awaitJavaAuthConnected(t, ac, listener)
	owned, egress, leader := ac.aeronClient, ac.egressSub, ac.ingressPub
	// This member uses a healthy independent conductor: it must still be closed
	// after the real leader resource release fails.
	other := newConnectTestPublication(t)
	ac.memberByIdMap[99] = &memberIngress{memberId: 99, publication: other}
	if err := fixture.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for notifications.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if notifications.Load() == 0 {
		t.Fatal("no driver-loss notification")
	}
	core, entries := observer.New(zap.WarnLevel)
	original := logger.Sugar()
	logger.SetSugar(zap.New(core).Sugar())
	t.Cleanup(func() { logger.SetSugar(original) })
	closeLocalForTest(t, ac)
	if !owned.IsClosed() || !leader.IsClosed() || !egress.IsClosed() || !other.IsClosed() {
		t.Fatal("release failure prevented remaining cleanup")
	}
	if entries.FilterMessage("error closing ingress publication: driver is inactive").Len() != 1 || entries.FilterMessage("error closing egress subscription: driver is inactive").Len() != 1 {
		t.Fatalf("resource release failures were not visible: %v", entries.All())
	}
	n := entries.Len()
	closeLocalForTest(t, ac)
	ac.Close()
	if entries.Len() != n {
		t.Fatal("repeated cleanup retried failed releases")
	}
}
