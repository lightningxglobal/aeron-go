package client

import (
	"errors"
	"testing"

	"github.com/lirm/aeron-go/aeron"
)

// constructionProbe replaces the resource steps of NewAeronCluster and records
// every call, so a spec can fail one step and count the closes.
type constructionProbe struct {
	connectErr      error
	subscriptionErr error
	closeErr        error

	client       *aeron.Aeron
	subscription *aeron.Subscription
	connects     int
	adds         int
	closed       []*aeron.Aeron
}

func (p *constructionProbe) steps() constructionSteps {
	return constructionSteps{
		connect: func(*aeron.Context) (*aeron.Aeron, error) {
			p.connects++
			if p.connectErr != nil {
				return nil, p.connectErr
			}
			p.client = new(aeron.Aeron)
			return p.client, nil
		},
		addSubscription: func(*aeron.Aeron, string, int32) (*aeron.Subscription, error) {
			p.adds++
			if p.subscriptionErr != nil {
				return nil, p.subscriptionErr
			}
			p.subscription = new(aeron.Subscription)
			return p.subscription, nil
		},
		closeAeron: func(client *aeron.Aeron) error {
			p.closed = append(p.closed, client)
			return p.closeErr
		},
	}
}

func constructionTestOptions() *Options {
	opts := NewOptions()
	opts.IngressChannel = "aeron:udp"
	opts.IngressEndpoints = "0=localhost:20000"
	opts.EgressChannel = "aeron:udp?endpoint=localhost:0"
	return opts
}

func TestNewAeronClusterValidationFailureCreatesNothing(t *testing.T) {
	ipcWithEndpoints := constructionTestOptions()
	ipcWithEndpoints.IngressChannel = "aeron:ipc"
	badChannel := constructionTestOptions()
	badChannel.IngressChannel = "not-a-channel"
	for _, tc := range []struct {
		name     string
		options  *Options
		listener EgressListener
	}{
		{name: "nil listener", options: constructionTestOptions()},
		{name: "unparsable ingress channel", options: badChannel, listener: &connectTestListener{}},
		{name: "IPC ingress with endpoints", options: ipcWithEndpoints, listener: &connectTestListener{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := &constructionProbe{}
			client, err := newAeronCluster(probe.steps(), aeron.NewContext(), tc.options, tc.listener)
			if client != nil || err == nil {
				t.Fatalf("newAeronCluster = (%v, %v), want (nil, error)", client, err)
			}
			if probe.connects != 0 || probe.adds != 0 || len(probe.closed) != 0 {
				t.Fatalf("connects=%d adds=%d closes=%d, want nothing created or closed",
					probe.connects, probe.adds, len(probe.closed))
			}
		})
	}
}

func TestNewAeronClusterConnectFailureHasNothingToClose(t *testing.T) {
	want := errors.New("connect failed")
	probe := &constructionProbe{connectErr: want}
	client, err := newAeronCluster(probe.steps(), aeron.NewContext(), constructionTestOptions(), &connectTestListener{})
	if client != nil || !errors.Is(err, want) {
		t.Fatalf("newAeronCluster = (%v, %v), want (nil, %v)", client, err, want)
	}
	if probe.adds != 0 || len(probe.closed) != 0 {
		t.Fatalf("adds=%d closes=%d, want 0 and 0", probe.adds, len(probe.closed))
	}
}

func TestNewAeronClusterSubscriptionFailureClosesAeronClientOnce(t *testing.T) {
	want := errors.New("egress subscription rejected")
	probe := &constructionProbe{subscriptionErr: want}
	client, err := newAeronCluster(probe.steps(), aeron.NewContext(), constructionTestOptions(), &connectTestListener{})
	if client != nil || err != want {
		t.Fatalf("newAeronCluster = (%v, %v), want (nil, the unwrapped %v)", client, err, want)
	}
	if len(probe.closed) != 1 || probe.closed[0] != probe.client {
		t.Fatalf("closed = %v, want exactly the connected client %p once", probe.closed, probe.client)
	}
}

func TestNewAeronClusterSubscriptionFailureKeepsCleanupError(t *testing.T) {
	want := errors.New("egress subscription rejected")
	cleanup := errors.New("conductor did not stop")
	probe := &constructionProbe{subscriptionErr: want, closeErr: cleanup}
	client, err := newAeronCluster(probe.steps(), aeron.NewContext(), constructionTestOptions(), &connectTestListener{})
	if client != nil || !errors.Is(err, want) || !errors.Is(err, cleanup) {
		t.Fatalf("newAeronCluster = (%v, %v), want nil and both %v and %v", client, err, want, cleanup)
	}
	if len(probe.closed) != 1 {
		t.Fatalf("closes = %d, want 1", len(probe.closed))
	}
}

func TestNewAeronClusterSuccessTransfersOwnershipWithoutClosing(t *testing.T) {
	probe := &constructionProbe{}
	client, err := newAeronCluster(probe.steps(), aeron.NewContext(), constructionTestOptions(), &connectTestListener{})
	if err != nil {
		t.Fatalf("newAeronCluster: %v", err)
	}
	if len(probe.closed) != 0 {
		t.Fatalf("closes = %d on success, want 0", len(probe.closed))
	}
	if client.aeronClient != probe.client || client.egressSub != probe.subscription {
		t.Fatalf("client owns (%p, %p), want (%p, %p)",
			client.aeronClient, client.egressSub, probe.client, probe.subscription)
	}
}
