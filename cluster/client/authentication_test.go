package client

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
)

type testCredentialsSupplier struct {
	credentials []byte
	err         error
	calls       int
}

func (s *testCredentialsSupplier) EncodedCredentials() ([]byte, error) {
	s.calls++
	return s.credentials, s.err
}

func (s *testCredentialsSupplier) OnChallenge([]byte) ([]byte, error) {
	return nil, nil
}

// The fixture is hand encoded: SBE header, correlation 42, stream 102,
// protocol 0.2.0, response channel "aeron:ipc", then empty credentials.
var emptyCredentialsConnectRequest = []byte{
	0x10, 0x00, 0x03, 0x00, 0x6f, 0x00, 0x08, 0x00,
	0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	0x66, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
	0x09, 0x00, 0x00, 0x00, 'a', 'e', 'r', 'o', 'n', ':', 'i', 'p', 'c',
	0x00, 0x00, 0x00, 0x00,
}

func TestConnectRequestDefaultsToEmptyCredentials(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts *Options
	}{
		{"default", NewOptions()},
		{"nil supplier", &Options{EgressStreamId: 102}},
		{"explicit null", &Options{EgressStreamId: 102, CredentialsSupplier: NullCredentialsSupplier{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ac := newAeronClusterState(tc.opts, nil)
			buffer, err := ac.encodeConnectRequest(42, "aeron:ipc")
			if err != nil {
				t.Fatal(err)
			}
			if got := buffer.GetBytesArray(0, buffer.Capacity()); !bytes.Equal(got, emptyCredentialsConnectRequest) {
				t.Fatalf("connect request = %x, want %x", got, emptyCredentialsConnectRequest)
			}
		})
	}
}

func TestConnectRequestUsesEncodedCredentials(t *testing.T) {
	supplier := &testCredentialsSupplier{credentials: []byte{0x00, 0xff, 0x7f, 0x80}}
	opts := NewOptions()
	opts.CredentialsSupplier = supplier
	ac := newAeronClusterState(opts, nil)
	if err := ac.prepareConnectRequest(42, "aeron:ipc"); err != nil {
		t.Fatal(err)
	}
	want := append([]byte(nil), emptyCredentialsConnectRequest[:37]...)
	want = append(want, 0x04, 0x00, 0x00, 0x00, 0x00, 0xff, 0x7f, 0x80)
	if got := ac.connectRequestBuffer.GetBytesArray(0, ac.connectRequestBuffer.Capacity()); !bytes.Equal(got, want) {
		t.Fatalf("connect request = %x, want %x", got, want)
	}
	// Mutation and repeated preparation must not change a pending request.
	supplier.credentials[1] = 0x01
	if err := ac.prepareConnectRequest(99, "aeron:udp?endpoint=localhost:1234"); err != nil {
		t.Fatal(err)
	}
	if supplier.calls != 1 {
		t.Fatalf("supplier calls = %d, want 1 per prepared request", supplier.calls)
	}
	if ac.correlationId != 42 {
		t.Fatalf("pending correlation = %d, want 42", ac.correlationId)
	}
	if got := ac.connectRequestBuffer.GetBytesArray(0, ac.connectRequestBuffer.Capacity()); !bytes.Equal(got, want) {
		t.Fatalf("pending connect request changed: %x", got)
	}
}

func TestEncodedCredentialsSupplierErrorIsReported(t *testing.T) {
	const secret = "private-test-credential"
	supplier := &testCredentialsSupplier{credentials: []byte(secret), err: errors.New(secret)}
	opts := NewOptions()
	opts.CredentialsSupplier = supplier
	ac := newAeronClusterState(opts, nil)
	err := ac.prepareConnectRequest(42, "aeron:ipc")
	if err == nil || !strings.Contains(err.Error(), "credentials") {
		t.Fatalf("expected a credentials error, got %v", err)
	}
	if strings.Contains(err.Error(), secret) || errors.Is(err, supplier.err) {
		t.Fatal("credentials error exposed the supplier error")
	}
	if supplier.calls != 1 || ac.connectRequestBuffer != nil {
		t.Fatalf("failed preparation: supplier calls=%d, buffer=%v", supplier.calls, ac.connectRequestBuffer)
	}
}

func TestOversizedCredentialsAreRejected(t *testing.T) {
	for _, size := range []int{4096, 4097} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			const secret = "private-test-credential"
			credentials := bytes.Repeat([]byte("x"), size)
			copy(credentials, secret)
			supplier := &testCredentialsSupplier{credentials: credentials}
			opts := NewOptions()
			opts.CredentialsSupplier = supplier
			ac := newAeronClusterState(opts, nil)
			err := ac.prepareConnectRequest(42, "aeron:ipc")
			if supplier.calls != 1 {
				t.Fatalf("supplier calls = %d, want 1", supplier.calls)
			}
			if size == 4096 {
				if err != nil {
					t.Fatal(err)
				}
				got := ac.connectRequestBuffer.GetBytesArray(41, int32(size))
				if !bytes.Equal(got, credentials) {
					t.Fatal("maximum-length credentials were not encoded intact")
				}
			} else {
				if err == nil || strings.Contains(err.Error(), secret) {
					t.Fatalf("expected sanitized oversized credentials error, got %v", err)
				}
				if ac.connectRequestBuffer != nil {
					t.Fatal("oversized credentials produced a pending request")
				}
			}
		})
	}
}

// Only the connect Offer result is scripted; the client stores a real publication
// and still performs the real Poll, create, await, prepare, send, and Close paths.
type connectTestOffers struct {
	publication *aeron.Publication
	results     []int64
	offers      [][]byte
}

func (p *connectTestOffers) offer(buffer *atomic.Buffer) int64 {
	p.offers = append(p.offers, buffer.GetBytesArray(0, buffer.Capacity()))
	if len(p.results) == 0 {
		return aeron.BackPressured
	}
	result := p.results[0]
	p.results = p.results[1:]
	return result
}

// Wait for the real conductor loop to start so Close also waits for it to finish
// and releases its mapped publication buffers before the test directory is removed.
type connectTestConductorIdle struct{ started chan struct{} }

func (s connectTestConductorIdle) Idle(int) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	time.Sleep(time.Millisecond)
}

func newConnectTestPublication(t *testing.T) *aeron.Publication {
	t.Helper()
	filename := filepath.Join(t.TempDir(), "connect-logbuffers.bin")
	logLength := logbuffer.TermMinLength*logbuffer.PartitionCount + logbuffer.LogMetaDataLength
	if err := os.WriteFile(filename, make([]byte, logLength), 0600); err != nil {
		t.Fatal(err)
	}
	buffers := logbuffer.Wrap(filename)
	t.Cleanup(func() {
		if err := buffers.Close(); err != nil {
			t.Error(err)
		}
	})
	buffers.Meta().MTULen.Set(1408)
	buffers.Meta().IsConnected.Set(1)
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
	// No driver updates the fixture heartbeat; its timeout must exceed the current epoch.
	conductor.Init(&proxy, broadcast.NewCopyReceiver(receiver), time.Hour, time.Duration(1<<62), time.Hour, time.Hour, metadata)
	t.Cleanup(func() {
		if err := conductor.Close(); err != nil {
			t.Error(err)
		}
	})
	registrationID, err := conductor.AddPublication("aeron:ipc", 101)
	if err != nil {
		t.Fatal(err)
	}
	conductor.OnNewPublication(101, 1, 0, 0, filename, registrationID, registrationID)
	publication, err := conductor.FindPublication(registrationID)
	if err != nil {
		t.Fatal(err)
	}
	// Cleanup is LIFO: enqueue the publication for release before stopping the
	// conductor, so its final drain cannot run before the publication is queued.
	t.Cleanup(func() {
		if err := publication.Close(); err != nil {
			t.Error(err)
		}
	})
	started := make(chan struct{}, 1)
	conductor.Start(connectTestConductorIdle{started: started})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("conductor did not start")
	}
	return publication
}

type connectTestListener struct {
	errors          []string
	terminalAtError bool
}

func (*connectTestListener) OnConnect(*AeronCluster)            {}
func (*connectTestListener) OnDisconnect(*AeronCluster, string) {}
func (*connectTestListener) OnMessage(*AeronCluster, int64, *atomic.Buffer, int32, int32, *logbuffer.Header) {
}
func (*connectTestListener) OnNewLeader(*AeronCluster, int64, int32) {}
func (l *connectTestListener) OnError(ac *AeronCluster, details string) {
	l.errors = append(l.errors, details)
	l.terminalAtError = ac.IsClosed() && ac.connectRequestBuffer == nil && ac.correlationId == cluster.NullValue && ac.awaitTimeoutTime == 0 && ac.nextRetryConnectTime == 0
}

func newConnectTestClient(t *testing.T, supplier *testCredentialsSupplier, member bool) (*AeronCluster, *connectTestOffers, *connectTestListener, *int) {
	opts := NewOptions()
	opts.CredentialsSupplier = supplier
	listener := &connectTestListener{}
	ac := newAeronClusterState(opts, listener)
	publication := &connectTestOffers{publication: newConnectTestPublication(t)}
	ac.connectOffer = publication.offer
	if member {
		opts.IngressEndpoints = "0=localhost:9000"
		ac.memberByIdMap[0] = &memberIngress{memberId: 0, endpoint: "localhost:9000", publication: publication.publication}
	} else {
		ac.ingressPub = publication.publication
	}
	correlationCalls := 0
	ac.nextCorrelationID = func() int64 { correlationCalls++; return int64(41 + correlationCalls) }
	ac.resolveResponseChannel = func() string { return "aeron:ipc" }
	ac.state = clientCreatePublications
	return ac, publication, listener, &correlationCalls
}

func TestConnectCredentialFailuresAreTerminal(t *testing.T) {
	for _, member := range []bool{false, true} {
		path := "direct"
		if member {
			path = "member"
		}
		for _, failure := range []string{"supplier error", "oversized"} {
			t.Run(path+"/"+failure, func(t *testing.T) {
				const secret = "private-test-credential"
				supplier := &testCredentialsSupplier{credentials: []byte(secret)}
				if failure == "supplier error" {
					supplier.err = errors.New(secret)
				} else {
					supplier.credentials = append(supplier.credentials, bytes.Repeat([]byte("x"), 4097-len(secret))...)
				}
				ac, publication, listener, correlationCalls := newConnectTestClient(t, supplier, member)
				ac.Poll()
				ac.Poll()
				if len(listener.errors) != 1 || strings.Contains(listener.errors[0], secret) || !strings.Contains(listener.errors[0], "credentials") {
					t.Fatalf("expected one sanitized visible credentials error, got %v", listener.errors)
				}
				if !listener.terminalAtError || !ac.IsClosed() || ac.IsConnected() || ac.connectRequestBuffer != nil || ac.correlationId != cluster.NullValue || ac.awaitTimeoutTime != 0 || ac.nextRetryConnectTime != 0 {
					t.Fatal("permanent credential failure did not terminate and clear the handshake")
				}
				for i := 0; i < 5; i++ {
					ac.Poll()
				}
				if supplier.calls != 1 || *correlationCalls != 1 || len(publication.offers) != 0 || len(listener.errors) != 1 || !ac.IsClosed() {
					t.Fatalf("terminal client retried: supplier=%d correlation=%d offers=%d errors=%d", supplier.calls, *correlationCalls, len(publication.offers), len(listener.errors))
				}
				ac.Close()
				if !publication.publication.IsClosed() || ac.ingressPub != nil || !ac.IsClosed() {
					t.Fatal("Close did not release ingress after terminal credential failure")
				}
			})
		}
	}
}

func TestConnectRequestOfferRetriesKeepPreparedRequest(t *testing.T) {
	for _, member := range []bool{false, true} {
		path := "direct"
		if member {
			path = "member"
		}
		t.Run(path, func(t *testing.T) {
			supplier := &testCredentialsSupplier{credentials: []byte{0x00, 0xff, 0x7f, 0x80}}
			ac, publication, listener, correlationCalls := newConnectTestClient(t, supplier, member)
			publication.results = []int64{aeron.BackPressured, aeron.AdminAction, 64}
			want := append([]byte(nil), emptyCredentialsConnectRequest[:37]...)
			want = append(want, 0x04, 0x00, 0x00, 0x00, 0x00, 0xff, 0x7f, 0x80)
			ac.Poll()
			for attempt := 0; attempt < 3; attempt++ {
				ac.Poll()
				if len(publication.offers) != attempt+1 || !bytes.Equal(publication.offers[attempt], want) || ac.correlationId != 42 || supplier.calls != 1 || *correlationCalls != 1 {
					t.Fatalf("offer %d changed credentials/correlation: offers=%x correlation=%d supplier calls=%d correlation calls=%d", attempt, publication.offers, ac.correlationId, supplier.calls, *correlationCalls)
				}
				if attempt < 2 {
					if ac.state != clientAwaitPublicationConnected || ac.connectRequestBuffer == nil {
						t.Fatal("retryable Offer discarded pending request")
					}
					supplier.credentials[1] = 0x01
				} else if ac.state != clientAwaitConnectReply || ac.connectRequestBuffer != nil || ac.awaitTimeoutTime <= time.Now().UnixMilli() {
					t.Fatal("successful Offer did not clear request and await its correlated reply")
				}
			}
			if len(listener.errors) != 0 {
				t.Fatalf("retry produced visible errors: %v", listener.errors)
			}
		})
	}
}

func TestConnectRequestNewAttemptDiscardsPendingRequest(t *testing.T) {
	for _, member := range []bool{false, true} {
		path := "direct"
		if member {
			path = "member"
		}
		t.Run(path, func(t *testing.T) {
			supplier := &testCredentialsSupplier{credentials: []byte{0xaa}}
			ac, publication, _, correlationCalls := newConnectTestClient(t, supplier, member)
			publication.results = []int64{aeron.BackPressured, 64}
			ac.Poll()
			ac.Poll()
			if ac.connectRequestBuffer == nil {
				t.Fatal("first offer did not retain pending request")
			}
			supplier.credentials[0] = 0xbb
			ac.awaitTimeoutTime = 0
			ac.Poll()
			if ac.state != clientDisconnected {
				t.Fatal("publication timeout did not disconnect")
			}
			ac.nextRetryConnectTime = 0
			ac.Poll()
			if ac.state != clientCreatePublications {
				t.Fatal("disconnected client did not begin a new connection attempt")
			}
			ac.Poll()
			if ac.connectRequestBuffer != nil || ac.state != clientAwaitPublicationConnected {
				t.Fatal("publication creation carried the stale request into the new attempt")
			}
			ac.Poll()
			want := append([]byte(nil), emptyCredentialsConnectRequest[:37]...)
			want[8] = 43
			want = append(want, 0x01, 0x00, 0x00, 0x00, 0xbb)
			if len(publication.offers) != 2 || !bytes.Equal(publication.offers[1], want) || supplier.calls != 2 || *correlationCalls != 2 || ac.correlationId != 43 || ac.connectRequestBuffer != nil || ac.state != clientAwaitConnectReply {
				t.Fatalf("new connection reused stale request: offers=%x correlation=%d supplier=%d correlation calls=%d", publication.offers, ac.correlationId, supplier.calls, *correlationCalls)
			}
		})
	}
}

func TestConnectRequestDefaultOfferUsesConcretePublication(t *testing.T) {
	supplier := &testCredentialsSupplier{credentials: []byte{0xaa}}
	ac, publication, _, calls := newConnectTestClient(t, supplier, false)
	ac.connectOffer = nil
	ac.Poll()
	ac.Poll()
	// The real publication's zero position limit back-pressures this request.
	if ac.state != clientAwaitPublicationConnected || ac.connectRequestBuffer == nil || supplier.calls != 1 || *calls != 1 || len(publication.offers) != 0 || publication.publication.Position() != 0 {
		t.Fatal("default connect Offer did not use the real publication")
	}
}
