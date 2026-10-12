package client

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/broadcast"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/driver"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	rb "github.com/lirm/aeron-go/aeron/ringbuffer"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type testCredentialsSupplier struct {
	credentials       []byte
	err               error
	calls             int
	challengeResponse []byte
	challengeErr      error
	challengeCalls    int
	challenges        [][]byte
	onEncoded         func()
	onChallenge       func()
}

func (s *testCredentialsSupplier) EncodedCredentials() ([]byte, error) {
	s.calls++
	if s.onEncoded != nil {
		s.onEncoded()
	}
	return s.credentials, s.err
}

func (s *testCredentialsSupplier) OnChallenge(challenge []byte) ([]byte, error) {
	s.challengeCalls++
	s.challenges = append(s.challenges, append([]byte(nil), challenge...))
	if s.onChallenge != nil {
		s.onChallenge()
	}
	return s.challengeResponse, s.challengeErr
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
	onError         func(*AeronCluster)
}

func (*connectTestListener) OnConnect(*AeronCluster)            {}
func (*connectTestListener) OnDisconnect(*AeronCluster, string) {}
func (*connectTestListener) OnMessage(*AeronCluster, int64, *atomic.Buffer, int32, int32, *logbuffer.Header) {
}
func (*connectTestListener) OnNewLeader(*AeronCluster, int64, int32) {}
func (l *connectTestListener) OnError(ac *AeronCluster, details string) {
	l.errors = append(l.errors, details)
	l.terminalAtError = ac.IsClosed() && ac.connectRequestBuffer == nil && ac.correlationId == cluster.NullValue && ac.awaitTimeoutTime == 0 && ac.nextRetryConnectTime == 0 && ac.challengeResponseBuffer == nil && ac.clusterSessionId == cluster.NullValue && ac.authenticationDeadline.IsZero() && ac.authenticationOfferAttempts == 0 && ac.nextAuthenticationOfferTime.IsZero()
	if l.onError != nil {
		l.onError(ac)
	}
}

func newConnectTestClient(t *testing.T, supplier *testCredentialsSupplier, member bool) (*AeronCluster, *connectTestOffers, *connectTestListener, *int) {
	opts := NewOptions()
	opts.CredentialsSupplier = supplier
	listener := &connectTestListener{}
	ac := newAeronClusterState(opts, listener)
	publication := &connectTestOffers{publication: newConnectTestPublication(t)}
	ac.connectOffer = publication.offer
	clock := time.Now()
	ac.authenticationNow = func() time.Time { return clock }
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
				advanceAuthenticationTime(ac, 10*time.Millisecond)
				ac.Poll()
				if len(publication.offers) != attempt+1 || !bytes.Equal(publication.offers[attempt], want) || ac.correlationId != 42 || supplier.calls != 1 || *correlationCalls != 1 {
					t.Fatalf("offer %d changed credentials/correlation: offers=%x correlation=%d supplier calls=%d correlation calls=%d", attempt, publication.offers, ac.correlationId, supplier.calls, *correlationCalls)
				}
				if attempt < 2 {
					if ac.state != clientAwaitPublicationConnected || ac.connectRequestBuffer == nil {
						t.Fatal("retryable Offer discarded pending request")
					}
					supplier.credentials[1] = 0x01
				} else if ac.state != clientAwaitConnectReply || ac.connectRequestBuffer != nil || ac.awaitTimeoutTime != 0 || !ac.authenticationTime().Before(ac.authenticationDeadline) {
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
			// Generation creation must clear a pending connect request. Once
			// authentication starts, deadline expiry is terminal rather than reconnecting.
			ac.state = clientCreatePublications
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

// Challenge/response fixtures follow the Java SBE layout: header, two int64s,
// and uint32-length-prefixed opaque bytes. Expected response bytes are hand encoded.
var challengeResponseFixture = []byte{
	0x10, 0x00, 0x08, 0x00, 0x6f, 0x00, 0x08, 0x00,
	0x2b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	0x65, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	0x04, 0x00, 0x00, 0x00, 0x00, 0xff, 0x7f, 0x80,
}

func challengeFixture(correlation, session int64, challenge []byte) *atomic.Buffer {
	wire := make([]byte, 28+len(challenge))
	copy(wire, []byte{0x10, 0x00, 0x07, 0x00, 0x6f, 0x00, 0x08, 0x00})
	binary.LittleEndian.PutUint64(wire[8:], uint64(correlation))
	binary.LittleEndian.PutUint64(wire[16:], uint64(session))
	binary.LittleEndian.PutUint32(wire[24:], uint32(len(challenge)))
	copy(wire[28:], challenge)
	return atomic.MakeBuffer(wire)
}

func newChallengeTestClient(t *testing.T, member bool) (*AeronCluster, *connectTestOffers, *connectTestListener, *testCredentialsSupplier, *int, *int) {
	t.Helper()
	supplier := &testCredentialsSupplier{challengeResponse: []byte{0x00, 0xff, 0x7f, 0x80}}
	ac, offers, listener, correlations := newConnectTestClient(t, supplier, member)
	offers.results = []int64{64}
	ac.Poll()
	ac.Poll()
	if ac.state != clientAwaitConnectReply || ac.correlationId != 42 {
		t.Fatal("fixture did not send initial connect request")
	}
	offers.offers = nil
	ac.challengeOffer = offers.offer
	polls := 0
	ac.connectPoll = func() int { polls++; return 1 }
	return ac, offers, listener, supplier, correlations, &polls
}

func deliverChallenge(ac *AeronCluster, correlation, session int64, challenge []byte) {
	buffer := challengeFixture(correlation, session, challenge)
	ac.onFragment(buffer, 0, buffer.Capacity(), nil)
}

func assertChallengeFailure(t *testing.T, ac *AeronCluster, offers *connectTestOffers, listener *connectTestListener, supplier *testCredentialsSupplier, wantCalls int) {
	t.Helper()
	if !ac.IsClosed() || !listener.terminalAtError || len(listener.errors) != 1 || strings.Contains(listener.errors[0], "private-test-challenge") {
		t.Fatalf("challenge failure was not terminal, visible once, and sanitized: state=%d errors=%v", ac.state, listener.errors)
	}
	if ac.challengeResponseBuffer != nil || ac.clusterSessionId != cluster.NullValue || ac.correlationId != cluster.NullValue {
		t.Fatal("terminal failure retained challenge state")
	}
	for i := 0; i < 5; i++ {
		ac.Poll()
	}
	deliverChallenge(ac, 42, 101, []byte("private-test-challenge"))
	if supplier.challengeCalls != wantCalls || len(offers.offers) != 0 || len(listener.errors) != 1 || !ac.IsClosed() {
		t.Fatalf("terminal challenge retried: calls=%d offers=%d errors=%d", supplier.challengeCalls, len(offers.offers), len(listener.errors))
	}
}

func TestChallengeCallsSupplierAndEncodesResponse(t *testing.T) {
	for _, member := range []bool{false, true} {
		t.Run(strconv.FormatBool(member), func(t *testing.T) {
			ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, member)
			challenge := challengeFixture(42, 101, []byte{0xfe, 0x00, 0x81})
			ac.onFragment(challenge, 0, challenge.Capacity(), nil)
			if supplier.challengeCalls != 1 || len(supplier.challenges) != 1 || !bytes.Equal(supplier.challenges[0], []byte{0xfe, 0x00, 0x81}) {
				t.Fatal("valid challenge did not reach supplier intact exactly once")
			}
			if ac.clusterSessionId != 101 || ac.correlationId != 43 || *correlations != 2 || ac.challengeResponseBuffer == nil {
				t.Fatal("challenge did not bind session and prepare a fresh correlated response")
			}
			challenge.PutUInt8(28, 1)
			supplier.challengeResponse[1] = 1
			offers.results = []int64{64}
			ac.Poll()
			if len(offers.offers) != 1 || !bytes.Equal(offers.offers[0], challengeResponseFixture) || len(listener.errors) != 0 {
				t.Fatal("response was not encoded with owned bytes and Java SBE layout")
			}
		})
	}
}

func TestChallengeResponseRetriesIdenticalBytesWhileBackpressured(t *testing.T) {
	for _, member := range []bool{false, true} {
		t.Run(strconv.FormatBool(member), func(t *testing.T) {
			ac, offers, listener, supplier, correlations, polls := newChallengeTestClient(t, member)
			deliverChallenge(ac, 42, 101, []byte{0xfe})
			if supplier.challengeCalls != 1 {
				t.Fatal("challenge was not prepared")
			}
			offers.results = []int64{aeron.BackPressured, aeron.AdminAction, 64}
			for attempt := 0; attempt < 3; attempt++ {
				advanceAuthenticationTime(ac, 10*time.Millisecond)
				ac.Poll()
				if len(offers.offers) != attempt+1 || !bytes.Equal(offers.offers[attempt], challengeResponseFixture) || supplier.challengeCalls != 1 || *correlations != 2 || ac.correlationId != 43 || *polls != 0 {
					t.Fatal("retry changed bytes/correlation, called supplier again, or polled before success")
				}
				supplier.challengeResponse[1] = 1
				if attempt < 2 && ac.challengeResponseBuffer == nil {
					t.Fatal("retry discarded response")
				}
			}
			if ac.challengeResponseBuffer != nil || ac.state != clientAwaitConnectReply || len(listener.errors) != 0 {
				t.Fatal("successful response offer did not await reply")
			}
		})
	}
}

func TestChallengeResponseStopsRetryingAfterSuccessfulOffer(t *testing.T) {
	for _, member := range []bool{false, true} {
		t.Run(strconv.FormatBool(member), func(t *testing.T) {
			ac, offers, _, supplier, _, polls := newChallengeTestClient(t, member)
			deliverChallenge(ac, 42, 101, nil)
			if supplier.challengeCalls != 1 {
				t.Fatal("challenge was not prepared")
			}
			offers.results = []int64{64}
			ac.Poll()
			for i := 0; i < 5; i++ {
				ac.Poll()
			}
			if len(offers.offers) != 1 || *polls != 5 || supplier.challengeCalls != 1 || ac.state != clientAwaitConnectReply {
				t.Fatal("successful response was offered again instead of polling its reply")
			}
		})
	}
}

func TestChallengeWithWrongCorrelationIsRejected(t *testing.T) {
	ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, false)
	deliverChallenge(ac, 41, 101, []byte("private-test-challenge"))
	assertChallengeFailure(t, ac, offers, listener, supplier, 0)
	if *correlations != 1 {
		t.Fatal("stale challenge allocated response correlation")
	}
}

func TestChallengeWithWrongSessionIsRejected(t *testing.T) {
	ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, false)
	deliverChallenge(ac, 42, 101, nil)
	if supplier.challengeCalls != 1 || ac.clusterSessionId != 101 {
		t.Fatal("first challenge did not establish pending session")
	}
	deliverChallenge(ac, 43, 102, []byte("private-test-challenge"))
	assertChallengeFailure(t, ac, offers, listener, supplier, 1)
	if *correlations != 2 {
		t.Fatal("conflicting challenge allocated another correlation")
	}
}

func TestDuplicateChallengeInWrongStateIsRejected(t *testing.T) {
	ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, false)
	deliverChallenge(ac, 42, 101, nil)
	if supplier.challengeCalls != 1 {
		t.Fatal("first challenge was not prepared")
	}
	deliverChallenge(ac, 43, 101, []byte("private-test-challenge"))
	assertChallengeFailure(t, ac, offers, listener, supplier, 1)
	if *correlations != 2 {
		t.Fatal("duplicate challenge allocated another correlation")
	}
}

func TestChallengeSupplierErrorIsReported(t *testing.T) {
	ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, false)
	supplier.challengeErr = errors.New("private-test-challenge")
	deliverChallenge(ac, 42, 101, []byte("private-test-challenge"))
	assertChallengeFailure(t, ac, offers, listener, supplier, 1)
	if !strings.Contains(listener.errors[0], "supply") {
		t.Fatal("supplier failure lacks useful sanitized detail")
	}
}

func TestOversizedChallengeIsRejected(t *testing.T) {
	for _, size := range []int{4096, 4097} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, false)
			deliverChallenge(ac, 42, 101, bytes.Repeat([]byte{0xfe}, size))
			if size == 4097 {
				assertChallengeFailure(t, ac, offers, listener, supplier, 0)
			} else if supplier.challengeCalls != 1 || len(supplier.challenges[0]) != size || ac.challengeResponseBuffer == nil {
				t.Fatal("inclusive maximum challenge was rejected")
			}
		})
	}
}

func TestChallengeResponseCredentialsBound(t *testing.T) {
	for _, size := range []int{4096, 4097} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, false)
			supplier.challengeResponse = bytes.Repeat([]byte{0xfe}, size)
			deliverChallenge(ac, 42, 101, nil)
			if size == 4097 {
				assertChallengeFailure(t, ac, offers, listener, supplier, 1)
				return
			}
			if supplier.challengeCalls != 1 {
				t.Fatal("challenge was not prepared")
			}
			offers.results = []int64{64}
			ac.Poll()
			if len(offers.offers) != 1 || len(offers.offers[0]) != 28+size || !bytes.Equal(offers.offers[0][28:], supplier.challengeResponse) {
				t.Fatal("inclusive maximum response was not offered intact")
			}
		})
	}
}

func TestChallengeMalformedIsRejectedBeforeSupplier(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*atomic.Buffer) int32
	}{
		{"short header", func(b *atomic.Buffer) int32 { return 7 }},
		{"short block", func(b *atomic.Buffer) int32 { b.PutUInt16(0, 15); return b.Capacity() }},
		{"truncated block", func(b *atomic.Buffer) int32 { return 23 }},
		{"missing length", func(b *atomic.Buffer) int32 { return 27 }},
		{"truncated challenge", func(b *atomic.Buffer) int32 { return b.Capacity() - 1 }},
		{"huge declared length", func(b *atomic.Buffer) int32 { b.PutInt32(24, -1); return b.Capacity() }},
		{"invalid session", func(b *atomic.Buffer) int32 { b.PutInt64(16, cluster.NullValue); return b.Capacity() }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, false)
			buffer := challengeFixture(42, 101, []byte("private-test-challenge"))
			length := tc.mutate(buffer)
			ac.onFragment(buffer, 0, length, nil)
			assertChallengeFailure(t, ac, offers, listener, supplier, 0)
			if *correlations != 1 {
				t.Fatal("malformed challenge allocated correlation")
			}
		})
	}
}

func TestChallengeResponsePermanentOfferFailureIsTerminal(t *testing.T) {
	for _, result := range []int64{aeron.NotConnected, aeron.PublicationClosed, aeron.MaxPositionExceeded, 0} {
		t.Run(strconv.FormatInt(result, 10), func(t *testing.T) {
			ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, false)
			deliverChallenge(ac, 42, 101, nil)
			if supplier.challengeCalls != 1 {
				t.Fatal("challenge was not prepared")
			}
			offers.results = []int64{result}
			ac.Poll()
			if !ac.IsClosed() || len(listener.errors) != 1 || ac.challengeResponseBuffer != nil {
				t.Fatal("nonretryable offer did not terminate")
			}
			for i := 0; i < 5; i++ {
				ac.Poll()
			}
			if len(offers.offers) != 1 || supplier.challengeCalls != 1 {
				t.Fatal("terminal offer was retried")
			}
		})
	}
}

func TestReconnectDiscardsChallengeSessionAndResponse(t *testing.T) {
	for _, member := range []bool{false, true} {
		for _, phase := range []string{"pending challenge", "response polling"} {
			t.Run(strconv.FormatBool(member)+"/"+phase, func(t *testing.T) {
				ac, offers, _, supplier, correlations, _ := newChallengeTestClient(t, member)
				deliverChallenge(ac, 42, 101, nil)
				if supplier.challengeCalls != 1 {
					t.Fatal("challenge was not prepared")
				}
				if phase == "response polling" {
					offers.results = []int64{64}
					ac.Poll()
					offers.offers = nil
				}
				if err := offers.publication.Close(); err != nil {
					t.Fatal(err)
				}
				ac.Poll()
				if ac.state != clientDisconnected || ac.clusterSessionId != cluster.NullValue || ac.correlationId != cluster.NullValue || ac.challengeResponseBuffer != nil {
					t.Fatal("disconnect retained pending challenge state")
				}
				if len(offers.offers) != 0 {
					t.Fatal("disconnected challenge was offered")
				}
				offers.publication = newConnectTestPublication(t)
				ac.ingressPub = offers.publication
				if member {
					ac.memberByIdMap[0].publication = offers.publication
				}
				ac.nextRetryConnectTime = 0
				ac.Poll()
				ac.Poll()
				offers.results = []int64{64}
				ac.Poll()
				if ac.state != clientAwaitConnectReply || ac.clusterSessionId != cluster.NullValue || ac.correlationId != 44 || supplier.calls != 2 || *correlations != 3 {
					t.Fatal("reconnect reused challenged session/correlation")
				}
				offers.offers = nil
				deliverChallenge(ac, 44, 202, nil)
				if supplier.challengeCalls != 2 || ac.clusterSessionId != 202 || ac.correlationId != 45 {
					t.Fatal("reconnect failed to bind a fresh challenge session")
				}
				offers.results = []int64{64}
				ac.Poll()
				want := append([]byte(nil), challengeResponseFixture...)
				want[8], want[16] = 45, 202
				if len(offers.offers) != 1 || !bytes.Equal(offers.offers[0], want) {
					t.Fatal("reconnect reused old response bytes")
				}
			})
		}
	}
}

func TestChallengeResponseDefaultOfferUsesConcretePublication(t *testing.T) {
	ac, offers, _, supplier, _, _ := newChallengeTestClient(t, false)
	ac.challengeOffer = nil
	deliverChallenge(ac, 42, 101, nil)
	if supplier.challengeCalls != 1 {
		t.Fatal("challenge was not prepared")
	}
	ac.Poll()
	if ac.challengeResponseBuffer == nil || len(offers.offers) != 0 || offers.publication.Position() != 0 {
		t.Fatal("default challenge offer did not use real publication")
	}
}

func advanceAuthenticationTime(ac *AeronCluster, duration time.Duration) {
	now := ac.authenticationNow().Add(duration)
	ac.authenticationNow = func() time.Time { return now }
}

func authenticationTestStage(t *testing.T, challenge, member bool) (*AeronCluster, *connectTestOffers, *connectTestListener, *testCredentialsSupplier) {
	t.Helper()
	if challenge {
		ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, member)
		deliverChallenge(ac, 42, 101, []byte("private-test-challenge"))
		return ac, offers, listener, supplier
	}
	supplier := &testCredentialsSupplier{credentials: []byte("private-test-challenge")}
	ac, offers, listener, _ := newConnectTestClient(t, supplier, member)
	ac.Poll()
	ac.connectPoll = func() int { return 0 }
	return ac, offers, listener, supplier
}

func TestAuthenticationOffersAreThrottledAndBounded(t *testing.T) {
	for _, challenge := range []bool{false, true} {
		for _, member := range []bool{false, true} {
			t.Run(strconv.FormatBool(challenge)+"/"+strconv.FormatBool(member), func(t *testing.T) {
				ac, offers, listener, supplier := authenticationTestStage(t, challenge, member)
				wantChallengeCalls := 0
				if challenge {
					wantChallengeCalls = 1
				}
				for attempt := 1; attempt <= 100; attempt++ {
					result := aeron.BackPressured
					if attempt%2 == 0 {
						result = aeron.AdminAction
					}
					offers.results = []int64{result}
					if attempt > 1 {
						advanceAuthenticationTime(ac, time.Millisecond)
					}
					ac.Poll()
					if len(offers.offers) != attempt {
						t.Fatalf("offers=%d want=%d", len(offers.offers), attempt)
					}
					if attempt == 100 {
						break
					}
					if ac.IsClosed() || len(listener.errors) != 0 {
						t.Fatal("retry terminated before limit")
					}
					for i := 0; i < 10; i++ {
						if ac.Poll() != 0 {
							t.Fatal("throttled poll reported work")
						}
					}
					advanceAuthenticationTime(ac, 9*time.Millisecond)
					ac.Poll()
					if len(offers.offers) != attempt {
						t.Fatal("poll offered again before 10ms interval")
					}
				}
				if !ac.IsClosed() || len(listener.errors) != 1 || !listener.terminalAtError || !strings.Contains(listener.errors[0], "attempt") || strings.Contains(listener.errors[0], "private-test-challenge") {
					t.Fatal("100th negative offer did not visibly terminate once")
				}
				for i := 0; i < 5; i++ {
					advanceAuthenticationTime(ac, time.Second)
					ac.Poll()
				}
				if len(offers.offers) != 100 || len(listener.errors) != 1 || supplier.calls != 1 || supplier.challengeCalls != wantChallengeCalls {
					t.Fatal("exhausted authentication retried")
				}
				for _, offer := range offers.offers {
					if !bytes.Equal(offer, offers.offers[0]) {
						t.Fatal("retry bytes changed")
					}
				}
			})
		}
	}
}

func TestAuthenticationOfferDeadlineTerminatesBeforeRetry(t *testing.T) {
	for _, challenge := range []bool{false, true} {
		t.Run(strconv.FormatBool(challenge), func(t *testing.T) {
			ac, offers, listener, _ := authenticationTestStage(t, challenge, false)
			ac.Poll()
			if len(offers.offers) != 1 || ac.IsClosed() {
				t.Fatal("first retryable offer failed unexpectedly")
			}
			advanceAuthenticationTime(ac, 5*time.Second)
			ac.Poll()
			if len(offers.offers) != 1 || !ac.IsClosed() || len(listener.errors) != 1 || !listener.terminalAtError || !strings.Contains(listener.errors[0], "deadline") {
				t.Fatal("expired handshake offered again or was silently retried")
			}
		})
	}
}

func TestAuthenticationConnectPermanentOfferFailureIsTerminal(t *testing.T) {
	for _, result := range []int64{aeron.NotConnected, aeron.PublicationClosed, aeron.MaxPositionExceeded, 0} {
		t.Run(strconv.FormatInt(result, 10), func(t *testing.T) {
			ac, offers, listener, _ := authenticationTestStage(t, false, false)
			offers.results = []int64{result}
			ac.Poll()
			for i := 0; i < 5; i++ {
				advanceAuthenticationTime(ac, time.Second)
				ac.Poll()
			}
			if len(offers.offers) != 1 || len(listener.errors) != 1 || !listener.terminalAtError || !ac.IsClosed() {
				t.Fatal("permanent connect offer was retried or hidden")
			}
		})
	}
}

func TestAuthenticationMemberPollOffersAtMostOnce(t *testing.T) {
	ac, offers, _, _ := authenticationTestStage(t, false, true)
	ac.memberByIdMap[1] = &memberIngress{memberId: 1, endpoint: "localhost:9001", publication: newConnectTestPublication(t)}
	ac.Poll()
	if len(offers.offers) != 1 {
		t.Fatal("single poll offered to multiple members")
	}
}

func sessionEventFixture(correlation, session int64, code codecs.EventCodeEnum) *atomic.Buffer {
	wire := make([]byte, 48)
	copy(wire, []byte{0x24, 0x00, 0x02, 0x00, 0x6f, 0x00, 0x08, 0x00})
	binary.LittleEndian.PutUint64(wire[8:], uint64(session))
	binary.LittleEndian.PutUint64(wire[16:], uint64(correlation))
	binary.LittleEndian.PutUint64(wire[24:], 2)
	binary.LittleEndian.PutUint32(wire[36:], uint32(code))
	binary.LittleEndian.PutUint32(wire[40:], uint32(protocolSemanticVersion))
	return atomic.MakeBuffer(wire)
}

func TestAuthenticationChallengeAndRedirectPreserveDeadline(t *testing.T) {
	ac, offers, listener, _, _, _ := newChallengeTestClient(t, false)
	deadline := ac.authenticationDeadline
	if deadline.IsZero() {
		t.Fatal("connect did not start total handshake deadline")
	}
	advanceAuthenticationTime(ac, 4*time.Second)
	deliverChallenge(ac, 42, 101, nil)
	if ac.authenticationDeadline != deadline || ac.authenticationOfferAttempts != 0 {
		t.Fatal("challenge extended deadline or retained connect offer attempts")
	}
	offers.results = []int64{64}
	ac.Poll()
	event := sessionEventFixture(43, 101, codecs.EventCode.REDIRECT)
	ac.onFragment(event, 0, event.Capacity(), nil)
	if ac.authenticationDeadline != deadline || ac.clusterSessionId != cluster.NullValue {
		t.Fatal("redirect changed generation deadline or retained session")
	}
	offers.results = []int64{64}
	ac.Poll()
	if ac.state != clientAwaitConnectReply || ac.correlationId != 44 {
		t.Fatal("redirect could not send fresh connect request")
	}
	advanceAuthenticationTime(ac, time.Second)
	ac.Poll()
	if !ac.IsClosed() || len(listener.errors) != 1 || !strings.Contains(listener.errors[0], "deadline") {
		t.Fatal("redirect postponed total handshake deadline")
	}
}

func TestAuthenticationReconnectResetsRetryBudget(t *testing.T) {
	ac, offers, _, _, _, _ := newChallengeTestClient(t, false)
	oldDeadline := ac.authenticationDeadline
	deliverChallenge(ac, 42, 101, nil)
	ac.Poll()
	if ac.authenticationOfferAttempts != 1 {
		t.Fatal("challenge offer was not counted")
	}
	advanceAuthenticationTime(ac, time.Second)
	if err := offers.publication.Close(); err != nil {
		t.Fatal(err)
	}
	ac.Poll()
	if !ac.authenticationDeadline.IsZero() || ac.authenticationOfferAttempts != 0 || !ac.nextAuthenticationOfferTime.IsZero() {
		t.Fatal("disconnect retained generation budget")
	}
	offers.publication = newConnectTestPublication(t)
	ac.ingressPub = offers.publication
	ac.nextRetryConnectTime = 0
	ac.Poll()
	ac.Poll()
	offers.results = []int64{aeron.BackPressured}
	ac.Poll()
	if ac.authenticationDeadline.IsZero() || !ac.authenticationDeadline.After(oldDeadline) || ac.authenticationOfferAttempts != 1 {
		t.Fatal("reconnect did not establish fresh budget")
	}
}

func TestAuthenticationTerminalFailureLogsOnceAndAllowsCallbackClose(t *testing.T) {
	core, entries := observer.New(zap.WarnLevel)
	originalSugar := logger.Sugar()
	logger.SetSugar(zap.New(core).Sugar())
	t.Cleanup(func() { logger.SetSugar(originalSugar) })
	for _, challenge := range []bool{false, true} {
		ac, offers, listener, supplier := authenticationTestStage(t, challenge, false)
		listener.onError = func(ac *AeronCluster) { ac.Poll(); ac.Close(); ac.Close(); ac.Poll() }
		offers.results = []int64{aeron.MaxPositionExceeded}
		ac.Poll()
		for i := 0; i < 5; i++ {
			ac.Poll()
		}
		if len(listener.errors) != 1 || !listener.terminalAtError || len(offers.offers) != 1 || !offers.publication.IsClosed() || supplier.calls != 1 {
			t.Fatal("terminal callback reentry retried or leaked publication")
		}
	}
	logs := entries.All()
	if len(logs) != 2 {
		t.Fatalf("terminal logs=%d want=2 (one per connection)", len(logs))
	}
	for _, entry := range logs {
		if entry.Message != "authentication failed" || strings.Contains(entry.Message, "private-test-challenge") || len(entry.Context) < 2 {
			t.Fatal("terminal log lacked sanitized structured metadata")
		}
	}
}

func TestAuthenticationConnectPreparationStartsFullDeadline(t *testing.T) {
	ac, offers, listener, _ := authenticationTestStage(t, false, false)
	advanceAuthenticationTime(ac, 4*time.Second)
	ac.Poll()
	if len(offers.offers) != 1 || ac.IsClosed() {
		t.Fatal("first connect offer did not start authentication")
	}
	advanceAuthenticationTime(ac, 2*time.Second)
	ac.Poll()
	if len(offers.offers) != 2 || ac.state != clientAwaitPublicationConnected || len(listener.errors) != 0 {
		t.Fatal("old publication-wait timer prematurely abandoned prepared connect budget")
	}
	advanceAuthenticationTime(ac, 3*time.Second)
	ac.Poll()
	if len(offers.offers) != 2 || !ac.IsClosed() || len(listener.errors) != 1 {
		t.Fatal("connect preparation did not use fixed 5s deadline")
	}
}

// This test-only representation preserves the monotonic reading while moving
// wall time. Self-checks fail if Go's time.Time representation changes.
type authenticationTestTimeBits struct {
	wall uint64
	ext  int64
	loc  *time.Location
}

func authenticationWallClockJump(t *testing.T, original time.Time, duration time.Duration) time.Time {
	t.Helper()
	shifted := original.Add(duration)
	(*authenticationTestTimeBits)(unsafe.Pointer(&shifted)).ext = (*authenticationTestTimeBits)(unsafe.Pointer(&original)).ext
	if shifted.Sub(original) != 0 || shifted.UnixMilli()-original.UnixMilli() != duration.Milliseconds() {
		t.Fatal("fixture did not move wall time while preserving monotonic time")
	}
	return shifted
}

func TestAuthenticationWallClockJumpCannotExpireGeneration(t *testing.T) {
	for _, member := range []bool{false, true} {
		for _, phase := range []string{"pending connect", "pending challenge", "response polling"} {
			t.Run(strconv.FormatBool(member)+"/"+phase, func(t *testing.T) {
				ac, offers, listener, _ := authenticationTestStage(t, phase != "pending connect", member)
				if phase == "response polling" {
					offers.results = []int64{64}
				}
				ac.Poll()
				state, deadline, session, correlation := ac.state, ac.authenticationDeadline, ac.clusterSessionId, ac.correlationId
				connectBuffer, challengeBuffer := ac.connectRequestBuffer, ac.challengeResponseBuffer
				attempts, offerCount := ac.authenticationOfferAttempts, len(offers.offers)
				shifted := authenticationWallClockJump(t, ac.authenticationNow(), 6*time.Second)
				if !shifted.Before(deadline) {
					t.Fatal("fixture unexpectedly expired monotonic deadline")
				}
				ac.authenticationNow = func() time.Time { return shifted }
				ac.Poll()
				if ac.state != state || ac.authenticationDeadline != deadline || ac.clusterSessionId != session || ac.correlationId != correlation || ac.connectRequestBuffer != connectBuffer || ac.challengeResponseBuffer != challengeBuffer || ac.authenticationOfferAttempts != attempts || len(offers.offers) != offerCount || len(listener.errors) != 0 {
					t.Fatal("wall clock jump changed the still-live authentication generation")
				}
				advanceAuthenticationTime(ac, 5*time.Second)
				ac.Poll()
				for i := 0; i < 5; i++ {
					ac.Poll()
				}
				if !ac.IsClosed() || !listener.terminalAtError || len(listener.errors) != 1 || !strings.Contains(listener.errors[0], "deadline") || len(offers.offers) != offerCount {
					t.Fatal("monotonic expiry did not terminate once without another offer")
				}
			})
		}
	}
}

func TestAuthenticationServerFailureCallbackCloseIsPreserved(t *testing.T) {
	core, entries := observer.New(zap.WarnLevel)
	originalSugar := logger.Sugar()
	logger.SetSugar(zap.New(core).Sugar())
	t.Cleanup(func() { logger.SetSugar(originalSugar) })
	for _, member := range []bool{false, true} {
		for _, challenge := range []bool{false, true} {
			for _, code := range []codecs.EventCodeEnum{codecs.EventCode.ERROR, codecs.EventCode.AUTHENTICATION_REJECTED} {
				t.Run(strconv.FormatBool(member)+"/"+strconv.FormatBool(challenge)+"/"+strconv.Itoa(int(code)), func(t *testing.T) {
					ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, member)
					if challenge {
						deliverChallenge(ac, 42, 101, nil)
						offers.results = []int64{64}
						ac.Poll()
					}
					offerCount, challengeCalls := len(offers.offers), supplier.challengeCalls
					callbackCalls := 0
					listener.onError = func(ac *AeronCluster) {
						callbackCalls++
						if ac.state != clientDisconnected || ac.nextRetryConnectTime <= time.Now().UnixMilli() || ac.awaitTimeoutTime != 0 || ac.connectRequestBuffer != nil || ac.challengeResponseBuffer != nil || ac.clusterSessionId != cluster.NullValue || ac.correlationId != cluster.NullValue || !ac.authenticationDeadline.IsZero() || ac.authenticationOfferAttempts != 0 || !ac.nextAuthenticationOfferTime.IsZero() {
							t.Fatal("server failure callback observed incomplete retry state")
						}
						ac.Poll()
						ac.Close()
						ac.Close()
						ac.Poll()
					}
					event := sessionEventFixture(ac.correlationId, 101, code)
					ac.onFragment(event, 0, event.Capacity(), nil)
					for i := 0; i < 5; i++ {
						ac.Poll()
					}
					if !ac.IsClosed() || ac.nextRetryConnectTime != 0 || ac.ingressPub != nil || !offers.publication.IsClosed() || callbackCalls != 1 || len(listener.errors) != 1 || len(offers.offers) != offerCount || supplier.calls != 1 || supplier.challengeCalls != challengeCalls {
						t.Fatal("server failure overwrote callback Close or retried closed resources")
					}
				})
			}
		}
	}
	if entries.Len() != 0 {
		t.Fatalf("server failure reentry emitted %d misleading/repeated warnings", entries.Len())
	}
}

func TestAuthenticationUnknownEgressIsSkipped(t *testing.T) {
	for _, kind := range []string{"admin response", "unknown template", "unknown schema"} {
		t.Run(kind, func(t *testing.T) {
			ac, offers, listener, supplier, _, _ := newChallengeTestClient(t, false)
			deadline := ac.authenticationDeadline
			unknown := challengeFixture(42, 101, nil)
			switch kind {
			case "admin response":
				// Java schema v16 AdminResponse: block 24, template 27, session
				// 202, correlation 999, SNAPSHOT/OK (both zero), empty message/payload.
				wire := make([]byte, 40)
				copy(wire, []byte{0x18, 0x00, 0x1b, 0x00, 0x6f, 0x00, 0x10, 0x00})
				binary.LittleEndian.PutUint64(wire[8:], 202)
				binary.LittleEndian.PutUint64(wire[16:], 999)
				unknown = atomic.MakeBuffer(wire)
			case "unknown template":
				unknown.PutUInt16(2, 99)
			case "unknown schema":
				unknown.PutUInt16(4, 112)
			}
			ac.onFragment(unknown, 0, unknown.Capacity(), nil)
			if ac.state != clientAwaitConnectReply || ac.correlationId != 42 || ac.clusterSessionId != cluster.NullValue || ac.authenticationDeadline != deadline || len(listener.errors) != 0 || supplier.challengeCalls != 0 {
				t.Fatal("unrelated egress changed pending authentication")
			}
			deliverChallenge(ac, 42, 101, []byte{0xfe})
			offers.results = []int64{64}
			ac.Poll()
			if supplier.challengeCalls != 1 || len(offers.offers) != 1 || !bytes.Equal(offers.offers[0], challengeResponseFixture) {
				t.Fatal("valid challenge after unrelated egress failed to respond")
			}
			event := sessionEventFixture(43, 101, codecs.EventCode.OK)
			ac.onFragment(event, 0, event.Capacity(), nil)
			if !ac.IsConnected() || ac.clusterSessionId != 101 || !ac.authenticationDeadline.IsZero() || ac.authenticationOfferAttempts != 0 || !ac.nextAuthenticationOfferTime.IsZero() || ac.challengeResponseBuffer != nil || len(listener.errors) != 0 {
				t.Fatal("challenge after unrelated egress failed to complete")
			}
		})
	}
}

func TestChallengeWithWrongSessionAfterSuccessfulOfferIsRejected(t *testing.T) {
	ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, false)
	deliverChallenge(ac, 42, 101, nil)
	offers.results = []int64{64}
	ac.Poll()
	if ac.state != clientAwaitConnectReply || ac.correlationId != 43 || ac.clusterSessionId != 101 {
		t.Fatal("fixture did not reach correlated response polling")
	}
	offers.offers = nil
	deliverChallenge(ac, 43, 102, []byte("private-test-challenge"))
	assertChallengeFailure(t, ac, offers, listener, supplier, 1)
	if *correlations != 2 || !strings.Contains(listener.errors[0], "session") {
		t.Fatal("conflicting post-offer challenge did not hit session guard before supplier")
	}
}

func TestAuthenticationSupplierCallbackCloseIsPreserved(t *testing.T) {
	core, entries := observer.New(zap.WarnLevel)
	originalSugar := logger.Sugar()
	logger.SetSugar(zap.New(core).Sugar())
	t.Cleanup(func() { logger.SetSugar(originalSugar) })
	for _, member := range []bool{false, true} {
		for _, challenge := range []bool{false, true} {
			for _, supplierError := range []bool{false, true} {
				t.Run(strconv.FormatBool(member)+"/"+strconv.FormatBool(challenge)+"/"+strconv.FormatBool(supplierError), func(t *testing.T) {
					var ac *AeronCluster
					var offers *connectTestOffers
					var listener *connectTestListener
					var supplier *testCredentialsSupplier
					var correlations *int
					if challenge {
						ac, offers, listener, supplier, correlations, _ = newChallengeTestClient(t, member)
						supplier.onChallenge = ac.Close
						if supplierError {
							supplier.challengeErr = errors.New("private-test-challenge")
						}
						deliverChallenge(ac, 42, 101, nil)
					} else {
						supplier = &testCredentialsSupplier{credentials: []byte("private-test-credential")}
						ac, offers, listener, correlations = newConnectTestClient(t, supplier, member)
						supplier.onEncoded = ac.Close
						if supplierError {
							supplier.err = errors.New("private-test-credential")
						}
						ac.Poll()
						ac.Poll()
					}
					if !ac.IsClosed() {
						t.Fatal("supplier Close was overwritten during preparation")
					}
					for i := 0; i < 5; i++ {
						ac.Poll()
					}
					wantChallengeCalls := 0
					if challenge {
						wantChallengeCalls = 1
					}
					if ac.ingressPub != nil || !offers.publication.IsClosed() || ac.connectRequestBuffer != nil || ac.challengeResponseBuffer != nil || ac.clusterSessionId != cluster.NullValue || ac.correlationId != cluster.NullValue || !ac.authenticationDeadline.IsZero() || ac.authenticationOfferAttempts != 0 || !ac.nextAuthenticationOfferTime.IsZero() || ac.awaitTimeoutTime != 0 || ac.nextRetryConnectTime != 0 || len(offers.offers) != 0 || len(listener.errors) != 0 || supplier.calls != 1 || supplier.challengeCalls != wantChallengeCalls || *correlations != 1 {
						t.Fatal("supplier Close resurrected handshake data, retried, or reported an extra error")
					}
				})
			}
		}
	}
	if entries.Len() != 0 {
		t.Fatalf("supplier Close emitted %d extra authentication warnings", entries.Len())
	}
}

func TestAuthenticationSupplierCallbackPollCannotReplaceHandshake(t *testing.T) {
	for _, member := range []bool{false, true} {
		for _, challenge := range []bool{false, true} {
			t.Run(strconv.FormatBool(member)+"/"+strconv.FormatBool(challenge), func(t *testing.T) {
				var ac *AeronCluster
				var offers *connectTestOffers
				var listener *connectTestListener
				var supplier *testCredentialsSupplier
				var correlations *int
				if challenge {
					ac, offers, listener, supplier, correlations, _ = newChallengeTestClient(t, member)
					ac.connectPoll = func() int {
						event := sessionEventFixture(42, 101, codecs.EventCode.OK)
						ac.onFragment(event, 0, event.Capacity(), nil)
						return 1
					}
					supplier.onChallenge = func() {
						ac.Poll()
						if !ac.IsConnected() {
							t.Fatal("fixture failed to change state through callback Poll")
						}
					}
					deliverChallenge(ac, 42, 101, nil)
				} else {
					supplier = &testCredentialsSupplier{credentials: []byte("private-test-credential")}
					ac, offers, listener, correlations = newConnectTestClient(t, supplier, member)
					// Stop the baseline fixture after one nested Poll so RED is an
					// assertion failure rather than an unbounded recursive callback.
					supplier.onEncoded = func() {
						if supplier.calls == 1 {
							ac.Poll()
						}
					}
					ac.Poll()
					ac.Poll()
				}
				wantChallengeCalls := 0
				if challenge {
					wantChallengeCalls = 1
				}
				if !ac.IsClosed() || !listener.terminalAtError || len(listener.errors) != 1 || len(offers.offers) != 0 || supplier.calls != 1 || supplier.challengeCalls != wantChallengeCalls || *correlations != 1 || strings.Contains(listener.errors[0], "private-test-credential") || strings.Contains(listener.errors[0], "private-test-challenge") {
					t.Fatal("supplier Poll replaced pending authentication or failure was not one-shot and sanitized")
				}
				for i := 0; i < 5; i++ {
					ac.Poll()
				}
				if len(listener.errors) != 1 || len(offers.offers) != 0 {
					t.Fatal("reentrant supplier failure was retried")
				}
				ac.Close()
				if ac.ingressPub != nil || !offers.publication.IsClosed() {
					t.Fatal("Close did not release resources after reentrant supplier failure")
				}
			})
		}
	}
}

func TestChallengeSupplierCallbackNestedChallengeIsRejected(t *testing.T) {
	for _, member := range []bool{false, true} {
		t.Run(strconv.FormatBool(member), func(t *testing.T) {
			ac, offers, listener, supplier, correlations, _ := newChallengeTestClient(t, member)
			ac.connectPoll = func() int { deliverChallenge(ac, 42, 101, nil); return 1 }
			supplier.onChallenge = func() {
				if supplier.challengeCalls == 1 {
					ac.Poll()
				}
			}
			deliverChallenge(ac, 42, 101, nil)
			assertChallengeFailure(t, ac, offers, listener, supplier, 1)
			if *correlations != 1 {
				t.Fatal("reentrant challenge allocated another response correlation")
			}
		})
	}
}
