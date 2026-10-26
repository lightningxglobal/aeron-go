package client

import (
	"testing"
	"unsafe"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/cluster"
)

// A busy-spinning owner calls Poll once per duty cycle: in steady state (connected,
// nothing or only session messages to read) it must not allocate.

func TestConnectedPollAllocatesNothing(t *testing.T) {
	ac, _, _ := newLeaderTransitionTestClient(t)
	for i := 0; i < 100; i++ { // warm up
		ac.Poll()
	}
	allocs := testing.AllocsPerRun(10_000, func() { ac.Poll() })
	if allocs != 0 {
		t.Fatalf("connected Poll allocates %.2f objects per call, want 0", allocs)
	}
	if !ac.IsConnected() {
		t.Fatalf("state %v, want connected", ac.state)
	}
}

// sessionMessage builds an unfragmented egress fragment carrying a session message
// for clusterSessionID, and its frame header.
func sessionMessage(t *testing.T, clusterSessionID int64) (*atomic.Buffer, int32, *logbuffer.Header) {
	t.Helper()
	body := make([]byte, cluster.SBEHeaderLength+cluster.SessionMessageHeaderLength+8)
	buf := atomic.MakeBuffer(body)
	buf.PutUInt16(0, cluster.SessionMessageHdrBlockLength)
	buf.PutUInt16(2, cluster.SessionMessageHeaderTemplateId)
	buf.PutUInt16(4, cluster.ClusterSchemaId)
	buf.PutUInt16(6, 0)
	buf.PutInt64(cluster.SBEHeaderLength, 7)                  // leadership term
	buf.PutInt64(cluster.SBEHeaderLength+8, clusterSessionID) // session
	buf.PutInt64(cluster.SBEHeaderLength+16, 1_000)           // timestamp
	frame := make([]byte, logbuffer.DataFrameHeader.Length)
	frame[5] = 0xC0 // begin and end: unfragmented
	var header logbuffer.Header
	header.Wrap(unsafe.Pointer(&frame[0]), int32(len(frame)))
	return buf, int32(len(body)), &header
}

func TestEgressSessionMessagesAllocateNothing(t *testing.T) {
	ac, _, _ := newLeaderTransitionTestClient(t)
	own, ownLen, ownHeader := sessionMessage(t, ac.clusterSessionId)
	foreign, foreignLen, foreignHeader := sessionMessage(t, ac.clusterSessionId+1) // another session on a shared egress
	handler := ac.egressFragmentHandler
	for i := 0; i < 100; i++ {
		handler(own, 0, ownLen, ownHeader)
		handler(foreign, 0, foreignLen, foreignHeader)
	}
	if allocs := testing.AllocsPerRun(10_000, func() { handler(own, 0, ownLen, ownHeader) }); allocs != 0 {
		t.Fatalf("own session message allocates %.2f objects, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(10_000, func() { handler(foreign, 0, foreignLen, foreignHeader) }); allocs != 0 {
		t.Fatalf("another session's message allocates %.2f objects, want 0", allocs)
	}
}

func TestConnectedOfferAndKeepAliveAllocateNothing(t *testing.T) {
	ac, _, _ := newLeaderTransitionTestClient(t)
	msg := atomic.MakeBuffer(make([]byte, 64))
	for i := 0; i < 10; i++ {
		ac.Offer(msg, 0, 64)
		ac.TrySendKeepAlive()
	}
	if allocs := testing.AllocsPerRun(1_000, func() { ac.Offer(msg, 0, 64) }); allocs != 0 {
		t.Fatalf("Offer allocates %.2f objects, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1_000, func() { ac.TrySendKeepAlive() }); allocs != 0 {
		t.Fatalf("TrySendKeepAlive allocates %.2f objects, want 0", allocs)
	}
	if !ac.IsConnected() {
		t.Fatalf("state %v, want connected", ac.state)
	}
}
