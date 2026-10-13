package cluster

import (
	"crypto/sha256"
	"testing"

	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestClientSessionSnapshotOrderDeterministic(t *testing.T) {
	insertionOrders := [][]int64{
		{41, 7, 23},
		{23, 41, 7},
		{7, 23, 41},
	}

	var want [sha256.Size]byte
	for i, insertionOrder := range insertionOrders {
		agent := &ClusteredServiceAgent{sessions: make(map[int64]ClientSession)}
		for _, id := range insertionOrder {
			agent.addSessionFromSnapshot(&containerClientSession{
				id:               id,
				responseStreamId: 104,
				responseChannel:  "aeron:ipc",
				encodedPrincipal: []byte{byte(id)},
			})
		}

		got := clientSessionSnapshotHash(t, agent)
		if i == 0 {
			want = got
			continue
		}
		if got != want {
			t.Fatalf("insertion order %v: snapshot hash = %x, want %x", insertionOrder, got, want)
		}
	}
}

func clientSessionSnapshotHash(t *testing.T, agent *ClusteredServiceAgent) [sha256.Size]byte {
	t.Helper()
	hash := sha256.New()
	marshaller := codecs.NewSbeGoMarshaller()
	var encodeErr error
	agent.ForEachClientSession(func(session ClientSession) bool {
		var packet []byte
		packet, encodeErr = codecs.ClientSessionPacket(
			marshaller,
			true,
			session.Id(),
			session.ResponseStreamId(),
			[]byte(session.ResponseChannel()),
			session.EncodedPrincipal(),
		)
		if encodeErr != nil {
			return false
		}
		_, _ = hash.Write(packet)
		return true
	})
	if encodeErr != nil {
		t.Fatalf("encode client session snapshot: %v", encodeErr)
	}

	var sum [sha256.Size]byte
	copy(sum[:], hash.Sum(nil))
	return sum
}
