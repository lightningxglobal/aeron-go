package cluster

import (
	"crypto/sha256"
	"math"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
)

func TestClientSessionSnapshotOrderDeterministic(t *testing.T) {
	insertionOrders := [][]int64{
		{41, 7, 23},
		{23, 41, 7},
		{7, 23, 41},
	}

	var want [sha256.Size]byte
	for i, insertionOrder := range insertionOrders {
		got := clientSessionSnapshotHash(t, insertionOrder)
		if i == 0 {
			want = got
			continue
		}
		if got != want {
			t.Fatalf("insertion order %v: snapshot hash = %x, want %x", insertionOrder, got, want)
		}
	}
}

func clientSessionSnapshotHash(t *testing.T, insertionOrder []int64) [sha256.Size]byte {
	t.Helper()
	hash := sha256.New()
	offers := 0
	agent := &ClusteredServiceAgent{
		opts: &Options{
			IdleStrategy:  idlestrategy.Busy{},
			RangeChecking: true,
		},
		service:                  &snapshotSessionService{},
		sessions:                 make(map[int64]ClientSession),
		markFileUpdateDeadlineMs: math.MaxInt64,
		snapshotTestOps: &snapshotTestOps{
			offer: func(packet []byte) int64 {
				offers++
				_, _ = hash.Write(packet)
				return int64(len(packet))
			},
		},
	}
	for _, id := range insertionOrder {
		agent.addSessionFromSnapshot(&containerClientSession{
			id:               id,
			responseStreamId: 104,
			responseChannel:  "aeron:ipc",
			encodedPrincipal: []byte{byte(id)},
		})
	}

	if err := agent.writeSnapshot(&aeron.Publication{}, 101, 202); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	if want := len(insertionOrder) + 2; offers != want {
		t.Fatalf("snapshot offers = %d, want %d", offers, want)
	}

	var sum [sha256.Size]byte
	copy(sum[:], hash.Sum(nil))
	return sum
}
