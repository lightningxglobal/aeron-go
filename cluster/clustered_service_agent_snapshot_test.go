package cluster

import (
	"bytes"
	"crypto/sha256"
	"math"
	"strings"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
)

func TestClusteredServiceAgentLargePrincipalSnapshotRestart(t *testing.T) {
	responseChannel := "aeron:udp?endpoint=127.0.0.1:7777|alias=" + strings.Repeat("r", 700)
	principal := bytes.Repeat([]byte{0x7b}, 900)
	var records [][]byte
	source := &ClusteredServiceAgent{
		opts:                     &Options{IdleStrategy: idlestrategy.Busy{}, RangeChecking: true},
		service:                  &snapshotSessionService{},
		sessions:                 make(map[int64]ClientSession),
		markFileUpdateDeadlineMs: math.MaxInt64,
		snapshotTestOps: &snapshotTestOps{
			offer: func(packet []byte) int64 {
				records = append(records, append([]byte(nil), packet...))
				return int64(len(packet))
			},
		},
	}
	source.addSessionFromSnapshot(&containerClientSession{
		id: 41, responseStreamId: 104, responseChannel: responseChannel, encodedPrincipal: principal,
	})
	if err := source.writeSnapshot(&aeron.Publication{}, 101, 202); err != nil {
		t.Fatalf("take snapshot: %v", err)
	}

	var fragments []snapshotFragment
	nextTermOffset := int32(64)
	for _, record := range records {
		recordFragments := snapshotFragments(record, 256, nextTermOffset)
		fragments = append(fragments, recordFragments...)
		nextTermOffset = nextFragmentOffset(recordFragments)
	}
	service := &snapshotSessionService{}
	restarted := &ClusteredServiceAgent{
		opts:     &Options{IdleStrategy: idlestrategy.Busy{}, AppVersion: 0},
		service:  service,
		sessions: make(map[int64]ClientSession),
	}
	image := &fragmentedSnapshotTestImage{fragments: fragments, termBufferLength: testTermBufferLength}
	if err := restarted.replaySnapshot(image); err != nil {
		t.Fatalf("restart from fragmented snapshot: %v", err)
	}
	restored, ok := restarted.sessions[41].(*containerClientSession)
	if !ok || restored.responseChannel != responseChannel || !bytes.Equal(restored.encodedPrincipal, principal) {
		t.Fatalf("restored large session = %#v", restored)
	}
	if !service.sessionsAtStart[41] {
		t.Fatalf("restored session was not visible to service OnStart: %v", service.sessionsAtStart)
	}
}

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
