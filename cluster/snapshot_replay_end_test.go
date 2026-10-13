package cluster

import (
	"bytes"
	"strings"
	"testing"

	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestSnapshotReplayHandlesUnexpectedReplayEnd(t *testing.T) {
	marshaller := codecs.NewSbeGoMarshaller()
	begin := snapshotFragments(mustSnapshotMarker(t, marshaller, codecs.SnapshotMark.BEGIN), 256, 64)
	session, err := codecs.ClientSessionPacket(marshaller, true, 41, 104, []byte("aeron:ipc"), bytes.Repeat([]byte{1}, 900))
	if err != nil {
		t.Fatal(err)
	}
	sessionFragments := snapshotFragments(session, 256, nextFragmentOffset(begin))
	end := snapshotFragments(mustSnapshotMarker(t, marshaller, codecs.SnapshotMark.END), 256, nextFragmentOffset(begin))
	for _, closed := range []bool{true, false} {
		for _, test := range []struct {
			name      string
			fragments []snapshotFragment
			wantError bool
		}{
			{"session begin only", append(append([]snapshotFragment{}, begin...), sessionFragments[:1]...), true},
			{"session begin and middle", append(append([]snapshotFragment{}, begin...), sessionFragments[:2]...), true},
			{"missing snapshot end", begin, true},
			{"complete snapshot", append(append([]snapshotFragment{}, begin...), end...), false},
		} {
			state := "end of stream"
			if closed {
				state = "closed"
			}
			t.Run(state+"/"+test.name, func(t *testing.T) {
				image := &endedSnapshotTestImage{
					fragmentedSnapshotTestImage: &fragmentedSnapshotTestImage{fragments: test.fragments, termBufferLength: testTermBufferLength},
					closed:                      closed,
				}
				service := &snapshotSessionService{}
				agent := &ClusteredServiceAgent{
					opts:     &Options{IdleStrategy: &snapshotReplayPollLimit{t: t, remaining: len(test.fragments) + 2}},
					service:  service,
					sessions: make(map[int64]ClientSession),
				}
				err := agent.replaySnapshot(image)
				if test.wantError {
					if err == nil || !strings.Contains(err.Error(), "snapshot ended unexpectedly") {
						t.Fatalf("ended incomplete replay error = %v", err)
					}
					if len(agent.sessions) != 0 || service.sessionsAtStart != nil {
						t.Fatal("incomplete replay applied a partial session or started the service")
					}
				} else if err != nil || service.sessionsAtStart == nil {
					t.Fatalf("complete snapshot at replay end: error=%v started=%v", err, service.sessionsAtStart != nil)
				}
			})
		}
	}
}

type endedSnapshotTestImage struct {
	*fragmentedSnapshotTestImage
	closed bool
}

func (i *endedSnapshotTestImage) IsClosed() bool {
	return i.closed && i.next == len(i.fragments)
}

func (i *endedSnapshotTestImage) IsEndOfStream() bool {
	return !i.closed && i.next == len(i.fragments)
}

type snapshotReplayPollLimit struct {
	t         *testing.T
	remaining int
}

func (i *snapshotReplayPollLimit) Idle(int) {
	i.t.Helper()
	i.remaining--
	if i.remaining < 0 {
		i.t.Fatal("snapshot replay kept polling after its image ended")
	}
}
