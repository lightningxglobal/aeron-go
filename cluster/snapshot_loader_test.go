package cluster

import (
	"bytes"
	"strings"
	"testing"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/aeron/util"
	"github.com/lirm/aeron-go/cluster/codecs"
)

const (
	testBeginFlag        = uint8(0x80)
	testEndFlag          = uint8(0x40)
	testUnfragmented     = testBeginFlag | testEndFlag
	testTermBufferLength = int32(16 * 1024)
)

func TestSnapshotLoaderRestoresFragmentedSessionRecordOnce(t *testing.T) {
	marshaller := codecs.NewSbeGoMarshaller()
	begin := mustSnapshotMarker(t, marshaller, codecs.SnapshotMark.BEGIN)
	responseChannel := "aeron:udp?endpoint=127.0.0.1:7777|alias=" + strings.Repeat("r", 700)
	principal := bytes.Repeat([]byte{0xa5}, 900)
	session, err := codecs.ClientSessionPacket(marshaller, true, 41, 104, []byte(responseChannel), principal)
	if err != nil {
		t.Fatalf("encode client session: %v", err)
	}
	end := mustSnapshotMarker(t, marshaller, codecs.SnapshotMark.END)

	fragments := snapshotFragments(begin, 256, 64)
	fragments = append(fragments, snapshotFragments(session, 256, nextFragmentOffset(fragments))...)
	fragments = append(fragments, snapshotFragments(end, 256, nextFragmentOffset(fragments))...)
	image := &fragmentedSnapshotTestImage{fragments: fragments, termBufferLength: testTermBufferLength}
	decodeCalls := 0
	agent := &ClusteredServiceAgent{
		sessions: make(map[int64]ClientSession),
		newSnapshotSession: func(id int64, streamID int32, channel string, gotPrincipal []byte, agent *ClusteredServiceAgent) (*containerClientSession, error) {
			decodeCalls++
			return &containerClientSession{
				id: id, responseStreamId: streamID, responseChannel: channel,
				encodedPrincipal: append([]byte(nil), gotPrincipal...), agent: agent,
			}, nil
		},
	}

	loader := runSnapshotLoader(t, agent, image)
	if loader.err != nil {
		t.Fatalf("restore fragmented snapshot: %v", loader.err)
	}
	if image.pollCalls != 0 {
		t.Fatalf("Image.Poll calls = %d, want 0", image.pollCalls)
	}
	if decodeCalls != 1 {
		t.Fatalf("session decode calls = %d, want 1", decodeCalls)
	}
	restored, ok := agent.sessions[41].(*containerClientSession)
	if !ok {
		t.Fatalf("restored session = %T, want *containerClientSession", agent.sessions[41])
	}
	if restored.responseChannel != responseChannel || !bytes.Equal(restored.encodedPrincipal, principal) {
		t.Fatalf("restored session payload mismatch: channel length=%d principal length=%d", len(restored.responseChannel), len(restored.encodedPrincipal))
	}
}

func TestSnapshotLoaderRejectsFragmentDiscontinuityWithoutApplyingSession(t *testing.T) {
	marshaller := codecs.NewSbeGoMarshaller()
	packet, err := codecs.ClientSessionPacket(marshaller, true, 7, 104, []byte("aeron:ipc"), bytes.Repeat([]byte{1}, 700))
	if err != nil {
		t.Fatalf("encode client session: %v", err)
	}

	for _, test := range []struct {
		name   string
		mutate func([]snapshotFragment) []snapshotFragment
	}{
		{
			name: "missing middle",
			mutate: func(fragments []snapshotFragment) []snapshotFragment {
				return append(fragments[:1:1], fragments[2:]...)
			},
		},
		{
			name: "term offset gap",
			mutate: func(fragments []snapshotFragment) []snapshotFragment {
				setSnapshotFragmentTermOffset(&fragments[1], fragments[1].termOffset()+logbuffer.FrameAlignment)
				return fragments
			},
		},
		{
			name: "term offset overlap",
			mutate: func(fragments []snapshotFragment) []snapshotFragment {
				setSnapshotFragmentTermOffset(&fragments[1], fragments[1].termOffset()-logbuffer.FrameAlignment)
				return fragments
			},
		},
		{
			name: "missing begin",
			mutate: func(fragments []snapshotFragment) []snapshotFragment {
				return fragments[1:]
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fragments := test.mutate(snapshotFragments(packet, 256, 64))
			image := &fragmentedSnapshotTestImage{fragments: fragments, termBufferLength: testTermBufferLength}
			calls := 0
			agent := &ClusteredServiceAgent{
				sessions: make(map[int64]ClientSession),
				newSnapshotSession: func(int64, int32, string, []byte, *ClusteredServiceAgent) (*containerClientSession, error) {
					calls++
					return &containerClientSession{id: 7}, nil
				},
			}

			loader := runSnapshotLoader(t, agent, image)
			if loader.err == nil || !strings.Contains(loader.err.Error(), "fragment") {
				t.Fatalf("loader error = %v, want fragment discontinuity", loader.err)
			}
			if calls != 0 || len(agent.sessions) != 0 {
				t.Fatalf("partial session apply: decode calls=%d sessions=%d", calls, len(agent.sessions))
			}
		})
	}
}

func TestSnapshotLoaderRejectsOversizeFragmentedRecordWithoutApplyingSession(t *testing.T) {
	termLength := int32(1024)
	maxMessageLength := logbuffer.ComputeMaxMessageLength(termLength)
	packet := bytes.Repeat([]byte{1}, int(maxMessageLength)+1)
	image := &fragmentedSnapshotTestImage{
		fragments:        snapshotFragments(packet, 64, 64),
		termBufferLength: termLength,
	}
	agent := &ClusteredServiceAgent{sessions: make(map[int64]ClientSession)}

	loader := runSnapshotLoader(t, agent, image)
	if loader.err == nil || !strings.Contains(loader.err.Error(), "max message length") {
		t.Fatalf("loader error = %v, want max message length failure", loader.err)
	}
	if len(agent.sessions) != 0 {
		t.Fatalf("sessions applied = %d, want 0", len(agent.sessions))
	}
}

func TestImageControlledFragmentAssemblerPreservesMessageOnAbortAndCompletesHeader(t *testing.T) {
	message := bytes.Repeat([]byte{0x5a}, 48)
	fragments := snapshotFragments(message, 32, 64)
	atomic.MakeBuffer(fragments[0].headerBytes).PutInt64(logbuffer.DataFrameHeader.ReservedValueFieldOffset, 77)
	atomic.MakeBuffer(fragments[1].headerBytes).PutInt64(logbuffer.DataFrameHeader.ReservedValueFieldOffset, 99)
	delegateCalls := 0
	assembler := aeron.NewImageControlledFragmentAssembler(
		func(buffer *atomic.Buffer, offset int32, length int32, header *logbuffer.Header) term.ControlledPollAction {
			delegateCalls++
			if got := buffer.GetBytesArray(offset, length); !bytes.Equal(got, message) {
				t.Fatalf("assembled message = %x, want %x", got, message)
			}
			if header.Flags() != testUnfragmented || header.FrameLength() != logbuffer.DataFrameHeader.Length+int32(len(message)) {
				t.Fatalf("assembled header flags=%x frameLength=%d", header.Flags(), header.FrameLength())
			}
			if header.TermOffset() != 64 || header.TermId() != 7 || header.GetReservedValue() != 77 {
				t.Fatalf("assembled header termOffset=%d termId=%d reserved=%d", header.TermOffset(), header.TermId(), header.GetReservedValue())
			}
			if header.Position() != 192 {
				t.Fatalf("assembled header position=%d, want 192", header.Position())
			}
			if delegateCalls == 1 {
				return term.ControlledPollActionAbort
			}
			return term.ControlledPollActionContinue
		},
		16,
		logbuffer.ComputeMaxMessageLength(testTermBufferLength),
	)

	begin := &fragments[0]
	end := &fragments[1]
	if action := assembler.OnFragment(atomic.MakeBuffer(begin.payload), 0, int32(len(begin.payload)), begin.header(testTermBufferLength)); action != term.ControlledPollActionContinue {
		t.Fatalf("begin action=%v, want CONTINUE", action)
	}
	if action := assembler.OnFragment(atomic.MakeBuffer(end.payload), 0, int32(len(end.payload)), end.header(testTermBufferLength)); action != term.ControlledPollActionAbort {
		t.Fatalf("first end action=%v, want ABORT", action)
	}
	if action := assembler.OnFragment(atomic.MakeBuffer(end.payload), 0, int32(len(end.payload)), end.header(testTermBufferLength)); action != term.ControlledPollActionContinue {
		t.Fatalf("retried end action=%v, want CONTINUE", action)
	}
	if delegateCalls != 2 {
		t.Fatalf("delegate calls=%d, want 2", delegateCalls)
	}
}

func mustSnapshotMarker(t *testing.T, marshaller *codecs.SbeGoMarshaller, mark codecs.SnapshotMarkEnum) []byte {
	t.Helper()
	packet, err := codecs.SnapshotMarkerPacket(
		marshaller, true, snapshotTypeId, 101, 202, 0, mark, codecs.ClusterTimeUnit.MILLIS, 0)
	if err != nil {
		t.Fatalf("encode snapshot marker: %v", err)
	}
	return packet
}

func runSnapshotLoader(t *testing.T, agent *ClusteredServiceAgent, image *fragmentedSnapshotTestImage) *snapshotLoader {
	t.Helper()
	loader := newSnapshotLoader(agent, image)
	for i := 0; i < len(image.fragments)+2 && !loader.isDone; i++ {
		loader.poll()
	}
	if !loader.isDone {
		t.Fatal("snapshot loader did not finish")
	}
	return loader
}

type snapshotFragment struct {
	payload     []byte
	headerBytes []byte
}

func snapshotFragments(message []byte, maxPayload int32, firstTermOffset int32) []snapshotFragment {
	var fragments []snapshotFragment
	termOffset := firstTermOffset
	for payloadOffset := int32(0); payloadOffset < int32(len(message)); {
		length := minSnapshotFragmentLength(maxPayload, int32(len(message))-payloadOffset)
		flags := uint8(0)
		if payloadOffset == 0 {
			flags |= testBeginFlag
		}
		if payloadOffset+length == int32(len(message)) {
			flags |= testEndFlag
		}
		fragments = append(fragments, newSnapshotFragment(message[payloadOffset:payloadOffset+length], flags, termOffset))
		termOffset += util.AlignInt32(logbuffer.DataFrameHeader.Length+length, logbuffer.FrameAlignment)
		payloadOffset += length
	}
	return fragments
}

func newSnapshotFragment(payload []byte, flags uint8, termOffset int32) snapshotFragment {
	headerBytes := make([]byte, logbuffer.DataFrameHeader.Length)
	header := atomic.MakeBuffer(headerBytes)
	header.PutInt32(logbuffer.DataFrameHeader.FrameLengthFieldOffset, logbuffer.DataFrameHeader.Length+int32(len(payload)))
	header.PutUInt8(logbuffer.DataFrameHeader.FlagsFieldOffset, flags)
	header.PutUInt16(logbuffer.DataFrameHeader.TypeFieldOffset, logbuffer.DataFrameHeader.TypeData)
	header.PutInt32(logbuffer.DataFrameHeader.TermOffsetFieldOffset, termOffset)
	header.PutInt32(logbuffer.DataFrameHeader.SessionIDFieldOffset, 19)
	header.PutInt32(logbuffer.DataFrameHeader.StreamIDFieldOffset, 106)
	header.PutInt32(logbuffer.DataFrameHeader.TermIDFieldOffset, 7)
	return snapshotFragment{payload: append([]byte(nil), payload...), headerBytes: headerBytes}
}

func (f *snapshotFragment) header(termBufferLength int32) *logbuffer.Header {
	buffer := atomic.MakeBuffer(f.headerBytes)
	return (&logbuffer.Header{}).
		Wrap(buffer.Ptr(), buffer.Capacity()).
		SetInitialTermID(7).
		SetPositionBitsToShift(int32(util.NumberOfTrailingZeroes(uint32(termBufferLength)))).
		SetOffset(0)
}

func (f *snapshotFragment) termOffset() int32 {
	return atomic.MakeBuffer(f.headerBytes).GetInt32(logbuffer.DataFrameHeader.TermOffsetFieldOffset)
}

func setSnapshotFragmentTermOffset(fragment *snapshotFragment, termOffset int32) {
	atomic.MakeBuffer(fragment.headerBytes).PutInt32(logbuffer.DataFrameHeader.TermOffsetFieldOffset, termOffset)
}

func nextFragmentOffset(fragments []snapshotFragment) int32 {
	last := &fragments[len(fragments)-1]
	return last.termOffset() + util.AlignInt32(logbuffer.DataFrameHeader.Length+int32(len(last.payload)), logbuffer.FrameAlignment)
}

func minSnapshotFragmentLength(a, b int32) int32 {
	if a < b {
		return a
	}
	return b
}

type fragmentedSnapshotTestImage struct {
	fragments        []snapshotFragment
	next             int
	termBufferLength int32
	pollCalls        int
}

func (i *fragmentedSnapshotTestImage) Poll(handler term.FragmentHandler, fragmentLimit int) int {
	i.pollCalls++
	if i.next >= len(i.fragments) || fragmentLimit == 0 {
		return 0
	}
	fragment := &i.fragments[i.next]
	i.next++
	handler(atomic.MakeBuffer(fragment.payload), 0, int32(len(fragment.payload)), fragment.header(i.termBufferLength))
	return 1
}

func (i *fragmentedSnapshotTestImage) ControlledPoll(handler term.ControlledFragmentHandler, fragmentLimit int) int {
	if i.next >= len(i.fragments) || fragmentLimit == 0 {
		return 0
	}
	fragment := &i.fragments[i.next]
	action := handler(atomic.MakeBuffer(fragment.payload), 0, int32(len(fragment.payload)), fragment.header(i.termBufferLength))
	if action == term.ControlledPollActionAbort {
		return 0
	}
	i.next++
	return 1
}

func (*fragmentedSnapshotTestImage) IsClosed() bool { return false }
func (i *fragmentedSnapshotTestImage) BoundedPoll(handler term.FragmentHandler, _ int64, fragmentLimit int) int {
	return i.Poll(handler, fragmentLimit)
}
func (*fragmentedSnapshotTestImage) Position() int64                   { return 0 }
func (*fragmentedSnapshotTestImage) IsEndOfStream() bool               { return false }
func (*fragmentedSnapshotTestImage) SessionID() int32                  { return 19 }
func (*fragmentedSnapshotTestImage) CorrelationID() int64              { return 0 }
func (*fragmentedSnapshotTestImage) SubscriptionRegistrationID() int64 { return 0 }
func (i *fragmentedSnapshotTestImage) TermBufferLength() int32         { return i.termBufferLength }
func (*fragmentedSnapshotTestImage) ActiveTransportCount() int32       { return 1 }
func (*fragmentedSnapshotTestImage) Close() error                      { return nil }

var _ aeron.Image = (*fragmentedSnapshotTestImage)(nil)
