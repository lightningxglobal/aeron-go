package aeron

import (
	"bytes"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/util"
	"github.com/stretchr/testify/require"
)

const fragmentAssemblerTestTermLength = int32(16 * 1024)

func TestFragmentAssemblerRejectsDiscontinuousAndIncompleteMessages(t *testing.T) {
	tests := []struct {
		name      string
		fragments []fragmentAssemblerTestFragment
	}{
		{
			name: "gap",
			fragments: []fragmentAssemblerTestFragment{
				newFragmentAssemblerTestFragment([]byte("first"), beginFrag, 64),
				newFragmentAssemblerTestFragment([]byte("last"), endFrag, 160),
			},
		},
		{
			name: "overlap",
			fragments: []fragmentAssemblerTestFragment{
				newFragmentAssemblerTestFragment([]byte("first"), beginFrag, 64),
				newFragmentAssemblerTestFragment([]byte("last"), endFrag, 64),
			},
		},
		{
			name: "missing begin",
			fragments: []fragmentAssemblerTestFragment{
				newFragmentAssemblerTestFragment([]byte("middle"), 0, 64),
				newFragmentAssemblerTestFragment([]byte("last"), endFrag, 128),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			assembler := NewFragmentAssembler(func(*atomic.Buffer, int32, int32, *logbuffer.Header) {
				calls++
			}, 0)
			for i := range test.fragments {
				test.fragments[i].send(assembler)
			}
			if calls != 0 {
				t.Fatalf("delegate calls = %d, want 0", calls)
			}
		})
	}
}

func TestFragmentAssemblerNestedBeginStartsANewMessageWithoutPartialDelivery(t *testing.T) {
	var messages [][]byte
	assembler := NewFragmentAssembler(func(buffer *atomic.Buffer, offset int32, length int32, _ *logbuffer.Header) {
		messages = append(messages, buffer.GetBytesArray(offset, length))
	}, 0)

	newFragmentAssemblerTestFragment([]byte("discarded"), beginFrag, 64).send(assembler)
	newFragmentAssemblerTestFragment([]byte("new-"), beginFrag, 128).send(assembler)
	if len(messages) != 0 {
		t.Fatalf("delegate received partial message after nested begin: %q", messages)
	}
	newFragmentAssemblerTestFragment([]byte("message"), endFrag, 192).send(assembler)

	if len(messages) != 1 || !bytes.Equal(messages[0], []byte("new-message")) {
		t.Fatalf("assembled messages = %q, want [new-message]", messages)
	}
}

func TestFragmentAssemblerCompletesHeaderFromBeginMetadata(t *testing.T) {
	payload := append(bytes.Repeat([]byte{0x5a}, 32), bytes.Repeat([]byte{0xa5}, 16)...)
	begin := newFragmentAssemblerTestFragment(payload[:32], beginFrag, 64)
	end := newFragmentAssemblerTestFragment(payload[32:], endFrag, 128)
	beginBuffer := atomic.MakeBuffer(begin.headerBytes)
	beginBuffer.PutInt64(logbuffer.DataFrameHeader.ReservedValueFieldOffset, 77)
	endBuffer := atomic.MakeBuffer(end.headerBytes)
	endBuffer.PutInt64(logbuffer.DataFrameHeader.ReservedValueFieldOffset, 99)

	calls := 0
	assembler := NewFragmentAssembler(func(buffer *atomic.Buffer, offset int32, length int32, header *logbuffer.Header) {
		calls++
		if got := buffer.GetBytesArray(offset, length); !bytes.Equal(got, payload) {
			t.Fatalf("assembled payload = %x, want %x", got, payload)
		}
		if header.Flags() != unfragmented {
			t.Fatalf("assembled flags = %#x, want %#x", header.Flags(), unfragmented)
		}
		if header.FrameLength() != logbuffer.DataFrameHeader.Length+int32(len(payload)) {
			t.Fatalf("assembled frame length = %d, want %d", header.FrameLength(), logbuffer.DataFrameHeader.Length+int32(len(payload)))
		}
		if header.TermOffset() != 64 || header.TermId() != 7 || header.SessionId() != 19 || header.StreamId() != 106 || header.GetReservedValue() != 77 {
			t.Fatalf("assembled header did not preserve begin metadata: termOffset=%d termId=%d sessionId=%d streamId=%d reserved=%d",
				header.TermOffset(), header.TermId(), header.SessionId(), header.StreamId(), header.GetReservedValue())
		}
		if header.Position() != 192 {
			t.Fatalf("assembled position = %d, want 192", header.Position())
		}
	}, 0)

	begin.send(assembler)
	end.send(assembler)
	if calls != 1 {
		t.Fatalf("delegate calls = %d, want 1", calls)
	}
}

func TestFragmentAssemblerUsesInitialCapacityAndBoundsGrowth(t *testing.T) {
	const initialCapacity = int32(8192)
	assembler := NewFragmentAssembler(func(*atomic.Buffer, int32, int32, *logbuffer.Header) {}, initialCapacity)
	newFragmentAssemblerTestFragment([]byte("begin"), beginFrag, 64).send(assembler)

	builder := assembler.builderBySessionIdMap[19]
	if got := builder.capacity(); got != initialCapacity {
		t.Fatalf("initial builder capacity = %d, want %d", got, initialCapacity)
	}
	newFragmentAssemblerTestFragment([]byte("replacement"), beginFrag, 128).send(assembler)
	if got := builder.capacity(); got != initialCapacity {
		t.Fatalf("builder capacity after reset = %d, want %d", got, initialCapacity)
	}

	minimumBuilder := newFragmentAssemblyBuilder(0)
	minimumBuilder.ensureCapacity(1)
	if got := minimumBuilder.capacity(); got != DefaultFragmentAssemblyBufferLength {
		t.Fatalf("minimum builder capacity = %d, want %d", got, DefaultFragmentAssemblyBufferLength)
	}

	defaultBuilder := newFragmentAssemblyBuilder(0)
	defaultBuilder.ensureCapacity(DefaultFragmentAssemblyBufferLength + 1)
	if got, want := defaultBuilder.capacity(), int32(6144); got != want {
		t.Fatalf("1.5x builder capacity = %d, want %d", got, want)
	}
	defaultBuilder.Reset()
	if got, want := defaultBuilder.capacity(), int32(6144); got != want {
		t.Fatalf("builder capacity after reset = %d, want %d", got, want)
	}

	builder.length = maxFragmentAssemblyBufferLength
	require.Panics(t, func() {
		newFragmentAssemblerTestFragment([]byte("end"), endFrag, 192).send(assembler)
	}, "OnFragment must propagate the builder capacity panic")
	require.Panics(t, func() { builder.ensureCapacity(-1) })
	if got := findSuitableFragmentAssemblyCapacity(int64(maxFragmentAssemblyBufferLength-1), int64(maxFragmentAssemblyBufferLength)); got != int64(maxFragmentAssemblyBufferLength) {
		t.Fatalf("bounded growth capacity = %d, want %d", got, maxFragmentAssemblyBufferLength)
	}
}

func TestFragmentAssemblerAssemblesInterleavedSessionsIndependently(t *testing.T) {
	type delivery struct {
		payload     []byte
		sessionID   int32
		termOffset  int32
		termID      int32
		streamID    int32
		flags       uint8
		frameLength int32
		position    int64
	}
	var deliveries []delivery
	assembler := NewFragmentAssembler(func(buffer *atomic.Buffer, offset int32, length int32, header *logbuffer.Header) {
		deliveries = append(deliveries, delivery{
			payload:     buffer.GetBytesArray(offset, length),
			sessionID:   header.SessionId(),
			termOffset:  header.TermOffset(),
			termID:      header.TermId(),
			streamID:    header.StreamId(),
			flags:       header.Flags(),
			frameLength: header.FrameLength(),
			position:    header.Position(),
		})
	}, 0)

	fragments := []fragmentAssemblerTestFragment{
		newFragmentAssemblerTestFragment([]byte("one-"), beginFrag, 64).withSessionID(19),
		newFragmentAssemblerTestFragment([]byte("two-"), beginFrag, 256).withSessionID(20),
		newFragmentAssemblerTestFragment([]byte("middle-"), 0, 128).withSessionID(19),
		newFragmentAssemblerTestFragment([]byte("middle-"), 0, 320).withSessionID(20),
		newFragmentAssemblerTestFragment([]byte("end"), endFrag, 192).withSessionID(19),
		newFragmentAssemblerTestFragment([]byte("end"), endFrag, 384).withSessionID(20),
	}
	for i := range fragments {
		fragments[i].send(assembler)
	}

	require.Equal(t, []delivery{
		{payload: []byte("one-middle-end"), sessionID: 19, termOffset: 64, termID: 7, streamID: 106,
			flags: unfragmented, frameLength: 46, position: 256},
		{payload: []byte("two-middle-end"), sessionID: 20, termOffset: 256, termID: 7, streamID: 106,
			flags: unfragmented, frameLength: 46, position: 448},
	}, deliveries)
}

type fragmentAssemblerTestFragment struct {
	payload     []byte
	headerBytes []byte
}

func (f fragmentAssemblerTestFragment) withSessionID(sessionID int32) fragmentAssemblerTestFragment {
	atomic.MakeBuffer(f.headerBytes).PutInt32(logbuffer.DataFrameHeader.SessionIDFieldOffset, sessionID)
	return f
}

func newFragmentAssemblerTestFragment(payload []byte, flags uint8, termOffset int32) fragmentAssemblerTestFragment {
	headerBytes := make([]byte, logbuffer.DataFrameHeader.Length)
	header := atomic.MakeBuffer(headerBytes)
	header.PutInt32(logbuffer.DataFrameHeader.FrameLengthFieldOffset, logbuffer.DataFrameHeader.Length+int32(len(payload)))
	header.PutUInt8(logbuffer.DataFrameHeader.FlagsFieldOffset, flags)
	header.PutUInt16(logbuffer.DataFrameHeader.TypeFieldOffset, logbuffer.DataFrameHeader.TypeData)
	header.PutInt32(logbuffer.DataFrameHeader.TermOffsetFieldOffset, termOffset)
	header.PutInt32(logbuffer.DataFrameHeader.SessionIDFieldOffset, 19)
	header.PutInt32(logbuffer.DataFrameHeader.StreamIDFieldOffset, 106)
	header.PutInt32(logbuffer.DataFrameHeader.TermIDFieldOffset, 7)
	return fragmentAssemblerTestFragment{payload: append([]byte(nil), payload...), headerBytes: headerBytes}
}

func (f fragmentAssemblerTestFragment) send(assembler *FragmentAssembler) {
	headerBuffer := atomic.MakeBuffer(f.headerBytes)
	header := (&logbuffer.Header{}).
		Wrap(headerBuffer.Ptr(), headerBuffer.Capacity()).
		SetInitialTermID(7).
		SetPositionBitsToShift(int32(util.NumberOfTrailingZeroes(uint32(fragmentAssemblerTestTermLength)))).
		SetOffset(0)
	assembler.OnFragment(atomic.MakeBuffer(f.payload), 0, int32(len(f.payload)), header)
}
