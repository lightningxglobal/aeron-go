package aeron

import (
	"reflect"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
)

func TestPreviewBounded(t *testing.T) {
	img := &image{positionBitsToShift: 8, termLengthMask: 255,
		subscriberPosition: NewPosition(atomic.MakeBuffer(make([]byte, 128)), 0)}
	img.header.SetInitialTermID(7).SetPositionBitsToShift(8)
	img.subscriberPosition.set(320)
	buf := atomic.MakeBuffer(make([]byte, 256))
	img.termBuffers[1] = buf
	h := logbuffer.DataFrameHeader
	for off := int32(64); off < 256; off += 64 {
		logbuffer.SetFrameLength(buf, off, 33)
		logbuffer.SetFrameType(buf, off, h.TypeData)
		buf.PutInt32(off+h.TermIDFieldOffset, 8)
		buf.PutInt32(off+h.TermOffsetFieldOffset, off)
		buf.PutUInt8(off+h.FlagsFieldOffset, 0xc0)
	}
	check := func(limit int64, budget, stop int, want ...int64) {
		t.Helper()
		var seen []int64
		img.PreviewBounded(func(b *atomic.Buffer, offset, length int32, pos int64) bool {
			if b != buf || length != 1 || offset != 96+int32(len(seen))*64 {
				t.Fatal("wrong payload")
			}
			seen = append(seen, pos)
			return len(seen) != stop
		}, limit, budget)
		if !reflect.DeepEqual(seen, want) || img.Position() != 320 || img.header.Offset() != 0 {
			t.Fatalf("preview %v, want %v, position %d", seen, want, img.Position())
		}
	}
	check(319, 8, 0)
	check(383, 8, 0)
	check(384, 8, 0, 384)
	check(512, 1, 0, 384)
	check(512, 8, 2, 384, 448)
	check(1024, 8, 0, 384, 448, 512)
	buf.PutUInt8(128+h.FlagsFieldOffset, 0x80)
	check(512, 8, 0, 384)
	buf.PutUInt8(128+h.FlagsFieldOffset, 0xc0)
	logbuffer.SetFrameType(buf, 128, h.TypePad)
	check(512, 8, 0, 384)
	logbuffer.SetFrameType(buf, 128, h.TypeData)
	for _, n := range []int32{-1, 0, 31, 1<<31 - 1} {
		logbuffer.SetFrameLength(buf, 128, n)
		check(512, 8, 0, 384)
	}
	logbuffer.SetFrameLength(buf, 128, 33)
	var applied []int64
	img.BoundedPoll(func(_ *atomic.Buffer, _, _ int32, header *logbuffer.Header) {
		applied = append(applied, header.Position())
	}, 512, 3)
	if !reflect.DeepEqual(applied, []int64{384, 448, 512}) || img.Position() != 512 {
		t.Fatalf("poll %v position %d", applied, img.Position())
	}
}
