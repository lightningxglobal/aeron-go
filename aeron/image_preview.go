package aeron

import (
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
)

// PreviewBounded visits a contiguous prefix of complete, unfragmented data
// frames without consuming them. Only the image owner may call this method.
// The handler borrows the read-only payload until it returns, and false stops
// the preview. The ordinary poll remains the only consumer.
func (img *image) PreviewBounded(visit func(*atomic.Buffer, int32, int32, int64) bool, limit int64, budget int) {
	if img.IsClosed() || budget <= 0 {
		return
	}
	pos := img.subscriberPosition.get()
	if pos < 0 || pos >= limit {
		return
	}
	buf := img.termBuffers[indexByPosition(pos, img.positionBitsToShift)]
	h := logbuffer.DataFrameHeader
	off := int32(pos) & img.termLengthMask
	termID := img.header.InitialTermId() + int32(pos>>img.positionBitsToShift)
	for budget > 0 && buf.Capacity()-off >= h.Length && limit-pos >= int64(h.Length) {
		length := logbuffer.GetFrameLength(buf, off)
		const mask = int64(logbuffer.FrameAlignment - 1)
		step := (int64(length) + mask) &^ mask
		if length < h.Length || step > int64(buf.Capacity()-off) || step > limit-pos ||
			buf.GetUInt16(off+h.TypeFieldOffset) != h.TypeData ||
			logbuffer.GetFlags(buf, off)&unfragmented != unfragmented ||
			logbuffer.GetTermId(buf, off) != termID || buf.GetInt32(off+h.TermOffsetFieldOffset) != off {
			return
		}
		pos += step
		if !visit(buf, off+h.Length, length-h.Length, pos) {
			return
		}
		off += int32(step)
		budget--
	}
}
