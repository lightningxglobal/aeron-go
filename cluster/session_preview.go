package cluster

import "github.com/lirm/aeron-go/aeron/atomic"

// SessionMessagePreviewer is an optional service extension for speculative
// computation on the committed prefix of a log poll. Returning false stops
// preview only. Calls may be absent, repeated or discarded on any member,
// including during replay. Copy any needed bytes before returning. Never
// mutate the buffer, apply state, send replies or advance progress here.
// OnSessionMessage remains authoritative. Match any cached result against
// the actual message and current state before use.
type SessionMessagePreviewer interface {
	OnSessionMessagePreview(sessionID, timestamp, logPosition int64, buffer *atomic.Buffer, offset, length int32) bool
}

type previewImageReader interface {
	PreviewBounded(func(*atomic.Buffer, int32, int32, int64) bool, int64, int)
}

func (a *boundedLogAdapter) previewMessage(b *atomic.Buffer, off, length int32, position int64) bool {
	// Java Aeron 1.52.3 writes schema 16 with the same 24-byte fixed block.
	const maxPreviewVersion = 16
	const prefix = SBEHeaderLength + SessionMessageHeaderLength
	if length < prefix || b.GetUInt16(off) != SessionMessageHeaderLength ||
		b.GetUInt16(off+2) != SessionMessageHeaderTemplateId || b.GetUInt16(off+4) != ClusterSchemaId ||
		b.GetUInt16(off+6) > maxPreviewVersion {
		return false
	}
	id := b.GetInt64(off + SBEHeaderLength + 8)
	if a.agent.sessions[id] == nil {
		return false
	}
	return a.previewer.OnSessionMessagePreview(id, b.GetInt64(off+SBEHeaderLength+16), position, b, off+prefix, length-prefix)
}
