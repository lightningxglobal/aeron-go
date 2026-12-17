package cluster

import (
	"reflect"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/cluster/codecs"
)

type previewImage struct {
	snapshotTestImage
	previews int
}

func (i *previewImage) PreviewBounded(fn func(*atomic.Buffer, int32, int32, int64) bool, limit int64, budget int) {
	i.previews++
	for n, raw := range i.frames {
		end := int64(n+1) * 96
		if n >= budget || end > limit || !fn(atomic.MakeBuffer(raw), 0, int32(len(raw)), end) {
			break
		}
	}
}

func (i *previewImage) BoundedPoll(fn term.FragmentHandler, limit int64, budget int) int {
	for i.next < len(i.frames) && i.next < budget && int64(i.next+1)*96 <= limit {
		raw := i.frames[i.next]
		frame := newSnapshotFragment(raw, testUnfragmented, int32(i.next)*96)
		fn(atomic.MakeBuffer(raw), 0, int32(len(raw)), frame.header(65536))
		i.next++
	}
	return i.next
}

type previewService struct {
	snapshotSessionService
	agent  *ClusteredServiceAgent
	events []int64
	stop   bool
}

func (s *previewService) OnSessionMessagePreview(id, timestamp, position int64, b *atomic.Buffer, off, size int32) bool {
	if id != 1 || s.agent.clusterTime != 0 || s.agent.logPosition != 0 || size != 1 ||
		b.GetUInt8(off) != uint8(timestamp) || position != timestamp*96 {
		panic("preview changed agent state or decoded the wrong record")
	}
	s.events = append(s.events, -timestamp)
	return !s.stop
}

func (s *previewService) OnSessionMessage(session ClientSession, ts int64, _ *atomic.Buffer, _, _ int32, h *logbuffer.Header) {
	if s.agent.clusterTime != ts || s.agent.logPosition != h.Position() || h.Position() != ts*96 || s.agent.sessions[1] != session {
		panic("wrong session, position or cluster time during apply")
	}
	s.events = append(s.events, ts)
}

func (s *previewService) OnSessionClose(_ ClientSession, ts int64, _ codecs.CloseReasonEnum) {
	s.events = append(s.events, ts)
}

func previewRecord(kind uint16, ts int64) []byte {
	raw := make([]byte, 33)
	if kind == sessionCloseTemplateId {
		raw = make([]byte, 36)
	}
	b := atomic.MakeBuffer(raw)
	b.PutUInt16(0, SessionMessageHeaderLength)
	b.PutUInt16(2, kind)
	b.PutUInt16(4, ClusterSchemaId)
	b.PutUInt16(6, 16) // Qualified Java 1.52.3 log header.
	b.PutInt64(16, 1)
	b.PutInt64(24, ts)
	b.PutUInt8(32, uint8(ts))
	return raw
}

func TestSessionPreview(t *testing.T) {
	for _, stop := range []bool{false, true} {
		s := &previewService{stop: stop}
		agent := &ClusteredServiceAgent{service: s, sessions: map[int64]ClientSession{1: &containerClientSession{id: 1}}}
		s.agent = agent
		img := &previewImage{}
		img.frames = [][]byte{previewRecord(SessionMessageHeaderTemplateId, 1), previewRecord(SessionMessageHeaderTemplateId, 2), previewRecord(sessionCloseTemplateId, 3)}
		a := &boundedLogAdapter{agent: agent, image: img, options: &Options{LogFragmentLimit: 3}}
		want := []int64{-1, -2, 1, 2, 3}
		if stop {
			want = []int64{-1, 1, 2, 3}
		}
		if a.poll(288) != 3 || !reflect.DeepEqual(s.events, want) || agent.sessions[1] != nil {
			t.Fatalf("events %v, want %v", s.events, want)
		}
	}
}

func TestSessionPreviewOff(t *testing.T) {
	img := &previewImage{}
	img.frames = [][]byte{previewRecord(SessionMessageHeaderTemplateId, 1)}
	a := &boundedLogAdapter{agent: &ClusteredServiceAgent{service: &snapshotSessionService{}}, image: img, options: &Options{LogFragmentLimit: 1}}
	if a.poll(96) != 1 || img.previews != 0 {
		t.Fatal("ordinary service entered preview")
	}
}

func TestSessionPreviewBarriers(t *testing.T) {
	s := &previewService{}
	s.agent = &ClusteredServiceAgent{service: s, sessions: map[int64]ClientSession{1: &containerClientSession{id: 1}}}
	a := &boundedLogAdapter{agent: s.agent, previewer: s}
	for _, kind := range []uint16{timerEventTemplateId, sessionOpenTemplateId, sessionCloseTemplateId,
		clusterActionReqTemplateId, newLeadershipTermTemplateId, membershipChangeTemplateId, 65535} {
		raw := previewRecord(kind, 1)
		if a.previewMessage(atomic.MakeBuffer(raw), 0, int32(len(raw)), 96) {
			t.Fatalf("continued preview through template %d", kind)
		}
	}
	for _, mutate := range []func(*atomic.Buffer){
		func(b *atomic.Buffer) { b.PutUInt16(0, 0) },
		func(b *atomic.Buffer) { b.PutUInt16(4, 0) },
		func(b *atomic.Buffer) { b.PutUInt16(6, 17) },
		func(b *atomic.Buffer) { b.PutInt64(16, 2) },
	} {
		b := atomic.MakeBuffer(previewRecord(SessionMessageHeaderTemplateId, 1))
		mutate(b)
		if a.previewMessage(b, 0, b.Capacity(), 96) {
			t.Fatal("continued preview through unsupported record")
		}
	}
	if a.previewMessage(atomic.MakeBuffer(nil), 0, 0, 96) || len(s.events) != 0 {
		t.Fatal("previewed a barrier")
	}
}
