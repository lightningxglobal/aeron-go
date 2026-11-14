package cluster

import (
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/cluster/codecs"
)

// Java ClusteredServiceAgent.offer has no role check; followers must reach the
// consensus module so its per-service message counter keeps pace with the log.
func TestOfferSendsToConsensusModuleOnEveryRole(t *testing.T) {
	for _, role := range []Role{Leader, Follower, Candidate} {
		var gotHdr []byte
		var gotPayload string
		calls := 0
		agent := &ClusteredServiceAgent{
			role: role,
			opts: &Options{ServiceId: 0},
			proxy: &consensusModuleProxy{testOffer2: func(b1 *atomic.Buffer, o1, l1 int32, b2 *atomic.Buffer, o2, l2 int32) int64 {
				calls++
				gotHdr = append([]byte(nil), b1.GetBytesArray(o1, l1)...)
				gotPayload = string(b2.GetBytesArray(o2, l2))
				return 123
			}},
			sessionMsgHdrBuffer: codecs.MakeClusterMessageBuffer(SessionMessageHeaderTemplateId, SessionMessageHdrBlockLength),
			clusterTime:         777,
		}
		agent.sessionMsgHdrBuffer.PutInt64(SBEHeaderLength, 9)
		got := agent.Offer(atomic.MakeBuffer([]byte("msg")), 0, 3)
		if got != 123 || calls != 1 || gotPayload != "msg" {
			t.Fatalf("role %v: result=%d calls=%d payload=%q", role, got, calls, gotPayload)
		}
		hdr := atomic.MakeBuffer(gotHdr)
		if hdr.GetInt64(SBEHeaderLength) != 9 || hdr.GetInt64(SBEHeaderLength+16) != 777 {
			t.Fatalf("role %v: header leadershipTermId/timestamp wrong", role)
		}
	}
}
