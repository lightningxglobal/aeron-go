package cluster

import (
	"math"
	"testing"

	"github.com/lirm/aeron-go/aeron/counters"
)

// leaderLogHarness is a joined Leader at commit 100 whose log image has
// consumed up to position and whose publication ended at eos.
func leaderLogHarness(t *testing.T, role Role, position, eos int64) (*terminationHarness, *int) {
	t.Helper()
	h := newTerminationHarness(t, true)
	h.agent.role = role
	h.agent.recoveryComplete = true
	commit, err := counters.NewReadableRegisteredCounter(h.agent.counters, terminationCommitRegistration, 0)
	if err != nil {
		t.Fatal(err)
	}
	h.agent.commitPosition = commit
	h.image.position, h.image.eos = position, eos
	fires := 0
	h.agent.activeLogTestOps = &activeLogTestOps{leaderLogEnded: func() { fires++ }}
	return h, &fires
}

func TestLeaderLogEndedClosesLogAndDemotesOnce(t *testing.T) {
	h, fires := leaderLogHarness(t, Leader, 100, 800)
	before := h.agent.ServiceProgress()
	if !before.CaughtUp || before.Role != Leader {
		t.Fatalf("precondition progress = %+v", before)
	}
	for i := 0; i < 3; i++ {
		if _, err := h.agent.doWork(); err != nil {
			t.Fatal(err)
		}
	}
	progress := h.agent.ServiceProgress()
	if *fires != 1 || h.image.closes != 1 || h.agent.logAdapter.image != nil || h.agent.logEos != nil {
		t.Fatalf("fires=%d closes=%d image=%v logEos=%v, want one close", *fires, h.image.closes, h.agent.logAdapter.image, h.agent.logEos)
	}
	if progress.Role != Follower || progress.ActiveLogJoined || progress.CaughtUp || h.agent.logPosition != 100 {
		t.Fatalf("progress after leader log end = %+v logPos=%d", progress, h.agent.logPosition)
	}
	if len(h.service.roles) != 1 || h.service.roles[0] != Follower {
		t.Fatalf("role changes = %v, want exactly [Follower]", h.service.roles)
	}
	if h.sessionCloses != 1 {
		t.Fatalf("session publications closed = %d, want 1 on demotion", h.sessionCloses)
	}
	if offer := h.agent.offerToSession(42, nil, nil, 0, 0, nil); offer != ClientSessionMockedOffer {
		t.Fatalf("offer after demotion = %d, want mocked", offer)
	}
}

func TestLeaderLogEndedDoesNotFire(t *testing.T) {
	for _, tc := range []struct {
		name     string
		role     Role
		position int64
		eos      int64
	}{
		{"committed part not yet read", Leader, 96, 800},
		{"steady state leader", Leader, 100, math.MaxInt64},
		{"follower", Follower, 100, 800},
		// A replay join uses the follower role even while the image has an
		// end-of-stream position; only isDone may close it.
		{"follower replay image with end of stream", Follower, 64, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, fires := leaderLogHarness(t, tc.role, tc.position, tc.eos)
			for i := 0; i < 3; i++ {
				if _, err := h.agent.doWork(); err != nil {
					t.Fatal(err)
				}
			}
			if *fires != 0 || h.image.closes != 0 || h.agent.role != tc.role || len(h.service.roles) != 0 {
				t.Fatalf("fires=%d closes=%d role=%v changes=%v, want untouched", *fires, h.image.closes, h.agent.role, h.service.roles)
			}
		})
	}
}

// F1: the closure happens only in the top-level duty, never from an idle
// reached inside a service callback.
func TestLeaderLogEndedNeverFiresFromCallbackIdle(t *testing.T) {
	h, fires := leaderLogHarness(t, Leader, 100, 800)
	for i := 0; i < 3; i++ {
		h.agent.Idle(0)
		h.agent.IdleStrategy().Idle(0)
		agentIdler{h.agent}.Idle(0)
	}
	if *fires != 0 || h.image.closes != 0 || h.agent.role != Leader || len(h.service.roles) != 0 {
		t.Fatalf("idle demoted: fires=%d closes=%d role=%v", *fires, h.image.closes, h.agent.role)
	}
}

func TestLeaderLogEndedRequiresImageEndOfStreamSupport(t *testing.T) {
	h, fires := leaderLogHarness(t, Leader, 100, 800)
	h.agent.logEos = nil
	if _, err := h.agent.doWork(); err != nil {
		t.Fatal(err)
	}
	if *fires != 0 || h.agent.role != Leader {
		t.Fatalf("fired without end-of-stream support: fires=%d role=%v", *fires, h.agent.role)
	}
}
