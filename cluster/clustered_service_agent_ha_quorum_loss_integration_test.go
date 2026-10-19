//go:build aeron

package cluster_test

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	ab "github.com/lirm/aeron-go/aeron/atomic"
	. "github.com/lirm/aeron-go/cluster"
)

func (f *haFixture) owner(member int) (haOwner, bool) {
	var o haOwner
	ok := haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", member)), &o)
	return o, ok
}

func (f *haFixture) assertLeaderLogEnds(phase string, want [3]int) {
	f.t.Helper()
	states, ok := f.statuses()
	if !ok {
		f.t.Fatalf("%s: statuses unavailable", phase)
	}
	for i, s := range states {
		if s.LeaderLogEnds != want[i] {
			f.t.Fatalf("%s: member %d leader-log closures = %d, want %d (all %+v)", phase, i, s.LeaderLogEnds, want[i], states)
		}
	}
}

// A Leader that loses its quorum with an uncommitted log tail must stop acting
// as Leader: its commit-capped spy never reaches end of stream, so only the
// end-of-stream position tells the service the log publication has ended.
func TestGoServiceHAQuorumLossClosesLeaderLog(t *testing.T) {
	f := newHAFixture(t)
	f.connect()
	f.barrier("startup")
	leader := int(f.client.LeaderMemberId())
	term := f.client.LeadershipTermId()
	f.assertLeaderLogEnds("steady state", [3]int{})
	want := [3]int{}
	want[leader] = 1

	for m := 0; m < 3; m++ {
		if m == leader {
			continue
		}
		sequence, member := f.command("PAUSEF", m, term), m
		f.await(fmt.Sprintf("follower %d paused", m), 5*time.Second, func() bool {
			o, ok := f.owner(member)
			return ok && o.Sequence == int64(sequence) && o.Phase == "PAUSED"
		})
	}
	// Appended but never committed: the uncommitted tail behind the spy.
	for i := 0; i < 5; i++ {
		tag := fmt.Sprintf("uncommitted-%d", i)
		payload := ab.MakeBuffer([]byte(tag))
		f.await("offer "+tag, 5*time.Second, func() bool { return f.client.Offer(payload, 0, int32(len(tag))) > 0 })
	}
	// The session cannot be served without a quorum; the rest of the test
	// observes members only.
	f.client.CloseLocal()
	f.client = nil

	f.await("leader consensus module leaves Leader", 20*time.Second, func() bool {
		o, ok := f.owner(leader)
		return ok && o.Role != int64(Leader)
	})
	stepDown := time.Now()
	f.await("leader service closes its log within 500ms", 500*time.Millisecond, func() bool {
		states, ok := f.statuses()
		p := states[leader].Progress
		return ok && p.Role != Leader && !p.ActiveLogJoined && !p.CaughtUp
	})
	t.Logf("service left Leader %v after the consensus module", time.Since(stepDown))
	f.assertLeaderLogEnds("step down", want)
	// No member's service acts as Leader while there is no quorum.
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		states, ok := f.statuses()
		if !ok {
			continue
		}
		for i, s := range states {
			if s.Progress.Role == Leader {
				t.Fatalf("member %d service is Leader without a quorum: %+v", i, s.Progress)
			}
		}
	}
	f.assertLeaderLogEnds("without quorum", want)

	for m := 0; m < 3; m++ {
		if m == leader {
			continue
		}
		sequence, member := f.command("RESUME", m, term), m
		f.await(fmt.Sprintf("follower %d resumed", m), 5*time.Second, func() bool {
			o, ok := f.owner(member)
			return ok && o.Sequence == int64(sequence) && o.Phase == "RESUMED"
		})
	}
	var settled [3]haStatus
	f.await("re-election joins every service", 30*time.Second, func() bool {
		states, ok := f.statuses()
		if !ok {
			return false
		}
		leaders := 0
		for i, s := range states {
			o, ok := f.owner(i)
			p := s.Progress
			if !ok || s.Phase != "DUTY" || s.Instance != f.initial[i].Instance || !p.CaughtUp || p.LeadershipTermID <= term ||
				o.Role != int64(p.Role) || o.Term != p.LeadershipTermID || p.LeadershipTermID != states[0].Progress.LeadershipTermID ||
				p.AppliedLogPosition != states[0].Progress.AppliedLogPosition {
				return false
			}
			if p.Role == Leader {
				leaders++
			}
		}
		settled = states
		return leaders == 1
	})
	t.Logf("re-elected term=%d applied=%d", settled[0].Progress.LeadershipTermID, settled[0].Progress.AppliedLogPosition)
	// Re-election (including any LEADER_REPLAY) and the following steady state
	// never end a leader log again.
	f.assertLeaderLogEnds("re-election", want)
	time.Sleep(time.Second)
	f.assertLeaderLogEnds("steady state after re-election", want)
	f.stopAndReap(5 * time.Second)
}
