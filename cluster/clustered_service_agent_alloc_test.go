//go:build clockseam

package cluster

import (
	"runtime"
	"testing"

	"github.com/lirm/aeron-go/aeron/counters"
)

// mallocs counts heap allocations over n calls on one P after warm-up.
func mallocs(t *testing.T, n int, step func()) uint64 {
	t.Helper()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for i := 0; i < 1000; i++ {
		step()
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < n; i++ {
		step()
	}
	runtime.ReadMemStats(&after)
	return after.Mallocs - before.Mallocs
}

func allocHarness(t *testing.T) *terminationHarness {
	t.Helper()
	h := newTerminationHarness(t, true)
	commit, err := counters.NewReadableRegisteredCounter(h.agent.counters, terminationCommitRegistration, 0)
	if err != nil {
		t.Fatal(err)
	}
	h.agent.commitPosition = commit
	h.agent.isServiceActive = true
	return h
}

// The separate slow-clock service adapter still creates one callback per poll.
const baselineServicePollMallocs = 1

func TestDutyAllocatesNothingBeyondSlowServicePoll(t *testing.T) {
	for _, tc := range []struct {
		name string
		tick bool
		want uint64
	}{
		{"slow tick", true, baselineServicePollMallocs},
		{"no slow tick", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := allocHarness(t)
			seamNowMs = 1
			got := mallocs(t, 100000, func() {
				if tc.tick {
					seamNowMs++
				}
				if _, err := h.agent.doDuty(); err != nil {
					t.Fatal(err)
				}
			})
			if want := tc.want * 100000; got != want {
				t.Fatalf("doDuty mallocs = %d, want %d (slow service poll only)", got, want)
			}
			// The leader log check ran on every duty and never fired.
			if h.agent.role != Leader || h.image.closes != 0 {
				t.Fatalf("steady leader changed: role=%v closes=%d", h.agent.role, h.image.closes)
			}
		})
	}
}

func TestIdleCheckpointsAllocateNothingWhenNotStopping(t *testing.T) {
	h := allocHarness(t)
	idler := agentIdler{h.agent}
	cluster := h.agent.IdleStrategy()
	if got := mallocs(t, 100000, func() {
		seamNowMs++
		h.agent.Idle(0)
		cluster.Idle(0)
		idler.Idle(0)
	}); got != 0 {
		t.Fatalf("idle checkpoint mallocs = %d, want 0", got)
	}
}

func TestSlowTickAndLeaderLogChecksAllocateNothing(t *testing.T) {
	h := allocHarness(t)
	if got := mallocs(t, 100000, func() {
		seamNowMs++
		h.agent.checkForClockTick()
		h.agent.checkInterrupt()
		h.agent.checkCommitPosition()
		if h.agent.leaderLogEnded() {
			t.Fatal("steady leader log ended")
		}
	}); got != 0 {
		t.Fatalf("slow-tick and leader-log check mallocs = %d, want 0", got)
	}
}
