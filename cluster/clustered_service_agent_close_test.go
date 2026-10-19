package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/cluster/codecs"
)

func newCloseSessionAgent(t *testing.T, results ...int64) (*ClusteredServiceAgent, *containerClientSession, *int) {
	t.Helper()
	attempts := 0
	proxy := newConsensusModuleProxy(&Options{RangeChecking: true}, nil)
	proxy.closeOffer = func(buffer *atomic.Buffer, offset, length int32) int64 {
		attempts++
		if attempts > 3 {
			panic("close exceeded three offers")
		}
		want := []byte{8, 0, 30, 0, 111, 0, 8, 0, 42, 0, 0, 0, 0, 0, 0, 0}
		got := buffer.GetBytesArray(offset, length)
		if !bytes.Equal(got, want) {
			panic(fmt.Sprintf("close packet = %x, want %x", got, want))
		}
		index := attempts - 1
		if index >= len(results) {
			index = len(results) - 1
		}
		return results[index]
	}
	proxy.idleStrategy = closeMustNotIdle{}
	agent := &ClusteredServiceAgent{
		proxy:    proxy,
		sessions: make(map[int64]ClientSession),
		clientSessionTestOps: &clientSessionTestOps{
			addPublication: func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
				return &aeron.Publication{}, nil
			},
			closePublication: func(*aeron.Publication) error { return nil },
		},
	}
	session := &containerClientSession{id: 42, agent: agent}
	agent.sessions[42] = session
	return agent, session, &attempts
}

func TestCloseClientSessionSucceedsAndMarksClosing(t *testing.T) {
	for _, results := range [][]int64{{1}, {aeron.BackPressured, 1}, {aeron.BackPressured, aeron.AdminAction, 1}} {
		t.Run(fmt.Sprint(results), func(t *testing.T) {
			agent, session, attempts := newCloseSessionAgent(t, results...)
			var cluster Cluster = agent
			if session.IsClosing() {
				t.Fatal("new session is closing")
			}
			closed, err := cluster.CloseClientSession(42)
			if !closed || err != nil || !session.IsClosing() || *attempts != len(results) {
				t.Fatalf("close = (%v, %v), closing = %v, offers = %d; want success and %d offers", closed, err, session.IsClosing(), *attempts, len(results))
			}
			if agent.sessions[42] != session {
				t.Fatal("close request removed session before log close event")
			}
		})
	}
}

func TestCloseClientSessionReturnsTrueWhenAlreadyClosing(t *testing.T) {
	agent, session, attempts := newCloseSessionAgent(t, 1)
	if closed, err := agent.CloseClientSession(42); !closed || err != nil {
		t.Fatalf("first close = (%v, %v)", closed, err)
	}
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || !session.IsClosing() || *attempts != 1 {
		t.Fatalf("second close = (%v, %v), closing = %v, offers = %d; want success without another offer", closed, err, session.IsClosing(), *attempts)
	}
}

func TestCloseClientSessionReturnsFalseAfterThreeBackpressuredOffers(t *testing.T) {
	for _, result := range []int64{aeron.BackPressured, aeron.AdminAction} {
		t.Run(fmt.Sprint(result), func(t *testing.T) {
			agent, session, attempts := newCloseSessionAgent(t, result)
			closed, err := agent.CloseClientSession(42)
			if closed || err != nil || session.IsClosing() || *attempts != 3 {
				t.Fatalf("close = (%v, %v), closing = %v, offers = %d; want false, nil and three offers", closed, err, session.IsClosing(), *attempts)
			}
		})
	}
}

func TestCloseClientSessionDoesNotBlockOnPersistentBackpressure(t *testing.T) {
	agent, session, attempts := newCloseSessionAgent(t, aeron.BackPressured)
	done := make(chan error, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				done <- fmt.Errorf("close panicked: %v", p)
			}
		}()
		closed, err := agent.CloseClientSession(42)
		if closed || err != nil {
			done <- fmt.Errorf("close = (%v, %v), want false, nil", closed, err)
			return
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		if *attempts != 3 || session.IsClosing() {
			t.Fatalf("offers = %d, closing = %v; want three offers and open session", *attempts, session.IsClosing())
		}
	case <-time.After(time.Second):
		t.Fatal("close blocked service callback")
	}
}

func TestCloseClientSessionReturnsUnknownSessionError(t *testing.T) {
	agent, _, attempts := newCloseSessionAgent(t, 1)
	closed, err := agent.CloseClientSession(7)
	if closed || !errors.Is(err, ErrUnknownClientSession) || *attempts != 0 {
		t.Fatalf("unknown close = (%v, %v), offers = %d; want unknown-session error and no offer", closed, err, *attempts)
	}
}

func TestContainerClientSessionCloseUsesBoundedAgentClose(t *testing.T) {
	t.Run("backpressure", func(t *testing.T) {
		_, session, attempts := newCloseSessionAgent(t, aeron.BackPressured)
		var clientSession ClientSession = session
		clientSession.Close()
		if *attempts != 3 || clientSession.IsClosing() {
			t.Fatalf("offers = %d, closing = %v; want three offers and open session", *attempts, clientSession.IsClosing())
		}
	})
	t.Run("success is idempotent", func(t *testing.T) {
		_, session, attempts := newCloseSessionAgent(t, 1)
		session.Close()
		session.Close()
		if *attempts != 1 || !session.IsClosing() {
			t.Fatalf("offers = %d, closing = %v; want one offer and closing session", *attempts, session.IsClosing())
		}
	})
	t.Run("removed session", func(t *testing.T) {
		agent, session, attempts := newCloseSessionAgent(t, 1)
		delete(agent.sessions, 42)
		session.Close()
		if *attempts != 0 || session.IsClosing() {
			t.Fatalf("offers = %d, closing = %v; want no offer for removed session", *attempts, session.IsClosing())
		}
	})
}

func TestCloseClientSessionStopsAtPermanentOfferFailure(t *testing.T) {
	for _, result := range []int64{aeron.NotConnected, aeron.PublicationClosed, aeron.MaxPositionExceeded, -99} {
		t.Run(fmt.Sprint(result), func(t *testing.T) {
			agent, session, attempts := newCloseSessionAgent(t, aeron.BackPressured, result, 1)
			defer func() {
				p, ok := recover().(agentTermination)
				if !ok || p.reason != terminationFailure || p.err == nil || p.err.Error() != fmt.Sprintf("offer failed, result=%d", result) {
					t.Fatalf("panic = %v, want permanent offer termination for %d", p, result)
				}
				if *attempts != 2 || session.IsClosing() {
					t.Fatalf("offers = %d, closing = %v; want two offers and open session", *attempts, session.IsClosing())
				}
			}()
			agent.CloseClientSession(42)
		})
	}
}

type closeMustNotIdle struct{}

func (closeMustNotIdle) Idle(int) { panic("close must not idle") }

func TestCloseClientSessionCanRetryAfterLeaderLogJoin(t *testing.T) {
	agent, session, attempts := newCloseSessionAgent(t, 1)
	service := &closeLogJoinService{}
	agent.service = service
	agent.role = Leader
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || !session.IsClosing() || *attempts != 1 {
		t.Fatalf("initial close = (%v, %v), closing = %v, offers = %d", closed, err, session.IsClosing(), *attempts)
	}

	service.onRoleChange = func(role Role) {
		if role != Follower || !session.IsClosing() {
			t.Fatalf("follower join callback: role = %v, closing = %v; want flag preserved", role, session.IsClosing())
		}
	}
	agent.onActiveLogJoined(Follower, false)
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || !session.IsClosing() || *attempts != 1 {
		t.Fatalf("close after follower join = (%v, %v), closing = %v, offers = %d; want no resend", closed, err, session.IsClosing(), *attempts)
	}

	service.onRoleChange = func(role Role) {
		if role != Leader || session.IsClosing() {
			t.Fatalf("leader join callback: role = %v, closing = %v; want reset before callback", role, session.IsClosing())
		}
	}
	agent.onActiveLogJoined(Leader, false)
	if session.IsClosing() {
		t.Fatal("leader log join preserved closing flag")
	}
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || !session.IsClosing() || *attempts != 2 {
		t.Fatalf("close after leader join = (%v, %v), closing = %v, offers = %d; want successful resend", closed, err, session.IsClosing(), *attempts)
	}
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || *attempts != 2 {
		t.Fatalf("repeated close = (%v, %v), offers = %d; want same-log idempotence", closed, err, *attempts)
	}
}

func TestCloseClientSessionLeaderLogRejoinResetsAllLiveSessions(t *testing.T) {
	agent, first, attempts := newCloseSessionAgent(t, 1)
	agent.service = &closeLogJoinService{}
	agent.role = Leader
	if closed, err := agent.CloseClientSession(42); !closed || err != nil {
		t.Fatalf("initial close = (%v, %v)", closed, err)
	}
	restored := &containerClientSession{id: 7, agent: agent, isClosing: true}
	agent.addSessionFromSnapshot(restored)
	removed := &containerClientSession{id: 99, agent: agent, isClosing: true}
	agent.sessions[99] = removed
	agent.onSessionClose(1, 0, 99, 0, codecs.CloseReason.SERVICE_ACTION)
	if _, ok := agent.sessions[99]; ok {
		t.Fatal("sequenced close retained removed session")
	}

	agent.onActiveLogJoined(Leader, false)
	if first.IsClosing() || restored.IsClosing() {
		t.Fatalf("same-role leader rejoin: closing first = %v, restored = %v; want all live sessions reset", first.IsClosing(), restored.IsClosing())
	}
	if _, ok := agent.sessions[99]; ok || !removed.IsClosing() {
		t.Fatal("leader rejoin changed or resurrected removed session")
	}
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || !first.IsClosing() || *attempts != 2 {
		t.Fatalf("close after same-role rejoin = (%v, %v), closing = %v, offers = %d", closed, err, first.IsClosing(), *attempts)
	}
}

func TestCloseClientSessionRoleChangeWithoutLogJoinPreservesClosing(t *testing.T) {
	agent, session, attempts := newCloseSessionAgent(t, 1)
	agent.service = &closeLogJoinService{}
	if closed, err := agent.CloseClientSession(42); !closed || err != nil {
		t.Fatalf("initial close = (%v, %v)", closed, err)
	}
	agent.setRole(Follower)
	agent.setRole(Leader)
	if closed, err := agent.CloseClientSession(42); !closed || err != nil || !session.IsClosing() || *attempts != 1 {
		t.Fatalf("close after generic role changes = (%v, %v), closing = %v, offers = %d; want no reset", closed, err, session.IsClosing(), *attempts)
	}
}

type closeLogJoinService struct {
	snapshotSessionService
	onRoleChange func(Role)
}

func (s *closeLogJoinService) OnRoleChange(role Role) {
	if s.onRoleChange != nil {
		s.onRoleChange(role)
	}
}
