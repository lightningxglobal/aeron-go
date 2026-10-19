// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cluster

import (
	"errors"
	"fmt"
	syncatomic "sync/atomic"

	"github.com/lirm/aeron-go/aeron/counters"
)

// ErrStopRequested is returned by StartAndRun after RequestStop was observed.
var ErrStopRequested = errors.New("cluster: service agent stop requested")

// ErrAeronClosed is returned by StartAndRun when the service's Aeron client
// closed underneath it, for example because the media driver went away.
var ErrAeronClosed = errors.New("cluster: service agent Aeron client closed")

// ClusterTermination is returned by StartAndRun when the consensus module ended
// the service: a termination position was reached, the commit position counter
// was reclaimed, or the agent hit a fatal protocol or program failure (Err).
type ClusterTermination struct {
	// Expected is true only when the log position equals the termination
	// position the consensus module sent (a cluster-wide shutdown).
	Expected bool
	// Reclaimed is true when the commit position counter was reclaimed or
	// replaced, i.e. the consensus module is gone.
	Reclaimed           bool
	LogPosition         int64
	TerminationPosition int64
	// Err is the underlying failure for terminations raised by the agent itself.
	Err error
}

func (t *ClusterTermination) Error() string {
	switch {
	case t.Err != nil:
		return fmt.Sprintf("cluster: service agent terminated: %v", t.Err)
	case t.Reclaimed:
		return "cluster: service agent terminated: commit position counter reclaimed"
	default:
		return fmt.Sprintf("cluster: service agent terminated: expected=%t logPos=%d terminationPos=%d",
			t.Expected, t.LogPosition, t.TerminationPosition)
	}
}

func (t *ClusterTermination) Unwrap() error { return t.Err }

type terminationReason uint8

const (
	terminationStopRequested terminationReason = iota + 1
	terminationAeronClosed
	terminationReclaimed
	terminationPosition
	terminationFailure
)

// agentTermination is the private sentinel thrown from agent checkpoints and
// fatal sites, like Java's AgentTerminationException. Only StartAndRun and
// DoWork recover it; every other panic is re-raised unchanged.
type agentTermination struct {
	reason terminationReason
	err    error
}

func (reason terminationReason) String() string {
	switch reason {
	case terminationStopRequested:
		return "stop requested"
	case terminationAeronClosed:
		return "aeron closed"
	case terminationReclaimed:
		return "commit position reclaimed"
	case terminationPosition:
		return "termination position"
	case terminationFailure:
		return "failure"
	default:
		return fmt.Sprintf("reason(%d)", uint8(reason))
	}
}

// Error describes the sentinel should it ever escape StartAndRun or DoWork, so
// the panic message names the reason instead of printing a pointer.
func (t agentTermination) Error() string {
	if t.err == nil {
		return "cluster: service agent termination: " + t.reason.String()
	}
	return fmt.Sprintf("cluster: service agent termination: %s: %v", t.reason, t.err)
}

func throwTermination(reason terminationReason, err error) {
	panic(agentTermination{reason: reason, err: err})
}

func throwFailure(err error) {
	throwTermination(terminationFailure, err)
}

// FailService terminates the service agent with a fatal service failure:
// StartAndRun returns a *ClusterTermination whose Err is err (or err joined
// with the runtime loss visible at exit). It never returns. Call it only on the
// agent thread, from a ClusteredService callback or the ServiceDutyHook; the
// sentinel it raises is recovered only by StartAndRun and DoWork.
func FailService(err error) {
	throwFailure(err)
}

// stopFlag owns a whole cache line: it is written once by a foreign goroutine
// and read by the service duty thread.
type stopFlag struct {
	_         [64]byte
	requested syncatomic.Bool
	_         [60]byte
}

// serviceAeron is the agent-owned Aeron client lifetime.
type serviceAeron interface {
	IsClosed() bool
	Close() error
}

// RequestStop asks the agent to terminate at its next checkpoint. It is safe to
// call from any goroutine; StartAndRun then returns ErrStopRequested.
func (agent *ClusteredServiceAgent) RequestStop() {
	agent.stop.requested.Store(true)
}

// checkInterrupt is the idle checkpoint (Java doIdleWork and the Aeron check of
// checkForClockTick). It reads two flags and never allocates.
func (agent *ClusteredServiceAgent) checkInterrupt() {
	if agent.stop.requested.Load() {
		throwTermination(terminationStopRequested, nil)
	}
	if agent.aeronRuntime != nil && agent.aeronRuntime.IsClosed() {
		throwTermination(terminationAeronClosed, nil)
	}
}

// commitPositionReclaimed reports whether the counter found at startup is no
// longer the same allocated counter (state and registration id).
func (agent *ClusteredServiceAgent) commitPositionReclaimed() bool {
	commit := agent.commitPosition
	if commit == nil {
		return false
	}
	return commit.State() != counters.RecordAllocated ||
		commit.Reader.GetCounterRegistrationId(commit.CounterId) != commit.RegistrationId
}

// checkCommitPosition is the slow-tick reclamation check from the top-level duty.
func (agent *ClusteredServiceAgent) checkCommitPosition() {
	if agent.commitPositionReclaimed() {
		throwTermination(terminationReclaimed, nil)
	}
}

// agentIdler applies the agent checkpoint after the configured idle strategy
// for waits that do not drive the clock tick.
type agentIdler struct {
	agent *ClusteredServiceAgent
}

func (idler agentIdler) Idle(workCount int) {
	idler.agent.opts.IdleStrategy.Idle(workCount)
	idler.agent.checkInterrupt()
}

// finish converts the agent's exit into the returned error and runs the close
// actions for that exit exactly once. recovered is the value from recover().
func (agent *ClusteredServiceAgent) finish(err error, recovered any) error {
	reason := terminationFailure
	if recovered != nil {
		sentinel, ok := recovered.(agentTermination)
		if !ok {
			agent.onClose(terminationFailure)
			panic(recovered)
		}
		reason = sentinel.reason
		switch reason {
		case terminationStopRequested:
			err = ErrStopRequested
		case terminationAeronClosed:
			err = ErrAeronClosed
		case terminationReclaimed:
			err = &ClusterTermination{Reclaimed: true, LogPosition: agent.logPosition, TerminationPosition: NullPosition}
		case terminationPosition:
			err = sentinel.err
		default:
			err = agent.withRuntimeLoss(&ClusterTermination{LogPosition: agent.logPosition, TerminationPosition: NullPosition, Err: sentinel.err})
		}
	} else if err != nil {
		err = agent.withRuntimeLoss(err)
	}
	agent.onClose(reason)
	return err
}

// withRuntimeLoss classifies a failure that can race the loss of the cluster
// runtime (a duty hook transport or a consensus module offer failing before a
// checkpoint sees it) by what is visible when the agent exits.
func (agent *ClusteredServiceAgent) withRuntimeLoss(err error) error {
	if agent.aeronRuntime != nil && agent.aeronRuntime.IsClosed() {
		return errors.Join(ErrAeronClosed, err)
	}
	if agent.commitPositionReclaimed() {
		return errors.Join(&ClusterTermination{Reclaimed: true, LogPosition: agent.logPosition, TerminationPosition: NullPosition}, err)
	}
	return err
}

// onClose follows Java ClusteredServiceAgent.onClose: an Aeron abort only marks
// the mark file and releases the client; every other exit also calls
// OnTerminate (at most once) and releases the log and client sessions.
func (agent *ClusteredServiceAgent) onClose(reason terminationReason) {
	if reason != terminationAeronClosed {
		if agent.isServiceActive {
			agent.isServiceActive = false
			agent.notifyTerminate()
		}
		agent.disconnectClientSessions()
		if agent.logAdapter != nil && agent.logAdapter.image != nil {
			agent.withdrawActiveLog(false)
			if err := agent.logAdapter.Close(); err != nil {
				logger.Errorf("error closing log image: %v", err)
			}
		}
	}
	if agent.markFile != nil {
		agent.markFile.UpdateActivityTimestamp(NullValue)
	}
	if agent.aeronRuntime != nil && !agent.aeronReleased {
		agent.aeronReleased = true
		if err := agent.aeronRuntime.Close(); err != nil {
			logger.Errorf("error closing service Aeron client: %v", err)
		}
	}
}

// notifyTerminate calls OnTerminate once. A checkpoint reached from inside the
// callback is ignored because the agent is already terminating.
func (agent *ClusteredServiceAgent) notifyTerminate() {
	defer func() {
		if recovered := recover(); recovered != nil {
			if _, ok := recovered.(agentTermination); !ok {
				panic(recovered)
			}
		}
	}()
	agent.service.OnTerminate(agent)
}
