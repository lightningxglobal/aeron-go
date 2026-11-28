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
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/aeron/logging"
	"github.com/lirm/aeron-go/aeron/util"
	"github.com/lirm/aeron-go/archive"
	"github.com/lirm/aeron-go/cluster/codecs"
)

const NullValue = -1
const NullPosition = -1
const markFileUpdateIntervalMs = 1000

const (
	recordingPosCounterTypeId  = 100
	commitPosCounterTypeId     = 203
	recoveryStateCounterTypeId = 204
)

var logger = logging.MustGetLogger("cluster")

var (
	errSnapshotRecordingStopped = errors.New("snapshot recording stopped before reaching target position")
	errSnapshotRecordingTimeout = errors.New("snapshot recording timed out before reaching target position")
)

type snapshotArchive interface {
	StartReplay(int64, int64, int64, string, int32) (int64, error)
	AddSubscription(string, int32) (*aeron.Subscription, error)
	AddRecordedPublication(string, int32) (*aeron.Publication, error)
	PollForErrorResponse() (int, error)
	Close() error
}

type snapshotTestOps struct {
	archiveFactory         func(*archive.Options, *aeron.Context, *aeron.Aeron) (snapshotArchive, error)
	awaitImage             func(int32, *aeron.Subscription) aeron.Image
	replay                 func(aeron.Image) error
	closeSubscription      func(*aeron.Subscription) error
	awaitRecordingID       func(int32) (int64, error)
	awaitRecordingComplete func(snapshotArchive, int32, int64, *aeron.Publication) error
	write                  func(*aeron.Publication, int64, int64) error
	offer                  func([]byte) int64
	closePublication       func(*aeron.Publication) error
}

type clientSessionTestOps struct {
	addPublication   func(*aeron.Aeron, string, int32) (*aeron.Publication, error)
	closePublication func(*aeron.Publication) error
}

type ClusteredServiceAgent struct {
	aeronClient              *aeron.Aeron
	aeronRuntime             serviceAeron
	aeronReleased            bool
	aeronCtx                 *aeron.Context
	opts                     *Options
	proxy                    *consensusModuleProxy
	counters                 *counters.Reader
	serviceAdapter           *serviceAdapter
	logAdapter               *boundedLogAdapter
	markFile                 *ClusterMarkFile
	activeLogEvent           *activeLogEvent
	cachedTimeMs             int64
	markFileUpdateDeadlineMs int64
	logPosition              int64
	clusterTime              int64
	timeUnit                 codecs.ClusterTimeUnitEnum
	memberId                 int32
	nextAckId                int64
	leadershipTermId         int64
	activeLogSessionId       int32
	terminationPosition      int64
	isServiceActive          bool
	recoveryComplete         bool
	activeLogJoined          bool
	role                     Role
	logEos                   interface{ EndOfStreamPosition() int64 }
	service                  ClusteredService
	sessions                 map[int64]ClientSession
	newSnapshotSession       func(int64, int32, string, []byte, *ClusteredServiceAgent) (*containerClientSession, error)
	commitPosition           *counters.ReadableCounter
	polled                   polledLimit
	sessionMsgHdrBuffer      *atomic.Buffer
	snapshotTestOps          *snapshotTestOps
	activeLogTestOps         *activeLogTestOps
	clientSessionTestOps     *clientSessionTestOps
	stop                     stopFlag
}

// ServiceConstructionCleanupError retains a client whose failed constructor
// could not finish cleanup. Retrieve it with errors.As and call Close explicitly
// after the conductor can stop. Unconfirmed child releases remain quarantined.
type ServiceConstructionCleanupError struct {
	cause  error
	client *aeron.Aeron
}

func (err *ServiceConstructionCleanupError) Error() string { return err.cause.Error() }
func (err *ServiceConstructionCleanupError) Unwrap() error { return err.cause }

// Close retries cleanup of the exact client retained by the failed constructor.
// It is safe to call concurrently and after an earlier successful retry.
func (err *ServiceConstructionCleanupError) Close() error { return err.client.Close() }

func closeServiceConstructionResource(closeResource func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			if cause, ok := value.(error); ok {
				err = fmt.Errorf("service construction cleanup panicked: %w", cause)
			} else {
				err = fmt.Errorf("service construction cleanup panicked: %v", value)
			}
		}
	}()
	return closeResource()
}

// serviceConstructionSteps isolates the constructor's exact resource operations.
// Production uses realServiceConstructionSteps; tests wrap individual boundaries.
type serviceConstructionSteps struct {
	connect         func(*aeron.Context) (*aeron.Aeron, error)
	addPublication  func(*aeron.Aeron, string, int32) (*aeron.Publication, error)
	addSubscription func(*aeron.Aeron, string, int32) (*aeron.Subscription, error)
	counterReader   func(*aeron.Aeron) *counters.Reader
	newMarkFile     func(string) (*ClusterMarkFile, error)
	closeAeron      func(*aeron.Aeron) error
	closeMarkFile   func(*ClusterMarkFile) error
	signalReady     func(*ClusterMarkFile)
}

var realServiceConstructionSteps = serviceConstructionSteps{
	connect:         aeron.Connect,
	addPublication:  (*aeron.Aeron).AddPublication,
	addSubscription: (*aeron.Aeron).AddSubscription,
	counterReader:   (*aeron.Aeron).CounterReader,
	newMarkFile:     NewClusterMarkFile,
	closeAeron:      (*aeron.Aeron).Close,
	closeMarkFile:   func(mark *ClusterMarkFile) error { return mark.file.Close() },
	signalReady:     (*ClusterMarkFile).SignalReady,
}

func NewClusteredServiceAgent(aeronCtx *aeron.Context, options *Options, service ClusteredService) (*ClusteredServiceAgent, error) {
	return newClusteredServiceAgent(realServiceConstructionSteps, aeronCtx, options, service)
}

func newClusteredServiceAgent(
	steps serviceConstructionSteps,
	aeronCtx *aeron.Context,
	options *Options,
	service ClusteredService,
) (agent *ClusteredServiceAgent, err error) {
	if !strings.HasPrefix(options.ArchiveOptions.RequestChannel, "aeron:ipc") {
		return nil, fmt.Errorf("archive request channel must be IPC: %s", options.ArchiveOptions.RequestChannel)
	}
	if !strings.HasPrefix(options.ArchiveOptions.ResponseChannel, "aeron:ipc") {
		return nil, fmt.Errorf("archive response channel must be IPC: %s", options.ArchiveOptions.ResponseChannel)
	}
	if options.ServiceId < 0 || options.ServiceId > 127 {
		return nil, fmt.Errorf("serviceId is outside allowed range (0-127): %d", options.ServiceId)
	}

	logging.SetLevel(options.Loglevel, "cluster")

	aeronClient, err := steps.connect(aeronCtx)
	if err != nil {
		return nil, err
	}
	var cmf *ClusterMarkFile
	transferred := false
	defer func() {
		if transferred {
			return
		}
		value := recover()
		var markErr error
		if cmf != nil {
			markErr = closeServiceConstructionResource(func() error { return steps.closeMarkFile(cmf) })
		}
		clientErr := closeServiceConstructionResource(func() error { return steps.closeAeron(aeronClient) })
		cleanupErr := errors.Join(markErr, clientErr)
		if value != nil {
			if cleanupErr != nil {
				// Diagnostics must never replace the original construction panic.
				func() {
					defer func() { _ = recover() }()
					logger.Errorf("service construction cleanup failed: %v", cleanupErr)
				}()
			}
			panic(value)
		}
		if clientErr != nil {
			err = &ServiceConstructionCleanupError{cause: errors.Join(err, cleanupErr), client: aeronClient}
		} else if markErr != nil {
			err = errors.Join(err, markErr)
		}
	}()

	pub, err := steps.addPublication(aeronClient, options.ControlChannel, options.ConsensusModuleStreamId)
	if err != nil {
		return nil, err
	}
	proxy := newConsensusModuleProxy(options, pub)

	sub, err := steps.addSubscription(aeronClient, options.ControlChannel, options.ServiceStreamId)
	if err != nil {
		return nil, err
	}
	serviceAdapter := &serviceAdapter{
		marshaller:   codecs.NewSbeGoMarshaller(),
		subscription: sub,
	}
	logAdapter := &boundedLogAdapter{
		marshaller: codecs.NewSbeGoMarshaller(),
		options:    options,
	}

	countersReader := steps.counterReader(aeronClient)

	cmf, err = steps.newMarkFile(options.ClusterDir + "/cluster-mark-service-" + strconv.Itoa(int(options.ServiceId)) + ".dat")
	if err != nil {
		return nil, err
	}

	agent = &ClusteredServiceAgent{
		aeronClient:         aeronClient,
		aeronRuntime:        aeronClient,
		opts:                options,
		serviceAdapter:      serviceAdapter,
		logAdapter:          logAdapter,
		aeronCtx:            aeronCtx,
		proxy:               proxy,
		counters:            countersReader,
		markFile:            cmf,
		role:                Follower,
		leadershipTermId:    NullValue,
		activeLogSessionId:  int32(NullValue),
		service:             service,
		logPosition:         NullPosition,
		terminationPosition: NullPosition,
		sessions:            map[int64]ClientSession{},
		sessionMsgHdrBuffer: codecs.MakeClusterMessageBuffer(SessionMessageHeaderTemplateId, SessionMessageHdrBlockLength),
	}
	serviceAdapter.agent = agent
	logAdapter.agent = agent
	proxy.idleStrategy = agent

	cmf.flyweight.ArchiveStreamId.Set(options.ArchiveOptions.RequestStream)
	cmf.flyweight.ServiceStreamId.Set(options.ServiceStreamId)
	cmf.flyweight.ConsensusModuleStreamId.Set(options.ConsensusModuleStreamId)
	cmf.flyweight.IngressStreamId.Set(-1)
	cmf.flyweight.MemberId.Set(-1)
	cmf.flyweight.ServiceId.Set(options.ServiceId)
	cmf.flyweight.ClusterId.Set(options.ClusterId)

	cmf.UpdateActivityTimestamp(time.Now().UnixMilli())
	steps.signalReady(cmf)

	transferred = true
	return agent, nil
}

// StartAndRun runs the agent on the calling goroutine until it terminates. It
// returns ErrStopRequested after RequestStop, ErrAeronClosed when the Aeron
// client closed, *ClusterTermination when the cluster ended the service, or the
// error that stopped it.
func (agent *ClusteredServiceAgent) StartAndRun() (err error) {
	defer func() { err = agent.finish(err, recover()) }()
	if err := agent.OnStart(); err != nil {
		return err
	}
	for agent.isServiceActive {
		workCount, err := agent.doDuty()
		if err != nil {
			return err
		}
		agent.opts.IdleStrategy.Idle(workCount)
	}
	return nil
}

func (agent *ClusteredServiceAgent) doDuty() (int, error) {
	workCount, err := agent.doWork()
	if err != nil {
		return workCount, err
	}
	return agent.afterDuty(workCount)
}

func (agent *ClusteredServiceAgent) afterDuty(workCount int) (int, error) {
	if agent.opts.ServiceDutyHook == nil {
		return workCount, nil
	}
	hookWork, err := agent.opts.ServiceDutyHook()
	if err != nil {
		return workCount, err
	}
	if hookWork < 0 {
		return workCount, fmt.Errorf("service duty hook returned negative work count: %d", hookWork)
	}
	workCount += hookWork
	return workCount, nil
}

func (agent *ClusteredServiceAgent) OnStart() error {
	if err := agent.awaitCommitPositionCounter(); err != nil {
		return err
	}
	return agent.recoverState()
}

func (agent *ClusteredServiceAgent) awaitCommitPositionCounter() error {
	for {
		id := agent.counters.FindCounter(commitPosCounterTypeId, func(keyBuffer *atomic.Buffer) bool {
			return keyBuffer.GetInt32(0) == agent.opts.ClusterId
		})
		// The driver publishes RECORD_ALLOCATED before it sets the registration
		// id; an id of 0 is not ready yet. Capturing it would make the first
		// slow tick see a different id and report the counter reclaimed.
		if registrationID := agent.counters.GetCounterRegistrationId(id); id != counters.NullCounterId && registrationID != 0 {
			commitPos, err := counters.NewReadableRegisteredCounter(agent.counters, registrationID, id)
			if err != nil {
				return err
			}
			logger.Debugf("found commit position counter - id=%d value=%d", id, commitPos.Get())
			agent.commitPosition = commitPos
			return nil
		}
		agent.Idle(0)
	}
}

func (agent *ClusteredServiceAgent) recoverState() error {
	counterId, leadershipTermId := agent.awaitRecoveryCounter()
	logger.Debugf("found recovery counter - id=%d leadershipTermId=%d logPos=%d clusterTime=%d",
		counterId, leadershipTermId, agent.logPosition, agent.clusterTime)
	agent.sessionMsgHdrBuffer.PutInt64(SBEHeaderLength, leadershipTermId)
	agent.isServiceActive = true

	if leadershipTermId == -1 {
		agent.service.OnStart(agent, nil)
	} else {
		serviceCount, err := agent.counters.GetKeyPartInt32(counterId, 28)
		if err != nil {
			return err
		}
		if serviceCount < 1 {
			return fmt.Errorf("invalid service count: %d", serviceCount)
		}
		snapshotRecId, err := agent.counters.GetKeyPartInt64(counterId, 32+(agent.opts.ServiceId*util.SizeOfInt64))
		if err != nil {
			return err
		}
		if err := agent.loadSnapshot(snapshotRecId); err != nil {
			return err
		}
	}

	agent.proxy.serviceAckRequest(
		agent.logPosition,
		agent.clusterTime,
		agent.getAndIncrementNextAckId(),
		agent.aeronClient.ClientID(),
		agent.opts.ServiceId,
	)
	agent.completeRecovery(leadershipTermId)
	return nil
}

func (agent *ClusteredServiceAgent) awaitRecoveryCounter() (int32, int64) {
	for {
		var leadershipTermId int64
		id := agent.counters.FindCounter(recoveryStateCounterTypeId, func(keyBuffer *atomic.Buffer) bool {
			if keyBuffer.GetInt32(24) == agent.opts.ClusterId {
				leadershipTermId = keyBuffer.GetInt64(0)
				agent.logPosition = keyBuffer.GetInt64(8)
				agent.clusterTime = keyBuffer.GetInt64(16)
				return true
			}
			return false
		})
		if id != counters.NullCounterId {
			return id, leadershipTermId
		}
		agent.Idle(0)
	}
}

func (agent *ClusteredServiceAgent) openSnapshotArchive() (snapshotArchive, error) {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.archiveFactory != nil {
		return agent.snapshotTestOps.archiveFactory(agent.opts.ArchiveOptions, agent.aeronCtx, agent.aeronClient)
	}
	return archive.NewArchiveWithSharedAeron(agent.opts.ArchiveOptions, agent.aeronCtx, agent.aeronClient)
}

func (agent *ClusteredServiceAgent) loadSnapshot(recordingId int64) (err error) {
	arch, err := agent.openSnapshotArchive()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, arch.Close()) }()

	channel := agent.opts.ReplayChannel
	streamId := agent.opts.ReplayStreamId
	replaySessionId, err := arch.StartReplay(recordingId, 0, NullValue, channel, streamId)
	if err != nil {
		return err
	}
	subChannel, err := archive.AddSessionIdToChannel(channel, archive.ReplaySessionIdToSessionId(replaySessionId))
	if err != nil {
		return err
	}

	logger.Debugf("replaying snapshot - recId=%d sessionId=%d streamId=%d",
		recordingId, replaySessionId, streamId)
	subscription, err := arch.AddSubscription(subChannel, streamId)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, agent.closeReplaySubscription(subscription)) }()

	img := agent.snapshotImage(int32(replaySessionId), subscription)
	return agent.restoreSnapshot(img)
}

func (agent *ClusteredServiceAgent) snapshotImage(sessionID int32, subscription *aeron.Subscription) aeron.Image {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.awaitImage != nil {
		return agent.snapshotTestOps.awaitImage(sessionID, subscription)
	}
	return agent.awaitImage(sessionID, subscription)
}

func (agent *ClusteredServiceAgent) restoreSnapshot(image aeron.Image) error {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.replay != nil {
		return agent.snapshotTestOps.replay(image)
	}
	return agent.replaySnapshot(image)
}

func (agent *ClusteredServiceAgent) closeReplaySubscription(subscription *aeron.Subscription) error {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.closeSubscription != nil {
		return agent.snapshotTestOps.closeSubscription(subscription)
	}
	return subscription.Close()
}

func (agent *ClusteredServiceAgent) replaySnapshot(img aeron.Image) error {
	loader := newSnapshotLoader(agent, img)
	for !loader.isDone {
		agentIdler{agent}.Idle(loader.poll())
	}
	if loader.err != nil {
		return loader.err
	}
	if util.SemanticVersionMajor(uint32(agent.opts.AppVersion)) != util.SemanticVersionMajor(uint32(loader.appVersion)) {
		err := fmt.Errorf("incompatible app version: %v snapshot=%v",
			util.SemanticVersionToString(uint32(agent.opts.AppVersion)),
			util.SemanticVersionToString(uint32(loader.appVersion)))
		logger.Errorf("%v", err)
		throwFailure(err)
	}
	agent.timeUnit = loader.timeUnit
	agent.service.OnStart(agent, img)
	return nil
}

func (agent *ClusteredServiceAgent) addSessionFromSnapshot(session *containerClientSession) {
	agent.sessions[session.id] = session
}

func (agent *ClusteredServiceAgent) ForEachClientSession(visit func(ClientSession) bool) {
	if visit == nil {
		return
	}
	agent.forEachClientSession(visit)
}

func (agent *ClusteredServiceAgent) forEachClientSession(visit func(ClientSession) bool) {
	sessionIds := make([]int64, 0, len(agent.sessions))
	for sessionId := range agent.sessions {
		sessionIds = append(sessionIds, sessionId)
	}
	sort.Slice(sessionIds, func(i, j int) bool { return sessionIds[i] < sessionIds[j] })

	for _, sessionId := range sessionIds {
		session := agent.sessions[sessionId]
		if !visit(session) {
			return
		}
	}
}

func (agent *ClusteredServiceAgent) checkForClockTick() bool {
	nowMs := nowMs()
	if agent.cachedTimeMs != nowMs {
		agent.cachedTimeMs = nowMs
		if nowMs > agent.markFileUpdateDeadlineMs {
			agent.markFileUpdateDeadlineMs = nowMs + markFileUpdateIntervalMs
			agent.markFile.UpdateActivityTimestamp(nowMs)
		}
		return true
	}
	return false
}

func (agent *ClusteredServiceAgent) pollServiceAdapter() error {
	agent.serviceAdapter.poll()
	if err := agent.processPendingActiveLog(); err != nil {
		return err
	}
	if agent.terminationPosition != NullPosition && agent.logPosition >= agent.terminationPosition {
		if agent.logPosition > agent.terminationPosition {
			logger.Errorf("service terminate: logPos=%d > terminationPos=%d", agent.logPosition, agent.terminationPosition)
		}
		agent.terminate(agent.logPosition == agent.terminationPosition)
	}
	return nil
}

func (agent *ClusteredServiceAgent) processPendingActiveLog() error {
	if agent.activeLogEvent != nil && agent.logAdapter.image == nil {
		event := agent.activeLogEvent
		err := agent.joinActiveLog(event)
		if err != nil {
			return err
		}
		agent.activeLogEvent = nil
	}
	return nil
}

// terminate follows Java ClusteredServiceAgent.terminate: OnTerminate, a
// bounded best-effort ack, then the termination unwinds to the agent boundary.
func (agent *ClusteredServiceAgent) terminate(expected bool) {
	agent.withdrawActiveLog(true)
	agent.isServiceActive = false
	agent.notifyTerminate()
	agent.disconnectClientSessions()
	ackID := agent.getAndIncrementNextAckId()
	for attempts := terminationAckAttempts; !agent.proxy.tryServiceAckRequest(
		agent.logPosition,
		agent.clusterTime,
		ackID,
		NullValue,
		agent.opts.ServiceId,
	); {
		if attempts--; attempts == 0 {
			break
		}
		agent.opts.IdleStrategy.Idle(0)
	}
	termination := &ClusterTermination{
		Expected:            expected,
		LogPosition:         agent.logPosition,
		TerminationPosition: agent.terminationPosition,
	}
	agent.terminationPosition = NullPosition
	throwTermination(terminationPosition, termination)
}

const terminationAckAttempts = 5

// DoWork runs one duty cycle for an external runner. A termination is converted
// to its classified error and raised as the panic value, as DoWork has no error
// result; the close actions have already run.
func (agent *ClusteredServiceAgent) DoWork() (work int) {
	var err error
	defer func() {
		if recovered := recover(); recovered != nil {
			panic(agent.finish(nil, recovered))
		}
		if err != nil {
			panic(agent.finish(err, nil))
		}
	}()
	work, err = agent.doWork()
	return work
}

func (agent *ClusteredServiceAgent) doWork() (int, error) {
	work := 0

	if agent.checkForClockTick() {
		agent.checkInterrupt()
		agent.checkCommitPosition()
		if err := agent.pollServiceAdapter(); err != nil {
			return work, err
		}
	}

	if agent.logAdapter.image != nil {
		limit := agent.commitPosition.Get()
		before := polledLimit{valid: true, limit: limit, sessionID: agent.activeLogSessionId, termID: agent.leadershipTermId}
		polled := agent.logAdapter.poll(limit)
		agent.polled = before
		work += polled
		if polled == 0 && (agent.logAdapter.isDone() || agent.leaderLogEnded()) {
			agent.closeLog()
		}
	} else {
		agent.polled = polledLimit{}
	}

	return work, nil
}

// leaderLogEnded deliberately deviates from Java. A leader's service reads the
// log through a spy capped at the commit position; once the consensus module
// closes its log publication (stepping down), the driver keeps the publication
// draining until every spy reaches the producer position, which a commit-capped
// spy never does when there is an uncommitted tail. The end-of-stream position
// set in the image metadata is the signal instead: after reading everything
// committed, the log is closed and the agent becomes a follower. Only the
// consensus module's own log publication ending sets that position, and replay
// joins use the follower role, so this cannot fire in steady state or replay.
func (agent *ClusteredServiceAgent) leaderLogEnded() bool {
	if agent.role != Leader || agent.logEos == nil {
		return false
	}
	if agent.logEos.EndOfStreamPosition() == math.MaxInt64 ||
		agent.logAdapter.image.Position() < agent.commitPosition.Get() {
		return false
	}
	if agent.activeLogTestOps != nil && agent.activeLogTestOps.leaderLogEnded != nil {
		agent.activeLogTestOps.leaderLogEnded()
	}
	return true
}

func (agent *ClusteredServiceAgent) onJoinLog(
	logPosition int64,
	maxLogPosition int64,
	memberId int32,
	logSessionId int32,
	logStreamId int32,
	isStartup bool,
	role Role,
	logChannel string,
) {
	logger.Debugf("onJoinLog - logPos=%d isStartup=%v role=%v logChannel=%s", logPosition, isStartup, role, logChannel)
	agent.logAdapter.maxLogPosition = logPosition
	event := &activeLogEvent{
		logPosition:    logPosition,
		maxLogPosition: maxLogPosition,
		memberId:       memberId,
		logSessionId:   logSessionId,
		logStreamId:    logStreamId,
		isStartup:      isStartup,
		role:           role,
		logChannel:     logChannel,
	}
	agent.beginActiveLogJoin()
	agent.activeLogEvent = event
}

type activeLogEvent struct {
	logPosition    int64
	maxLogPosition int64
	memberId       int32
	logSessionId   int32
	logStreamId    int32
	isStartup      bool
	role           Role
	logChannel     string
}

type activeLogTestOps struct {
	addSubscription   func(string, int32) (*aeron.Subscription, error)
	awaitImage        func(int32, *aeron.Subscription) aeron.Image
	closeSubscription func(*aeron.Subscription) error
	// leaderLogEnded observes each leaderLogEnded closure (tests only).
	leaderLogEnded func()
}

func (agent *ClusteredServiceAgent) joinActiveLog(event *activeLogEvent) (err error) {
	var logSub *aeron.Subscription
	if agent.activeLogTestOps != nil && agent.activeLogTestOps.addSubscription != nil {
		logSub, err = agent.activeLogTestOps.addSubscription(event.logChannel, event.logStreamId)
	} else {
		logSub, err = agent.aeronClient.AddSubscription(event.logChannel, event.logStreamId)
	}
	if err != nil {
		return err
	}
	joined := false
	defer func() {
		if !joined {
			var closeErr error
			if agent.activeLogTestOps != nil && agent.activeLogTestOps.closeSubscription != nil {
				closeErr = agent.activeLogTestOps.closeSubscription(logSub)
			} else {
				closeErr = logSub.Close()
			}
			err = errors.Join(err, closeErr)
		}
	}()
	var img aeron.Image
	if agent.activeLogTestOps != nil && agent.activeLogTestOps.awaitImage != nil {
		img = agent.activeLogTestOps.awaitImage(event.logSessionId, logSub)
	} else {
		img = agent.awaitImage(event.logSessionId, logSub)
	}
	if err = validateActiveLogJoin(img, event, agent.logPosition); err != nil {
		return err
	}
	agent.logAdapter.image = img
	agent.logEos, _ = img.(interface{ EndOfStreamPosition() int64 })
	agent.logAdapter.maxLogPosition = event.maxLogPosition

	agent.proxy.serviceAckRequest(
		event.logPosition,
		agent.clusterTime,
		agent.getAndIncrementNextAckId(),
		NullValue,
		agent.opts.ServiceId,
	)

	agent.memberId = event.memberId
	agent.markFile.flyweight.MemberId.Set(agent.memberId)

	if err = agent.onActiveLogJoined(event.role, event.isStartup); err != nil {
		return err
	}
	agent.completeActiveLogJoin(event.logSessionId)
	joined = true
	return nil
}

func validateActiveLogJoin(img aeron.Image, event *activeLogEvent, expectedPosition int64) error {
	if img == nil || event == nil {
		return fmt.Errorf("joinActiveLog - image and event required")
	}
	joinPosition, ok := imageJoinPosition(img)
	if !ok {
		return fmt.Errorf("joinActiveLog - image join position unavailable")
	}
	if joinPosition != expectedPosition {
		return fmt.Errorf("joinActiveLog - image.joinPosition=%v expected=%v", joinPosition, expectedPosition)
	}
	if event.logPosition != expectedPosition {
		return fmt.Errorf("joinActiveLog - event.logPos=%v expected=%v", event.logPosition, expectedPosition)
	}
	return nil
}

func imageJoinPosition(img aeron.Image) (int64, bool) {
	joined, ok := img.(interface{ JoinPosition() int64 })
	if !ok {
		return NullPosition, false
	}
	return joined.JoinPosition(), true
}

func (agent *ClusteredServiceAgent) onActiveLogJoined(role Role, isStartup bool) error {
	if role == Leader {
		for _, session := range agent.sessions {
			container := session.(*containerClientSession)
			if !isStartup {
				if err := container.connect(agent.aeronClient); err != nil {
					return err
				}
			}
			container.isClosing = false
		}
	} else {
		agent.disconnectClientSessions()
	}
	agent.setRole(role)
	return nil
}

func (agent *ClusteredServiceAgent) closeLog() {
	agent.withdrawActiveLog(false)
	imageLogPos := agent.logAdapter.image.Position()
	if imageLogPos > agent.logPosition {
		agent.logPosition = imageLogPos
	}
	if err := agent.logAdapter.Close(); err != nil {
		logger.Errorf("error closing log image: %v", err)
	}
	agent.logEos = nil
	agent.setRole(Follower)
}

func (agent *ClusteredServiceAgent) setRole(newRole Role) {
	if newRole != agent.role {
		if agent.role == Leader && newRole != Leader {
			agent.disconnectClientSessions()
		}
		agent.role = newRole
		agent.service.OnRoleChange(newRole)
	}
}

func (agent *ClusteredServiceAgent) awaitImage(
	sessionId int32,
	subscription *aeron.Subscription,
) aeron.Image {
	for {
		if img := subscription.ImageBySessionID(sessionId); img != nil {
			return img
		}
		agentIdler{agent}.Idle(0)
	}
}

func (agent *ClusteredServiceAgent) onSessionOpen(
	leadershipTermId int64,
	logPosition int64,
	clusterSessionId int64,
	timestamp int64,
	responseStreamId int32,
	responseChannel string,
	encodedPrincipal []byte,
) error {
	agent.logPosition = logPosition
	agent.clusterTime = timestamp
	if _, ok := agent.sessions[clusterSessionId]; ok {
		return fmt.Errorf("clashing open session - id=%d leaderTermId=%d logPos=%d",
			clusterSessionId, leadershipTermId, logPosition)
	} else {
		session, err := newContainerClientSession(
			clusterSessionId,
			responseStreamId,
			responseChannel,
			encodedPrincipal,
			agent,
		)
		if err != nil {
			return err
		}
		if agent.role == Leader {
			if err := session.connect(agent.aeronClient); err != nil {
				return err
			}
		}

		agent.sessions[session.id] = session
		agent.service.OnSessionOpen(session, timestamp)
	}
	return nil
}

func (agent *ClusteredServiceAgent) onSessionClose(
	leadershipTermId int64,
	logPosition int64,
	clusterSessionId int64,
	timestamp int64,
	closeReason codecs.CloseReasonEnum,
) {
	agent.logPosition = logPosition
	agent.clusterTime = timestamp

	if session, ok := agent.sessions[clusterSessionId]; ok {
		delete(agent.sessions, clusterSessionId)
		session.(*containerClientSession).disconnect()
		agent.service.OnSessionClose(session, timestamp, closeReason)
	} else {
		logger.Errorf("onSessionClose: unknown session - id=%d leaderTermId=%d logPos=%d reason=%v",
			clusterSessionId, leadershipTermId, logPosition, closeReason)
	}
}

func (agent *ClusteredServiceAgent) onSessionMessage(
	logPosition int64,
	clusterSessionId int64,
	timestamp int64,
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	header *logbuffer.Header,
) {
	agent.logPosition = logPosition
	agent.clusterTime = timestamp
	clientSession := agent.sessions[clusterSessionId]
	agent.service.OnSessionMessage(clientSession, timestamp, buffer, offset, length, header)
}

func (agent *ClusteredServiceAgent) onNewLeadershipTermEvent(
	leadershipTermId int64,
	logPosition int64,
	timestamp int64,
	termBaseLogPosition int64,
	leaderMemberId int32,
	logSessionId int32,
	timeUnit codecs.ClusterTimeUnitEnum,
	appVersion int32,
) {
	if util.SemanticVersionMajor(uint32(agent.opts.AppVersion)) != util.SemanticVersionMajor(uint32(appVersion)) {
		err := fmt.Errorf("incompatible app version: %v log=%v",
			util.SemanticVersionToString(uint32(agent.opts.AppVersion)),
			util.SemanticVersionToString(uint32(appVersion)))
		logger.Errorf("%v", err)
		throwFailure(err)
	}
	agent.sessionMsgHdrBuffer.PutInt64(SBEHeaderLength, leadershipTermId)
	agent.recordLeadershipTerm(leadershipTermId)
	agent.logPosition = logPosition
	agent.clusterTime = timestamp
	agent.timeUnit = timeUnit

	agent.service.OnNewLeadershipTermEvent(
		leadershipTermId,
		logPosition,
		timestamp,
		termBaseLogPosition,
		leaderMemberId,
		logSessionId,
		timeUnit,
		appVersion)
}

func (agent *ClusteredServiceAgent) onServiceAction(
	leadershipTermId int64,
	logPos int64,
	timestamp int64,
	action codecs.ClusterActionEnum,
) {
	agent.logPosition = logPos
	agent.clusterTime = timestamp
	if action == codecs.ClusterAction.SNAPSHOT {
		recordingId, err := agent.takeSnapshot(logPos, leadershipTermId)
		if err != nil {
			logger.Errorf("take snapshot failed: ", err)
		} else {
			agent.proxy.serviceAckRequest(logPos, timestamp, agent.getAndIncrementNextAckId(), recordingId, agent.opts.ServiceId)
		}
	}
}

func (agent *ClusteredServiceAgent) onTimerEvent(
	logPosition int64,
	correlationId int64,
	timestamp int64,
) {
	agent.logPosition = logPosition
	agent.clusterTime = timestamp
	agent.service.OnTimerEvent(correlationId, timestamp)
}

func (agent *ClusteredServiceAgent) onMembershipChange(
	logPos int64,
	timestamp int64,
	changeType codecs.ChangeTypeEnum,
	memberId int32,
) {
	agent.logPosition = logPos
	agent.clusterTime = timestamp
	if memberId == agent.memberId && changeType == codecs.ChangeType.QUIT {
		agent.terminate(true)
	}
}

func (agent *ClusteredServiceAgent) takeSnapshot(logPos int64, leadershipTermId int64) (recordingId int64, err error) {
	arch, err := agent.openSnapshotArchive()
	if err != nil {
		return NullValue, err
	}
	defer func() { err = errors.Join(err, arch.Close()) }()

	pub, err := arch.AddRecordedPublication(agent.opts.SnapshotChannel, agent.opts.SnapshotStreamId)
	if err != nil {
		return NullValue, err
	}
	defer func() { err = errors.Join(err, agent.closeRecordedPublication(pub)) }()

	recordingId, err = agent.snapshotRecordingID(pub.SessionID())
	if err != nil {
		return 0, err
	}
	if err = agent.writeSnapshot(pub, logPos, leadershipTermId); err != nil {
		return 0, err
	}
	if err = agent.awaitSnapshotRecordingComplete(arch, pub.SessionID(), recordingId, pub); err != nil {
		return 0, err
	}
	return recordingId, nil
}

func (agent *ClusteredServiceAgent) awaitSnapshotRecordingComplete(
	arch snapshotArchive,
	sessionID int32,
	recordingID int64,
	publication *aeron.Publication,
) error {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.awaitRecordingComplete != nil {
		return agent.snapshotTestOps.awaitRecordingComplete(arch, sessionID, recordingID, publication)
	}
	return agent.awaitSnapshotRecordingPosition(arch, sessionID, recordingID, publication.Position())
}

func (agent *ClusteredServiceAgent) awaitSnapshotRecordingPosition(
	arch snapshotArchive,
	sessionID int32,
	recordingID int64,
	targetPosition int64,
) error {
	counterID := archive.FindCounterIdBySession(agent.counters, sessionID)
	if counterID == NullValue || archive.GetRecordingId(agent.counters, counterID) != recordingID {
		return fmt.Errorf("snapshot recording counter unavailable for recordingId=%d sessionId=%d", recordingID, sessionID)
	}
	start := time.Now()
	for time.Since(start) < agent.opts.Timeout {
		if agent.counters.GetCounterValue(counterID) >= targetPosition {
			return nil
		}
		if _, err := arch.PollForErrorResponse(); err != nil {
			return fmt.Errorf("snapshot recordingId=%d failed: %w", recordingID, err)
		}
		if !archive.IsRecordingActive(agent.counters, counterID, recordingID) {
			return fmt.Errorf(
				"%w: recordingId=%d targetPosition=%d",
				errSnapshotRecordingStopped,
				recordingID,
				targetPosition,
			)
		}
		agent.Idle(0)
	}
	return fmt.Errorf(
		"%w: recordingId=%d sessionId=%d targetPosition=%d",
		errSnapshotRecordingTimeout,
		recordingID,
		sessionID,
		targetPosition,
	)
}

func (agent *ClusteredServiceAgent) snapshotRecordingID(sessionID int32) (int64, error) {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.awaitRecordingID != nil {
		return agent.snapshotTestOps.awaitRecordingID(sessionID)
	}
	return agent.awaitRecordingId(sessionID)
}

func (agent *ClusteredServiceAgent) closeRecordedPublication(publication *aeron.Publication) error {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.closePublication != nil {
		return agent.snapshotTestOps.closePublication(publication)
	}
	return publication.Close()
}

func (agent *ClusteredServiceAgent) writeSnapshot(pub *aeron.Publication, logPos int64, leadershipTermId int64) error {
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.write != nil {
		return agent.snapshotTestOps.write(pub, logPos, leadershipTermId)
	}

	snapshotTaker := newSnapshotTaker(agent.opts, pub)
	snapshotTaker.idleStrategy = agentIdler{agent}
	if agent.snapshotTestOps != nil && agent.snapshotTestOps.offer != nil {
		snapshotTaker.offerFunc = agent.snapshotTestOps.offer
	}
	if err := snapshotTaker.markBegin(logPos, leadershipTermId, agent.timeUnit, agent.opts.AppVersion); err != nil {
		return err
	}
	var snapshotErr error
	agent.forEachClientSession(func(session ClientSession) bool {
		snapshotErr = snapshotTaker.snapshotSession(session)
		return snapshotErr == nil
	})
	if snapshotErr != nil {
		return snapshotErr
	}
	if err := snapshotTaker.markEnd(logPos, leadershipTermId, agent.timeUnit, agent.opts.AppVersion); err != nil {
		return err
	}
	agent.checkForClockTick()
	agent.service.OnTakeSnapshot(pub)

	return nil
}

func (agent *ClusteredServiceAgent) awaitRecordingId(sessionId int32) (int64, error) {
	start := time.Now()
	for time.Since(start) < agent.opts.Timeout {
		recId := int64(NullValue)
		counterId := agent.counters.FindCounter(recordingPosCounterTypeId, func(keyBuffer *atomic.Buffer) bool {
			if keyBuffer.GetInt32(8) == sessionId {
				recId = keyBuffer.GetInt64(0)
				return true
			}
			return false
		})
		if counterId != NullValue {
			return recId, nil
		}
		agent.Idle(0)
	}
	return NullValue, fmt.Errorf("timed out waiting for recordingId for sessionId=%d", sessionId)
}

func (agent *ClusteredServiceAgent) onServiceTerminationPosition(position int64) {
	agent.terminationPosition = position
}

func (agent *ClusteredServiceAgent) getAndIncrementNextAckId() int64 {
	ackId := agent.nextAckId
	agent.nextAckId++
	return ackId
}

func (agent *ClusteredServiceAgent) offerToSession(
	clusterSessionId int64,
	publication *aeron.Publication,
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	reservedValueSupplier term.ReservedValueSupplier,
) int64 {
	if agent.role != Leader {
		return ClientSessionMockedOffer
	}
	if publication == nil {
		return aeron.NotConnected
	}

	hdrBuf := agent.sessionMsgHdrBuffer
	hdrBuf.PutInt64(SBEHeaderLength+8, clusterSessionId)
	hdrBuf.PutInt64(SBEHeaderLength+16, agent.clusterTime)
	return publication.Offer2(hdrBuf, 0, hdrBuf.Capacity(), buffer, offset, length, reservedValueSupplier)
}

func (agent *ClusteredServiceAgent) addClientSessionPublication(
	aeronClient *aeron.Aeron,
	channel string,
	streamID int32,
) (*aeron.Publication, error) {
	if agent.clientSessionTestOps != nil && agent.clientSessionTestOps.addPublication != nil {
		return agent.clientSessionTestOps.addPublication(aeronClient, channel, streamID)
	}
	return aeronClient.AddPublication(channel, streamID)
}

func (agent *ClusteredServiceAgent) closeClientSessionPublication(publication *aeron.Publication) {
	var err error
	if agent.clientSessionTestOps != nil && agent.clientSessionTestOps.closePublication != nil {
		err = agent.clientSessionTestOps.closePublication(publication)
	} else {
		err = publication.Close()
	}
	if err != nil {
		logger.Errorf("error closing client session response publication: %v", err)
	}
}

func (agent *ClusteredServiceAgent) disconnectClientSessions() {
	for _, session := range agent.sessions {
		session.(*containerClientSession).disconnect()
	}
}

func (agent *ClusteredServiceAgent) getClientSession(id int64) (ClientSession, bool) {
	session, ok := agent.sessions[id]
	return session, ok
}

func (agent *ClusteredServiceAgent) CloseClientSession(id int64) (bool, error) {
	session, ok := agent.sessions[id]
	if !ok {
		return false, fmt.Errorf("%w: %d", ErrUnknownClientSession, id)
	}
	if session.IsClosing() {
		return true, nil
	}
	if agent.proxy.closeSessionRequest(id) {
		session.(*containerClientSession).isClosing = true
		return true, nil
	}
	return false, nil
}

// Idle is the agent's checked idler, also returned by IdleStrategy: it idles,
// keeps the mark file fresh, and terminates at a stop request or a closed
// Aeron client.
func (agent *ClusteredServiceAgent) Idle(workCount int) {
	agent.opts.IdleStrategy.Idle(workCount)
	if workCount <= 0 {
		agent.checkForClockTick()
	}
	agent.checkInterrupt()
}

// BEGIN CLUSTER IMPLEMENTATION

func (agent *ClusteredServiceAgent) LogPosition() int64 {
	return agent.logPosition
}

// ServiceProgress is a synchronous snapshot for the clustered service duty
// thread. It must not be read concurrently with StartAndRun.
type ServiceProgress struct {
	RecoveryComplete, ActiveLogJoined, CaughtUp                        bool
	Role                                                               Role
	MemberID                                                           int32
	LeadershipTermID                                                   int64
	ActiveLogSessionID                                                 int32
	JoinPosition, ConsumedPosition, CommitPosition, AppliedLogPosition int64
	// PolledLimit is the commit position the latest bounded log poll was given
	// as its limit, read before that poll started. It is NullPosition unless the
	// poll ran in the active log session and leadership term still current in
	// this snapshot. CaughtUp does not use it: it is for a caller that wants to
	// tell a commit tail that moved during the poll (CommitPosition greater than
	// PolledLimit while ConsumedPosition reached PolledLimit) from a poll that
	// stopped short of its limit.
	PolledLimit int64
}

// polledLimit is what one bounded log poll started from.
type polledLimit struct {
	valid     bool
	limit     int64
	sessionID int32
	termID    int64
}

// ServiceProgress returns one internally consistent view after the current
// duty's bounded log poll. Callers must invoke it from the service duty thread.
func (agent *ClusteredServiceAgent) ServiceProgress() ServiceProgress {
	commitPosition := int64(NullPosition)
	if agent.commitPosition != nil {
		commitPosition = agent.commitPosition.Get()
	}
	return agent.serviceProgress(commitPosition)
}

func (agent *ClusteredServiceAgent) serviceProgress(commitPosition int64) ServiceProgress {
	progress := ServiceProgress{
		RecoveryComplete:   agent.recoveryComplete,
		ActiveLogJoined:    agent.activeLogJoined,
		Role:               agent.role,
		MemberID:           agent.memberId,
		LeadershipTermID:   agent.leadershipTermId,
		ActiveLogSessionID: agent.activeLogSessionId,
		JoinPosition:       NullPosition,
		ConsumedPosition:   NullPosition,
		CommitPosition:     commitPosition,
		AppliedLogPosition: agent.logPosition,
		PolledLimit:        NullPosition,
	}
	if p := agent.polled; p.valid && agent.activeLogJoined && p.sessionID == agent.activeLogSessionId &&
		p.termID == agent.leadershipTermId && agent.logAdapter != nil && agent.logAdapter.image != nil {
		progress.PolledLimit = p.limit
	}
	if agent.logAdapter != nil && agent.logAdapter.image != nil {
		if joinPosition, ok := imageJoinPosition(agent.logAdapter.image); ok {
			progress.JoinPosition = joinPosition
		}
		progress.ConsumedPosition = agent.logAdapter.image.Position()
	}
	progress.CaughtUp = progress.RecoveryComplete && progress.ActiveLogJoined &&
		progress.CommitPosition >= progress.JoinPosition && progress.ConsumedPosition >= progress.CommitPosition
	return progress
}

func (agent *ClusteredServiceAgent) completeRecovery(leadershipTermID int64) {
	agent.leadershipTermId = leadershipTermID
	agent.recoveryComplete = true
}

func (agent *ClusteredServiceAgent) beginActiveLogJoin() {
	agent.activeLogJoined = false
	agent.activeLogSessionId = int32(NullValue)
}

func (agent *ClusteredServiceAgent) completeActiveLogJoin(sessionID int32) {
	agent.activeLogSessionId = sessionID
	agent.activeLogJoined = true
}

func (agent *ClusteredServiceAgent) withdrawActiveLog(clearRecovery bool) {
	agent.activeLogJoined = false
	agent.activeLogSessionId = int32(NullValue)
	if clearRecovery {
		agent.recoveryComplete = false
	}
}

func (agent *ClusteredServiceAgent) recordLeadershipTerm(leadershipTermID int64) {
	agent.leadershipTermId = leadershipTermID
}

func (agent *ClusteredServiceAgent) MemberId() int32 {
	return agent.memberId
}

func (agent *ClusteredServiceAgent) Role() Role {
	return agent.role
}

func (agent *ClusteredServiceAgent) Time() int64 {
	return agent.clusterTime
}

func (agent *ClusteredServiceAgent) TimeUnit() codecs.ClusterTimeUnitEnum {
	return agent.timeUnit
}

func (agent *ClusteredServiceAgent) IdleStrategy() idlestrategy.Idler {
	return agent
}

func (agent *ClusteredServiceAgent) ScheduleTimer(correlationId int64, deadline int64) bool {
	return agent.proxy.scheduleTimer(correlationId, deadline)
}

func (agent *ClusteredServiceAgent) CancelTimer(correlationId int64) bool {
	return agent.proxy.cancelTimer(correlationId)
}

// Offer sends a service message to the consensus module on every role, as the Java
// ClusteredServiceAgent does. Followers must send too: the consensus module numbers
// service messages per service and drops those already in the log, so skipping the
// send on a follower leaves its counter behind and the new leader would drop its
// first offers after an election.
func (agent *ClusteredServiceAgent) Offer(buffer *atomic.Buffer, offset, length int32) int64 {
	hdrBuf := agent.sessionMsgHdrBuffer
	hdrBuf.PutInt64(SBEHeaderLength+8, -int64(agent.opts.ServiceId))
	hdrBuf.PutInt64(SBEHeaderLength+16, agent.clusterTime)
	return agent.proxy.Offer2(hdrBuf, 0, hdrBuf.Capacity(), buffer, offset, length)
}

// END CLUSTER IMPLEMENTATION
