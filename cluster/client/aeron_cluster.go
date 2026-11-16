// Copyright 2022 Steven Stern
//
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

package client

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/aeron/logging"
	"github.com/lirm/aeron-go/aeron/util"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
)

var logger = logging.MustGetLogger("cluster-client")

var TemporaryError = errors.New("temporary error")

var errCredentialsSupplierClosed = errors.New("credentials supplier closed client")

type AeronCluster struct {
	marshaller              *codecs.SbeGoMarshaller
	opts                    *Options
	aeronClient             *aeron.Aeron
	egressSub               *aeron.Subscription
	egressImage             aeron.Image
	egressImageExpected     bool
	ingressChannel          *aeron.ChannelUri
	ingressPub              *aeron.Publication
	clusterSessionId        int64
	leadershipTermId        int64
	leaderMemberId          int32
	memberByIdMap           map[int32]*memberIngress
	fragmentAssembler       *aeron.FragmentAssembler
	egressFragmentHandler   term.FragmentHandler // fragmentAssembler.OnFragment bound once: a method value made per Poll allocates
	egressListener          EgressListener
	sessionMsgHdrBuffer     *atomic.Buffer
	keepAliveBuffer         *atomic.Buffer
	state                   clientState
	correlationId           int64
	connectRequestBuffer    *atomic.Buffer
	challengeResponseBuffer *atomic.Buffer
	nextRetryConnectTime    int64
	awaitTimeoutTime        int64

	nextCorrelationID      func() int64
	resolveResponseChannel func() string
	// Optional protocol-send overrides are test seams; nil uses the real publication/subscription.
	connectOffer                func(*atomic.Buffer) int64
	challengeOffer              func(*atomic.Buffer) int64
	closeOffer                  func(*atomic.Buffer) int64
	keepAliveOffer              func(*atomic.Buffer) int64
	connectPoll                 func() int
	authenticationNow           func() time.Time
	authenticationDeadline      time.Time
	nextAuthenticationOfferTime time.Time
	authenticationOfferAttempts int
	supplyingCredentials        bool
}

type memberIngress struct {
	memberId    int32
	endpoint    string
	publication *aeron.Publication
}

type clientState int8

type supplierCallbackState struct {
	state            clientState
	deadline         time.Time
	correlationId    int64
	clusterSessionId int64
}

const (
	clientDisconnected clientState = iota
	clientCreatePublications
	clientAwaitPublicationConnected
	clientAwaitConnectReply
	clientAwaitChallengeResponseOffer
	clientConnected
	// The leader is lost (ingress disconnected); keep the session and wait for NewLeaderEvent. Same as Java AeronCluster AWAIT_NEW_LEADER.
	clientAwaitNewLeader
	// NewLeaderEvent received, waiting for the ingress publication to the new leader to connect. Same as Java AWAIT_NEW_LEADER_CONNECTION.
	clientAwaitNewLeaderConnection
	// An unrecoverable ingress result requires local resource cleanup on the next Poll. Same as Java AeronCluster PENDING_CLOSE.
	clientPendingClose
	clientClosed
)

// Java AeronCluster.Context.messageTimeoutNs default: after NewLeaderEvent, how long to wait for the new leader's ingress to connect.
const newLeaderConnectionTimeout = 5 * time.Second

const (
	maxAuthenticationOfferAttempts   = 100
	authenticationOfferRetryInterval = 10 * time.Millisecond
	authenticationHandshakeTimeout   = 5 * time.Second
)

const (
	protocolMajorVersion = 0
	protocolMinorVersion = 2
	protocolPatchVersion = 0
)

var protocolSemanticVersion = util.SemanticVersionCompose(
	protocolMajorVersion, protocolMinorVersion, protocolPatchVersion)

// constructionSteps are the resource steps of NewAeronCluster. Tests replace
// them to fail one step on demand; production always uses realConstructionSteps.
type constructionSteps struct {
	connect         func(*aeron.Context) (*aeron.Aeron, error)
	addSubscription func(*aeron.Aeron, string, int32) (*aeron.Subscription, error)
	closeAeron      func(*aeron.Aeron) error
}

var realConstructionSteps = constructionSteps{
	connect:         aeron.Connect,
	addSubscription: (*aeron.Aeron).AddSubscription,
	closeAeron:      (*aeron.Aeron).Close,
}

func NewAeronCluster(
	aeronCtx *aeron.Context,
	options *Options,
	egressListener EgressListener,
) (*AeronCluster, error) {
	return newAeronCluster(realConstructionSteps, aeronCtx, options, egressListener)
}

func newAeronCluster(
	steps constructionSteps,
	aeronCtx *aeron.Context,
	options *Options,
	egressListener EgressListener,
) (*AeronCluster, error) {
	if egressListener == nil {
		return nil, fmt.Errorf("egressListener is nil")
	}
	ingressChannel, err := aeron.ParseChannelUri(options.IngressChannel)
	if err != nil {
		return nil, err
	}
	if ingressChannel.IsIpc() && options.IngressEndpoints != "" {
		return nil, fmt.Errorf("IngressEndpoints must be empty when using IPC ingress")
	}

	aeronClient, err := steps.connect(aeronCtx)
	if err != nil {
		return nil, err
	}

	egressSub, err := steps.addSubscription(aeronClient, options.EgressChannel, options.EgressStreamId)
	if err != nil {
		// Nothing else owns the client yet: close it here, or its conductor
		// goroutine and CnC mapping outlive this failed construction.
		if closeErr := steps.closeAeron(aeronClient); closeErr != nil {
			return nil, errors.Join(err, closeErr)
		}
		return nil, err
	}

	client := newAeronClusterState(options, egressListener)
	client.aeronClient = aeronClient
	client.nextCorrelationID = aeronClient.NextCorrelationID
	client.resolveResponseChannel = egressSub.TryResolveChannelEndpointPort
	client.egressSub = egressSub
	client.ingressChannel = &ingressChannel
	client.updateMemberEndpoints(options.IngressEndpoints)

	return client, nil
}

func newAeronClusterState(options *Options, egressListener EgressListener) *AeronCluster {
	client := &AeronCluster{
		marshaller:          codecs.NewSbeGoMarshaller(),
		opts:                options,
		clusterSessionId:    cluster.NullValue,
		leadershipTermId:    cluster.NullValue,
		leaderMemberId:      cluster.NullValue,
		memberByIdMap:       make(map[int32]*memberIngress),
		egressListener:      egressListener,
		state:               clientDisconnected,
		sessionMsgHdrBuffer: codecs.MakeClusterMessageBuffer(cluster.SessionMessageHeaderTemplateId, cluster.SessionMessageHdrBlockLength),
		keepAliveBuffer:     codecs.MakeClusterMessageBuffer(cluster.SessionKeepAliveTemplateId, 16),
	}
	client.fragmentAssembler = aeron.NewFragmentAssembler(client.onFragment, 0)
	client.egressFragmentHandler = client.fragmentAssembler.OnFragment
	return client
}

func (ac *AeronCluster) ClusterSessionId() int64 {
	return ac.clusterSessionId
}

func (ac *AeronCluster) LeadershipTermId() int64 {
	return ac.leadershipTermId
}

func (ac *AeronCluster) LeaderMemberId() int32 {
	return ac.leaderMemberId
}

func (ac *AeronCluster) IsConnected() bool {
	return ac.state == clientConnected
}

func (ac *AeronCluster) IsClosed() bool {
	return ac.state == clientClosed
}

func (ac *AeronCluster) Poll() int {
	if (ac.state == clientAwaitPublicationConnected || ac.isAwaitingAuthentication()) &&
		!ac.authenticationDeadline.IsZero() && !ac.authenticationTime().Before(ac.authenticationDeadline) {
		ac.failAuthentication(errors.New("authentication handshake deadline exceeded"))
		return 0
	}
	switch ac.state {
	case clientPendingClose:
		ac.Close()
		return 1
	case clientDisconnected:
		if time.Now().UnixMilli() > ac.nextRetryConnectTime {
			ac.state = clientCreatePublications
		}
	case clientCreatePublications:
		ret, err := ac.createPublications()
		if err != nil {
			logger.Warningf("error from createPublications %w", err)
		}
		return ret
	case clientAwaitPublicationConnected:
		ret, err := ac.awaitPublicationConnected()
		if err != nil && !ac.IsClosed() {
			logger.Warningf("error from awaitPublicationConnected %w", err)
		}
		return ret
	case clientAwaitConnectReply, clientAwaitChallengeResponseOffer:
		if ac.ingressPub == nil || !ac.ingressPub.IsConnected() {
			logger.Warningf("ingress disconnected during authentication")
			ac.resetAuthentication()
			ac.state = clientDisconnected
			ac.nextRetryConnectTime = time.Now().UnixMilli() + (30 * time.Second).Milliseconds()
			return 0
		}
		if ac.state == clientAwaitChallengeResponseOffer {
			return ac.offerChallengeResponse()
		}
		if ac.connectPoll != nil {
			return ac.connectPoll()
		}
		return ac.pollEgress(1)
	case clientConnected:
		if ac.ingressPub.IsConnected() {
			return ac.pollEgress(10)
			// TODO: check if state == closed
		}
		// Same as Java: don't drop the session, wait for the new leader to announce itself via NewLeaderEvent on egress.
		ac.onDisconnected()
		return 1
	case clientAwaitNewLeader, clientAwaitNewLeaderConnection:
		if ac.state == clientAwaitNewLeaderConnection && ac.ingressPub != nil && ac.ingressPub.IsConnected() {
			ac.state = clientConnected
			return 1
		}
		work := ac.pollEgress(10)
		if (ac.state == clientAwaitNewLeader || ac.state == clientAwaitNewLeaderConnection) &&
			time.Now().UnixMilli() > ac.awaitTimeoutTime {
			ac.failLeaderTransition(errors.New("timed out waiting for new leader"))
			work++
		}
		return work
	}
	return 0
}

// onDisconnected corresponds to Java AeronCluster.onDisconnected: close the ingress to the old leader, keep the session, and wait for a new leader.
func (ac *AeronCluster) onDisconnected() {
	logger.Infof("ingress to leader memberId=%d disconnected, awaiting new leader", ac.leaderMemberId)
	ac.closeLeaderPublication()
	ac.state = clientAwaitNewLeader
	ac.awaitTimeoutTime = time.Now().UnixMilli() + ac.opts.NewLeaderTimeout.Milliseconds()
}

func (ac *AeronCluster) failLeaderTransition(err error) {
	if ac.IsClosed() {
		return
	}
	state, sessionID := ac.state, ac.clusterSessionId
	ac.CloseLocal()
	ac.clusterSessionId = sessionID
	logger.Sugar().Warnw("leader transition failed", "state", state, "reason", err.Error())
	ac.egressListener.OnDisconnect(ac, err.Error())
	ac.egressListener.OnError(ac, err.Error())
}

// closeLeaderPublication closes the ingress publication to the current leader, and clears the member's reference to it as well,
// otherwise if the same member is re-elected it would reuse an already closed publication.
func (ac *AeronCluster) closeLeaderPublication() {
	if member := ac.memberByIdMap[ac.leaderMemberId]; member != nil && member.publication == ac.ingressPub {
		member.close()
	} else if ac.ingressPub != nil {
		if err := ac.ingressPub.Close(); err != nil {
			logger.Warningf("error closing ingress publication: %v", err)
		}
	}
	ac.ingressPub = nil
}

func (ac *AeronCluster) Offer(buffer *atomic.Buffer, offset, length int32) int64 {
	if ac.state != clientConnected {
		return aeron.NotConnected
	}
	hdrBuf := ac.sessionMsgHdrBuffer
	result := ac.ingressPub.Offer2(hdrBuf, 0, hdrBuf.Capacity(), buffer, offset, length, nil)
	// Same as Java trackIngressPublicationResult: an offer that finds the connection gone enters the await-new-leader state immediately.
	if result == aeron.NotConnected || result == aeron.PublicationClosed {
		ac.onDisconnected()
	}
	return result
}

// TrySendKeepAlive makes exactly one ingress offer when connected. It never
// retries or idles. True means the publication accepted the message, not that the
// Cluster processed it. Continue polling during leadership transitions.
func (ac *AeronCluster) TrySendKeepAlive() bool {
	return ac.trySendKeepAlive() > 0
}

func (ac *AeronCluster) trySendKeepAlive() int64 {
	if !ac.IsConnected() || ac.ingressPub == nil {
		return aeron.NotConnected
	}
	buf := ac.keepAliveBuffer
	var result int64
	if ac.keepAliveOffer != nil {
		result = ac.keepAliveOffer(buf)
	} else {
		result = ac.ingressPub.Offer(buf, 0, buf.Capacity(), nil)
	}
	if result == aeron.NotConnected || result == aeron.PublicationClosed {
		ac.onDisconnected()
	} else if result == aeron.MaxPositionExceeded {
		ac.closeLeaderPublication()
		ac.state = clientPendingClose
	}
	return result
}

// SendKeepAlive makes up to three ingress offers, idling only between retryable
// attempts. Use TrySendKeepAlive when the caller controls its own retry budget.
func (ac *AeronCluster) SendKeepAlive() bool {
	for i := 0; i < 3; i++ {
		result := ac.trySendKeepAlive()
		if result > 0 {
			return true
		}
		if !ac.IsConnected() || (result != aeron.BackPressured && result != aeron.AdminAction) {
			return false
		}
		if i < 2 {
			ac.opts.IdleStrategy.Idle(0)
		}
	}
	return false
}

func (ac *AeronCluster) Close() {
	if ac.IsConnected() && ac.ingressPub != nil && ac.ingressPub.IsConnected() {
		if !ac.TryCloseSession() {
			logger.Warning("cluster session close request was not sent")
		}
	}
	ac.CloseLocal()
}

// CloseLocal permanently closes this client and releases its owned resources without
// sending a Cluster session close request or any other Cluster protocol message.
// Repeated calls are safe. It does not confirm that the remote session has closed.
// Resource Close calls may
// block; callers must perform cleanup outside conductor callbacks.
func (ac *AeronCluster) CloseLocal() {
	// Detach every resource and enter the terminal state before closing resources,
	// since underlying Close calls can invoke callbacks that reenter this client.
	ac.state = clientClosed
	publications := make(map[*aeron.Publication]struct{})
	if ac.ingressPub != nil {
		publications[ac.ingressPub] = struct{}{}
		ac.ingressPub = nil
	}
	for _, member := range ac.memberByIdMap {
		if member.publication != nil {
			publications[member.publication] = struct{}{}
			member.publication = nil
		}
	}
	ac.memberByIdMap = nil
	egressSub, aeronClient := ac.egressSub, ac.aeronClient
	ac.egressSub, ac.aeronClient = nil, nil
	ac.egressImage = nil
	ac.egressImageExpected = false
	ac.nextCorrelationID, ac.resolveResponseChannel = nil, nil
	ac.resetAuthentication()
	ac.supplyingCredentials = false
	ac.nextRetryConnectTime = 0

	for publication := range publications {
		if err := publication.Close(); err != nil {
			logger.Warningf("error closing ingress publication: %v", err)
		}
	}
	if egressSub != nil {
		if err := egressSub.Close(); err != nil {
			logger.Warningf("error closing egress subscription: %v", err)
		}
	}
	if aeronClient != nil {
		if err := aeronClient.Close(); err != nil {
			logger.Warningf("error closing aeron client: %v", err)
		}
	}
}

func (ac *AeronCluster) updateMemberEndpoints(endpoints string) {
	if endpoints == "" {
		return
	}
	logger.Debugf("updateMemberEndpoints: %s", endpoints)
	for idx, endpoint := range strings.Split(endpoints, ",") {
		if delim := strings.IndexByte(endpoint, '='); delim > 0 {
			memberId, err := strconv.ParseInt(endpoint[:delim], 10, 32)
			if err != nil {
				logger.Warningf("invalid endpoint at idx=%d: %s", idx, endpoint)
				continue
			}
			address := endpoint[delim+1:]
			member := ac.memberByIdMap[int32(memberId)]
			if member == nil {
				member = &memberIngress{
					memberId: int32(memberId),
					endpoint: address,
				}
				ac.memberByIdMap[member.memberId] = member
			} else if address != member.endpoint {
				member.endpoint = address
				if member.publication != nil {
					member.close()
				}
			}
			if member.memberId == ac.leaderMemberId {
				if member.publication == nil {
					pub, err := ac.createIngressPublication(address)
					if err == nil {
						member.publication = pub
					} else {
						logger.Warning(err)
					}
				}
				ac.ingressPub = member.publication
				ac.fragmentAssembler.Clear()
			}
		} else {
			logger.Warningf("endpoint at idx=%d missing '=' separator: %s", idx, endpoint)
		}
	}
}

func (ac *AeronCluster) createPublications() (int, error) {
	ac.resetAuthentication()
	if len(ac.memberByIdMap) > 0 {
		for _, member := range ac.memberByIdMap {
			if member.publication == nil {
				pub, err := ac.createIngressPublication(member.endpoint)
				if err != nil {
					return 0, err
				}
				member.publication = pub
			}
		}
	} else if ac.ingressPub == nil {
		pub, err := ac.createIngressPublication(ac.opts.IngressChannel)
		if err != nil {
			return 0, err
		}
		ac.ingressPub = pub
	}
	ac.state = clientAwaitPublicationConnected
	ac.awaitTimeoutTime = ac.authenticationTime().Add(authenticationHandshakeTimeout).UnixMilli()
	return 1, nil
}

func (ac *AeronCluster) createIngressPublication(endpoint string) (*aeron.Publication, error) {
	if ac.ingressChannel.IsUdp() {
		ac.ingressChannel.Set("endpoint", endpoint)
	}
	channel := ac.ingressChannel.String()
	logger.Debugf("createIngressPublication - endpoint=%s isUdp=%v isExclusive=%v",
		endpoint, ac.ingressChannel.IsUdp(), ac.opts.IsIngressExclusive)
	if ac.opts.IsIngressExclusive {
		return ac.aeronClient.AddExclusivePublication(channel, ac.opts.IngressStreamId)
	} else {
		return ac.aeronClient.AddPublication(channel, ac.opts.IngressStreamId)
	}
}

func (ac *AeronCluster) awaitPublicationConnected() (int, error) {
	responseChannel := ac.resolveResponseChannel()
	if responseChannel == "" {
		// TODO: Is this an error or success condition?
		return 0, nil
	}
	now := ac.authenticationTime().UnixMilli()
	if ac.authenticationDeadline.IsZero() && now > ac.awaitTimeoutTime {
		ac.resetAuthentication()
		ac.state = clientDisconnected
		// close publications? shouldn't be necessary unless we've hit some bug
		ac.nextRetryConnectTime = now + (30 * time.Second).Milliseconds()
		return 0, errors.New("timed out waiting for connected publication")
	}
	if len(ac.memberByIdMap) > 0 {
		for _, member := range ac.memberByIdMap {
			if member.publication != nil && member.publication.IsConnected() {
				ac.ingressPub = member.publication
				ac.fragmentAssembler.Clear()
				err := ac.sendConnectRequest(responseChannel)
				if err == nil {
					logger.Debugf("sent connect request to memberId=%d correlationId=%d channel=%s",
						member.memberId, ac.correlationId, member.publication.Channel())
					ac.state = clientAwaitConnectReply
					break
				}
				if errors.Is(err, TemporaryError) {
					return 0, nil
				}
				return 0, err
			}
		}
	} else if ac.ingressPub.IsConnected() {
		err := ac.sendConnectRequest(responseChannel)
		if err == nil {
			ac.state = clientAwaitConnectReply
		} else if !errors.Is(err, TemporaryError) {
			return 0, err
		}
	}
	return 0, nil
}

// Returns nil on success, TemporaryError, or any other error is a permanent error.
func (ac *AeronCluster) sendConnectRequest(responseChannel string) error {
	if ac.supplyingCredentials {
		err := errors.New("credentials supplier reentered connect preparation")
		ac.failAuthentication(err)
		return err
	}
	if ac.connectRequestBuffer == nil {
		if err := ac.prepareConnectRequest(ac.nextCorrelationID(), responseChannel); err != nil {
			if !errors.Is(err, errCredentialsSupplierClosed) {
				ac.failAuthentication(err)
			}
			return err
		}
	}
	if err := ac.offerAuthentication(ac.connectRequestBuffer, ac.connectOffer, "connect"); err != nil {
		return err
	}
	ac.connectRequestBuffer = nil
	return nil
}

// prepareConnectRequest retains the correlation and encoded bytes until the request is offered.
func (ac *AeronCluster) prepareConnectRequest(correlationID int64, responseChannel string) error {
	if ac.connectRequestBuffer != nil {
		return nil
	}
	ac.beginAuthenticationMessage()
	buffer, err := ac.encodeConnectRequest(correlationID, responseChannel)
	if err != nil {
		return err
	}
	ac.correlationId = correlationID
	ac.connectRequestBuffer = buffer
	ac.awaitTimeoutTime = 0
	return nil
}

func (ac *AeronCluster) encodeConnectRequest(correlationID int64, responseChannel string) (*atomic.Buffer, error) {
	supplier := ac.opts.CredentialsSupplier
	if supplier == nil {
		supplier = NullCredentialsSupplier{}
	}
	before := ac.supplierCallbackState()
	ac.supplyingCredentials = true
	credentials, err := supplier.EncodedCredentials()
	ac.supplyingCredentials = false
	if ac.IsClosed() {
		return nil, errCredentialsSupplierClosed
	}
	if ac.supplierCallbackState() != before {
		return nil, errors.New("authentication changed during encoded credentials supplier callback")
	}
	if err != nil {
		return nil, errors.New("failed to supply encoded credentials")
	}
	if len(credentials) > MaxCredentialsLength {
		return nil, fmt.Errorf("encoded credentials length %d exceeds maximum %d", len(credentials), MaxCredentialsLength)
	}
	credentials = append([]byte(nil), credentials...)
	req := codecs.SessionConnectRequest{
		CorrelationId:      correlationID,
		ResponseStreamId:   ac.opts.EgressStreamId,
		Version:            int32(protocolSemanticVersion),
		ResponseChannel:    []byte(responseChannel),
		EncodedCredentials: credentials,
	}
	header := codecs.MessageHeader{
		BlockLength: req.SbeBlockLength(),
		TemplateId:  req.SbeTemplateId(),
		SchemaId:    req.SbeSchemaId(),
		Version:     req.SbeSchemaVersion(),
	}
	writer := new(bytes.Buffer)
	if err := header.Encode(ac.marshaller, writer); err != nil {
		return nil, err
	}
	if err := req.Encode(ac.marshaller, writer, true); err != nil {
		return nil, err
	}
	return atomic.MakeBuffer(writer.Bytes()), nil
}

func (ac *AeronCluster) pollEgress(fragmentLimit int) int {
	work := 0
	if ac.egressSub != nil {
		work = ac.egressSub.Poll(ac.egressFragmentHandler, fragmentLimit)
		if ac.isEgressImageClosed() &&
			(ac.state == clientConnected || ac.state == clientAwaitNewLeaderConnection) {
			ac.onDisconnected()
			work++
		}
	}
	return work
}

func (ac *AeronCluster) isEgressImageClosed() bool {
	if ac.egressImage == nil {
		return ac.egressImageExpected
	}
	if ac.egressImage.IsClosed() {
		return true
	}
	image := ac.egressSub.ImageBySessionID(ac.egressImage.SessionID())
	return image == nil || image.CorrelationID() != ac.egressImage.CorrelationID()
}

func (ac *AeronCluster) updateEgressImage(header *logbuffer.Header) {
	if header == nil {
		return
	}
	ac.egressImageExpected = true
	ac.egressImage = nil
	if ac.egressSub != nil {
		ac.egressImage = ac.egressSub.ImageBySessionID(header.SessionId())
	}
}

func (ac *AeronCluster) onFragment(buffer *atomic.Buffer, offset, length int32, header *logbuffer.Header) {
	if ac.IsClosed() {
		return
	}
	if offset < 0 || length < cluster.SBEHeaderLength || offset > buffer.Capacity() || length > buffer.Capacity()-offset {
		if ac.isAwaitingAuthentication() {
			ac.failAuthentication(errors.New("malformed authentication message header"))
		}
		return
	}
	blockLength := buffer.GetUInt16(offset)
	templateId := buffer.GetUInt16(offset + 2)
	schemaId := buffer.GetUInt16(offset + 4)
	version := buffer.GetUInt16(offset + 6)
	if schemaId != cluster.ClusterSchemaId {
		return
	}
	offset += cluster.SBEHeaderLength
	length -= cluster.SBEHeaderLength

	switch templateId {
	case cluster.SessionMessageHeaderTemplateId:
		ac.onSessionMessage(buffer, offset, length, header)
	case cluster.SessionEventTemplateId:
		wasAwaitingConnect := ac.state == clientAwaitConnectReply
		ac.onSessionEvent(buffer, offset, length, version, blockLength)
		if wasAwaitingConnect && ac.state == clientConnected {
			ac.updateEgressImage(header)
		}
	case cluster.NewLeaderEventTemlateId:
		if ac.onNewLeaderEvent(buffer, offset, length, version, blockLength) {
			ac.updateEgressImage(header)
		}
	case cluster.ChallengeTemplateId:
		ac.onChallenge(buffer, offset, length, version, blockLength)
	}
}

func (ac *AeronCluster) isAwaitingAuthentication() bool {
	return ac.state == clientAwaitConnectReply || ac.state == clientAwaitChallengeResponseOffer
}

func (ac *AeronCluster) supplierCallbackState() supplierCallbackState {
	return supplierCallbackState{
		state:            ac.state,
		deadline:         ac.authenticationDeadline,
		correlationId:    ac.correlationId,
		clusterSessionId: ac.clusterSessionId,
	}
}

func (ac *AeronCluster) authenticationTime() time.Time {
	if ac.authenticationNow != nil {
		return ac.authenticationNow()
	}
	return time.Now()
}

func (ac *AeronCluster) beginAuthenticationMessage() {
	if ac.authenticationDeadline.IsZero() {
		ac.authenticationDeadline = ac.authenticationTime().Add(authenticationHandshakeTimeout)
	}
	ac.authenticationOfferAttempts = 0
	ac.nextAuthenticationOfferTime = time.Time{}
}

// offerAuthentication is shared by connect and challenge, and never blocks Poll.
func (ac *AeronCluster) offerAuthentication(buffer *atomic.Buffer, offer func(*atomic.Buffer) int64, stage string) error {
	now := ac.authenticationTime()
	if !now.Before(ac.authenticationDeadline) {
		err := errors.New("authentication handshake deadline exceeded")
		ac.failAuthentication(err)
		return err
	}
	if now.Before(ac.nextAuthenticationOfferTime) {
		return TemporaryError
	}
	ac.authenticationOfferAttempts++
	var result int64
	if offer != nil {
		result = offer(buffer)
	} else {
		result = ac.ingressPub.Offer(buffer, 0, buffer.Capacity(), nil)
	}
	if result > 0 {
		return nil
	}
	if (result == aeron.BackPressured || result == aeron.AdminAction) &&
		ac.authenticationOfferAttempts < maxAuthenticationOfferAttempts {
		ac.nextAuthenticationOfferTime = now.Add(authenticationOfferRetryInterval)
		return TemporaryError
	}
	err := fmt.Errorf("%s authentication offer failed: attempt=%d result=%d", stage, ac.authenticationOfferAttempts, result)
	ac.failAuthentication(err)
	return err
}

// resetAuthentication discards data that must never cross connection attempts.
func (ac *AeronCluster) resetAuthentication() {
	ac.resetAuthenticationMessage()
	ac.authenticationDeadline = time.Time{}
}

// Redirect changes the request but remains in the same bounded generation.
func (ac *AeronCluster) resetAuthenticationMessage() {
	ac.connectRequestBuffer = nil
	ac.challengeResponseBuffer = nil
	ac.clusterSessionId = cluster.NullValue
	ac.correlationId = cluster.NullValue
	ac.awaitTimeoutTime = 0
	ac.authenticationOfferAttempts = 0
	ac.nextAuthenticationOfferTime = time.Time{}
	ac.fragmentAssembler.Clear()
}

func (ac *AeronCluster) failAuthentication(err error) {
	if ac.IsClosed() {
		return
	}
	state, attempts := ac.state, ac.authenticationOfferAttempts
	ac.resetAuthentication()
	ac.nextRetryConnectTime = 0
	ac.state = clientClosed
	logger.Sugar().Warnw("authentication failed", "state", state, "attempts", attempts, "reason", err.Error())
	ac.egressListener.OnError(ac, err.Error())
}

func (ac *AeronCluster) onChallenge(buffer *atomic.Buffer, offset, length int32, version, blockLength uint16) {
	if !ac.authenticationDeadline.IsZero() && !ac.authenticationTime().Before(ac.authenticationDeadline) {
		ac.failAuthentication(errors.New("authentication handshake deadline exceeded"))
		return
	}
	// Check the variable field before generated Decode, which allocates its declared length.
	challenge := codecs.Challenge{}
	fixedLength := int32(blockLength)
	if blockLength < challenge.SbeBlockLength() ||
		(blockLength > challenge.SbeBlockLength() && version <= challenge.SbeSchemaVersion()) ||
		length < fixedLength+4 {
		ac.failAuthentication(errors.New("malformed challenge block"))
		return
	}
	challengeLength := uint32(buffer.GetInt32(offset + fixedLength))
	if challengeLength > MaxCredentialsLength {
		ac.failAuthentication(errors.New("challenge length exceeds maximum"))
		return
	}
	if int64(challengeLength) != int64(length-fixedLength-4) {
		ac.failAuthentication(errors.New("malformed challenge length"))
		return
	}
	reader := bytes.NewReader(buffer.GetBytesArray(offset, length))
	if err := challenge.Decode(ac.marshaller, reader, version, blockLength, true); err != nil {
		ac.failAuthentication(errors.New("malformed challenge"))
		return
	}
	if ac.state != clientAwaitConnectReply {
		ac.failAuthentication(errors.New("challenge received in invalid authentication state"))
		return
	}
	if challenge.CorrelationId != ac.correlationId {
		ac.failAuthentication(errors.New("challenge correlation does not match pending request"))
		return
	}
	if challenge.ClusterSessionId == cluster.NullValue ||
		(ac.clusterSessionId != cluster.NullValue && challenge.ClusterSessionId != ac.clusterSessionId) {
		ac.failAuthentication(errors.New("challenge session does not match pending session"))
		return
	}
	supplier := ac.opts.CredentialsSupplier
	if supplier == nil {
		supplier = NullCredentialsSupplier{}
	}
	if ac.supplyingCredentials {
		ac.failAuthentication(errors.New("credentials supplier reentered challenge preparation"))
		return
	}
	before := ac.supplierCallbackState()
	ac.supplyingCredentials = true
	credentials, err := supplier.OnChallenge(challenge.EncodedChallenge)
	ac.supplyingCredentials = false
	if ac.IsClosed() {
		return
	}
	if ac.supplierCallbackState() != before {
		ac.failAuthentication(errors.New("authentication changed during challenge credentials supplier callback"))
		return
	}
	if err != nil {
		ac.failAuthentication(errors.New("failed to supply challenge response credentials"))
		return
	}
	if len(credentials) > MaxCredentialsLength {
		ac.failAuthentication(errors.New("challenge response credentials length exceeds maximum"))
		return
	}
	response := codecs.ChallengeResponse{
		CorrelationId:      ac.nextCorrelationID(),
		ClusterSessionId:   challenge.ClusterSessionId,
		EncodedCredentials: append([]byte(nil), credentials...),
	}
	header := codecs.MessageHeader{
		BlockLength: response.SbeBlockLength(),
		TemplateId:  response.SbeTemplateId(),
		SchemaId:    response.SbeSchemaId(),
		Version:     response.SbeSchemaVersion(),
	}
	writer := new(bytes.Buffer)
	if err := header.Encode(ac.marshaller, writer); err != nil {
		ac.failAuthentication(errors.New("failed to encode challenge response header"))
		return
	}
	if err := response.Encode(ac.marshaller, writer, true); err != nil {
		ac.failAuthentication(errors.New("failed to encode challenge response"))
		return
	}
	ac.beginAuthenticationMessage()
	ac.clusterSessionId = response.ClusterSessionId
	ac.correlationId = response.CorrelationId
	ac.challengeResponseBuffer = atomic.MakeBuffer(writer.Bytes())
	ac.state = clientAwaitChallengeResponseOffer
}

func (ac *AeronCluster) offerChallengeResponse() int {
	if err := ac.offerAuthentication(ac.challengeResponseBuffer, ac.challengeOffer, "challenge response"); err != nil {
		return 0
	}
	ac.challengeResponseBuffer = nil
	ac.state = clientAwaitConnectReply
	return 1
}

func (ac *AeronCluster) onNewLeaderEvent(buffer *atomic.Buffer, offset, length int32, version, blockLength uint16) bool {
	e := codecs.NewLeaderEvent{}
	buf := bytes.Buffer{}
	buffer.WriteBytes(&buf, offset, length)
	if err := e.Decode(ac.marshaller, &buf, version, blockLength, true); err != nil {
		logger.Errorf("new leader event decode error: %v", err)
	} else if ac.hasSession() && e.ClusterSessionId == ac.clusterSessionId {
		// Same as Java onNewLeader: switch to the new leader's ingress, keep the session, and wait for the new ingress to connect.
		ac.closeLeaderPublication()
		ac.leadershipTermId = e.LeadershipTermId
		ac.leaderMemberId = e.LeaderMemberId
		ac.sessionMsgHdrBuffer.PutInt64(cluster.SBEHeaderLength, e.LeadershipTermId)
		ac.keepAliveBuffer.PutInt64(cluster.SBEHeaderLength, e.LeadershipTermId)
		if ac.opts.IngressEndpoints != "" {
			ac.updateMemberEndpoints(string(e.IngressEndpoints))
			if ac.ingressPub == nil { // the event didn't carry endpoints: use the leader's entry from the configured endpoints
				if member := ac.memberByIdMap[ac.leaderMemberId]; member != nil {
					if member.publication == nil {
						if pub, err := ac.createIngressPublication(member.endpoint); err == nil {
							member.publication = pub
						} else {
							logger.Warning(err)
						}
					}
					ac.ingressPub = member.publication
				}
			}
		} else if pub, err := ac.createIngressPublication(ac.opts.IngressChannel); err == nil {
			ac.ingressPub = pub
		} else {
			logger.Warning(err)
		}
		ac.state = clientAwaitNewLeaderConnection
		ac.awaitTimeoutTime = time.Now().UnixMilli() + newLeaderConnectionTimeout.Milliseconds()
		ac.fragmentAssembler.Clear()
		ac.egressListener.OnNewLeader(ac, e.LeadershipTermId, e.LeaderMemberId)
		return true
	} else {
		logger.Debugf("ignored new leader event - state=%v thisSessionId=%d targetSessionId=%d leaderMemberId=%d leaderTermId=%d",
			ac.state, ac.clusterSessionId, e.ClusterSessionId, e.LeaderMemberId, e.LeadershipTermId)
	}
	return false
}

func (ac *AeronCluster) onSessionEvent(buffer *atomic.Buffer, offset, length int32, version, blockLength uint16) {
	e := codecs.SessionEvent{}
	buf := bytes.Buffer{}
	buffer.WriteBytes(&buf, offset, length)
	if err := e.Decode(ac.marshaller, &buf, version, blockLength, true); err != nil {
		logger.Errorf("session event decode error: %v", err)
	} else if ac.state == clientAwaitConnectReply && e.CorrelationId == ac.correlationId {
		switch e.Code {
		case codecs.EventCode.OK:
			ac.authenticationDeadline = time.Time{}
			ac.authenticationOfferAttempts = 0
			ac.nextAuthenticationOfferTime = time.Time{}
			ac.leadershipTermId = e.LeadershipTermId
			ac.leaderMemberId = e.LeaderMemberId
			ac.clusterSessionId = e.ClusterSessionId
			ac.sessionMsgHdrBuffer.PutInt64(cluster.SBEHeaderLength, e.LeadershipTermId)
			ac.sessionMsgHdrBuffer.PutInt64(cluster.SBEHeaderLength+8, e.ClusterSessionId)
			ac.keepAliveBuffer.PutInt64(cluster.SBEHeaderLength, e.LeadershipTermId)
			ac.keepAliveBuffer.PutInt64(cluster.SBEHeaderLength+8, e.ClusterSessionId)
			ac.state = clientConnected
			ac.closeNonLeaderPublications()
			ac.egressListener.OnConnect(ac)
		case codecs.EventCode.REDIRECT:
			ac.resetAuthenticationMessage()
			logger.Infof("got redirect - leaderTermId=%d leaderMemberId=%d", e.LeadershipTermId, e.LeaderMemberId)
			ac.leaderMemberId = e.LeaderMemberId
			ac.updateMemberEndpoints(string(e.Detail))
			ac.closeNonLeaderPublications()
			ac.state = clientAwaitPublicationConnected
		case codecs.EventCode.ERROR:
			ac.resetAuthentication()
			ac.state = clientDisconnected
			ac.nextRetryConnectTime = time.Now().UnixMilli() + (5 * time.Second).Milliseconds()
			ac.egressListener.OnError(ac, string(e.Detail))
		case codecs.EventCode.AUTHENTICATION_REJECTED:
			ac.resetAuthentication()
			ac.state = clientDisconnected
			ac.nextRetryConnectTime = time.Now().UnixMilli() + time.Minute.Milliseconds()
			ac.egressListener.OnError(ac, fmt.Sprintf("authentication rejected (%s)", string(e.Detail)))
		}
	} else if ac.hasSession() && e.ClusterSessionId == ac.clusterSessionId {
		if e.Code == codecs.EventCode.CLOSED {
			ac.egressListener.OnDisconnect(ac, string(e.Detail))
			ac.state = clientClosed
		} else if e.Code == codecs.EventCode.ERROR {
			ac.egressListener.OnError(ac, string(e.Detail))
		} else {
			logger.Infof("onSessionEvent - code=%v (%s)", e.Code, string(e.Detail))
		}
	} else {
		logger.Debugf("ignored session event - state=%v thisSessionId=%d targetSessionId=%d code=%d (%s)",
			ac.state, ac.clusterSessionId, e.ClusterSessionId, e.Code, string(e.Detail))
	}
}

// hasSession: the session is established (including while waiting for a new leader during a leader failover).
func (ac *AeronCluster) hasSession() bool {
	return ac.state == clientConnected || ac.state == clientAwaitNewLeader || ac.state == clientAwaitNewLeaderConnection
}

func (ac *AeronCluster) closeNonLeaderPublications() {
	for _, member := range ac.memberByIdMap {
		if member.memberId != ac.leaderMemberId {
			member.close()
		}
	}
}

func (ac *AeronCluster) onSessionMessage(buffer *atomic.Buffer, offset, length int32, header *logbuffer.Header) {
	if length < cluster.SessionMessageHeaderLength {
		logger.Errorf("received invalid session message - length: %d", length)
		return
	}
	leadershipTermId := buffer.GetInt64(offset)
	clusterSessionId := buffer.GetInt64(offset + 8)
	timestamp := buffer.GetInt64(offset + 16)
	if !ac.hasSession() {
		logger.Debugf("received unexpected session message - leadershipTermId=%d clusterSessionId=%d state=%v",
			leadershipTermId, clusterSessionId, ac.state)
	} else if clusterSessionId == ac.clusterSessionId {
		ac.egressListener.OnMessage(ac, timestamp, buffer, offset+cluster.SessionMessageHeaderLength,
			length-cluster.SessionMessageHeaderLength, header)
	} else {
		logger.Debugf("received unexpected session msg - leaderTermId=%d targetSessionId=%d thisSessionId=%d",
			leadershipTermId, clusterSessionId, ac.clusterSessionId)
	}
}

// TryCloseSession makes a bounded attempt to send a close request for the
// connected Cluster session, with at most three offers in this call. It never
// waits between offers. True does not confirm that the remote session has closed.
func (ac *AeronCluster) TryCloseSession() bool {
	if !ac.IsConnected() || ac.ingressPub == nil || !ac.ingressPub.IsConnected() {
		return false
	}

	buf := codecs.MakeClusterMessageBuffer(cluster.SessionCloseRequestTemplateId, 16)
	buf.PutInt64(cluster.SBEHeaderLength, ac.leadershipTermId)
	buf.PutInt64(cluster.SBEHeaderLength+8, ac.clusterSessionId)
	for i := 0; i < 3; i++ {
		var result int64
		if ac.closeOffer != nil {
			result = ac.closeOffer(buf)
		} else {
			result = ac.ingressPub.Offer(buf, 0, buf.Capacity(), nil)
		}
		if result > 0 {
			return true
		}
		if result == aeron.NotConnected || result == aeron.PublicationClosed {
			ac.onDisconnected()
			return false
		}
		if result == aeron.MaxPositionExceeded {
			ac.closeLeaderPublication()
			ac.state = clientPendingClose
			return false
		}
		if result != aeron.BackPressured && result != aeron.AdminAction {
			return false
		}
	}
	return false
}

func (member *memberIngress) close() {
	if member.publication != nil {
		if err := member.publication.Close(); err != nil {
			logger.Warningf("error closing member publication, memberId=%d endpoint=%s: %v",
				member.memberId, member.endpoint, err)
		}
		member.publication = nil
	}
}
