package cluster

import (
	"fmt"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/cluster/codecs"
)

const (
	scheduleTimerBlockLength = 16
	cancelTimerBlockLength   = 8
)

// Proxy class for encapsulating encoding and sending of control protocol messages to a cluster
type consensusModuleProxy struct {
	marshaller    *codecs.SbeGoMarshaller // currently shared as we're not reentrant (but could be here)
	idleStrategy  idlestrategy.Idler
	rangeChecking bool
	publication   *aeron.Publication
	buffer        *atomic.Buffer
	// Optional override confined to close requests; normal offers stay concrete.
	closeOffer func(*atomic.Buffer, int32, int32) int64
	// Optional test override for single-buffer offers (requests and acks).
	testOffer func(*atomic.Buffer, int32, int32) int64
	// Optional test override for two-buffer (header + payload) offers.
	testOffer2 func(*atomic.Buffer, int32, int32, *atomic.Buffer, int32, int32) int64
}

func newConsensusModuleProxy(
	options *Options,
	publication *aeron.Publication,
) *consensusModuleProxy {
	return &consensusModuleProxy{
		marshaller:    codecs.NewSbeGoMarshaller(),
		rangeChecking: options.RangeChecking,
		publication:   publication,
		buffer:        atomic.MakeBuffer(make([]byte, 500)),
	}
}

// From here we have all the functions that create a data packet and send it on the
// publication. Responses will be processed on the control

// ConnectRequest packet and send
func (proxy *consensusModuleProxy) serviceAckRequest(
	logPosition int64,
	timestamp int64,
	ackID int64,
	relevantID int64,
	serviceID int32,
) {
	// Create a packet and send it
	bytes, err := codecs.ServiceAckRequestPacket(
		proxy.marshaller,
		proxy.rangeChecking,
		logPosition,
		timestamp,
		ackID,
		relevantID,
		serviceID,
	)
	if err != nil {
		throwFailure(err)
	}
	proxy.send(bytes)
}

// tryServiceAckRequest makes one offer attempt and reports failure instead of
// raising it; termination acks are best effort (Java terminate).
func (proxy *consensusModuleProxy) tryServiceAckRequest(
	logPosition int64,
	timestamp int64,
	ackID int64,
	relevantID int64,
	serviceID int32,
) bool {
	bytes, err := codecs.ServiceAckRequestPacket(
		proxy.marshaller,
		proxy.rangeChecking,
		logPosition,
		timestamp,
		ackID,
		relevantID,
		serviceID,
	)
	if err != nil {
		logger.Errorf("termination ack encode failed: %v", err)
		return false
	}
	buffer := atomic.MakeBuffer(bytes)
	if proxy.testOffer != nil {
		return proxy.testOffer(buffer, 0, buffer.Capacity()) >= 0
	}
	return proxy.publication.Offer(buffer, 0, buffer.Capacity(), nil) >= 0
}

func (proxy *consensusModuleProxy) closeSessionRequest(
	clusterSessionId int64,
) bool {
	// Create a packet and send it
	bytes, err := codecs.CloseSessionRequestPacket(
		proxy.marshaller,
		proxy.rangeChecking,
		clusterSessionId,
	)
	if err != nil {
		throwFailure(err)
	}
	buffer := atomic.MakeBuffer(bytes)
	for i := 0; i < 3; i++ {
		var result int64
		if proxy.closeOffer != nil {
			result = proxy.closeOffer(buffer, 0, buffer.Capacity())
		} else {
			result = proxy.publication.Offer(buffer, 0, buffer.Capacity(), nil)
		}
		if result >= 0 {
			return true
		}
		if result != aeron.BackPressured && result != aeron.AdminAction {
			throwFailure(fmt.Errorf("offer failed, result=%d", result))
		}
	}
	return false
}

func (proxy *consensusModuleProxy) scheduleTimer(correlationId int64, deadline int64) bool {
	buf := proxy.initBuffer(scheduleTimerTemplateId, scheduleTimerBlockLength)
	buf.PutInt64(SBEHeaderLength, correlationId)
	buf.PutInt64(SBEHeaderLength+8, deadline)
	return proxy.offer(buf, 0, SBEHeaderLength+scheduleTimerBlockLength) >= 0
}

func (proxy *consensusModuleProxy) cancelTimer(correlationId int64) bool {
	buf := proxy.initBuffer(cancelTimerTemplateId, cancelTimerBlockLength)
	buf.PutInt64(SBEHeaderLength, correlationId)
	return proxy.offer(buf, 0, SBEHeaderLength+cancelTimerBlockLength) >= 0
}

func (proxy *consensusModuleProxy) initBuffer(templateId uint16, blockLength uint16) *atomic.Buffer {
	buf := proxy.buffer
	buf.PutUInt16(0, blockLength)
	buf.PutUInt16(2, templateId)
	buf.PutUInt16(4, ClusterSchemaId)
	buf.PutUInt16(6, ClusterSchemaVersion)
	return buf
}

// send to our request publication
func (proxy *consensusModuleProxy) send(payload []byte) {
	buffer := atomic.MakeBuffer(payload)
	for proxy.offer(buffer, 0, buffer.Capacity()) < 0 {
		proxy.idleStrategy.Idle(0)
	}
}

func (proxy *consensusModuleProxy) offer(buffer *atomic.Buffer, offset, length int32) int64 {
	var result int64
	for i := 0; i < 3; i++ {
		if proxy.testOffer != nil {
			result = proxy.testOffer(buffer, offset, length)
		} else {
			result = proxy.publication.Offer(buffer, offset, length, nil)
		}
		if result >= 0 {
			break
		} else if result == aeron.NotConnected || result == aeron.PublicationClosed || result == aeron.MaxPositionExceeded {
			throwFailure(fmt.Errorf("offer failed, result=%d", result))
		}
	}
	return result
}

func (proxy *consensusModuleProxy) Offer2(
	bufferOne *atomic.Buffer, offsetOne int32, lengthOne int32,
	bufferTwo *atomic.Buffer, offsetTwo int32, lengthTwo int32,
) int64 {
	var result int64
	for i := 0; i < 3; i++ {
		if proxy.testOffer2 != nil {
			result = proxy.testOffer2(bufferOne, offsetOne, lengthOne, bufferTwo, offsetTwo, lengthTwo)
		} else {
			result = proxy.publication.Offer2(bufferOne, offsetOne, lengthOne, bufferTwo, offsetTwo, lengthTwo, nil)
		}
		if result >= 0 {
			break
		} else if result == aeron.NotConnected || result == aeron.PublicationClosed || result == aeron.MaxPositionExceeded {
			throwFailure(fmt.Errorf("offer failed, result=%d", result))
		}
	}
	return result
}
