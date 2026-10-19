package cluster

import (
	"bytes"
	"errors"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/cluster/codecs"
)

type serviceSubscription interface {
	IsClosed() bool
	Poll(handler term.FragmentHandler, fragmentLimit int) int
}

type serviceAdapter struct {
	marshaller   *codecs.SbeGoMarshaller
	agent        *ClusteredServiceAgent
	subscription serviceSubscription
}

var errServiceSubscriptionClosed = errors.New("service control subscription closed")

func (adapter *serviceAdapter) poll() int {
	if adapter.subscription.IsClosed() {
		if runtime := adapter.agent.aeronRuntime; runtime != nil && runtime.IsClosed() {
			throwTermination(terminationAeronClosed, nil)
		}
		throwFailure(errServiceSubscriptionClosed)
	}
	return adapter.subscription.Poll(adapter.onFragment, 10)
}

func (adapter *serviceAdapter) onFragment(
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	header *logbuffer.Header,
) {
	if length < SBEHeaderLength {
		return
	}
	blockLength := buffer.GetUInt16(offset)
	templateId := buffer.GetUInt16(offset + 2)
	schemaId := buffer.GetUInt16(offset + 4)
	version := buffer.GetUInt16(offset + 6)
	if schemaId != ClusterSchemaId {
		logger.Errorf("serviceAdapter: unexpected schemaId=%d templateId=%d blockLen=%d version=%d",
			schemaId, templateId, blockLength, version)
		return
	}
	offset += SBEHeaderLength
	length -= SBEHeaderLength

	switch templateId {
	case joinLogTemplateId:
		buf := &bytes.Buffer{}
		buffer.WriteBytes(buf, offset, length)
		joinLog := &codecs.JoinLog{}
		if err := joinLog.Decode(adapter.marshaller, buf, version, blockLength, true); err != nil {
			logger.Errorf("serviceAdapter: join log decode error: %v", err)
		} else {
			adapter.agent.onJoinLog(
				joinLog.LogPosition,
				joinLog.MaxLogPosition,
				joinLog.MemberId,
				joinLog.LogSessionId,
				joinLog.LogStreamId,
				joinLog.IsStartup == codecs.BooleanType.TRUE,
				Role(joinLog.Role),
				string(joinLog.LogChannel),
			)
		}
	case serviceTerminationPosTemplateId:
		logPos := buffer.GetInt64(offset)
		adapter.agent.onServiceTerminationPosition(logPos)
	default:
		logger.Debugf("serviceAdapter: unexpected templateId=%d at pos=%d", templateId, header.Position())
	}
}
