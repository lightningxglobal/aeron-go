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
	"unsafe"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
)

const (
	ClientSessionMockedOffer = 1
)

type ClientSession interface {
	Id() int64
	ResponseStreamId() int32
	ResponseChannel() string
	EncodedPrincipal() []byte
	// Close requests closure using the same bounded path as Cluster.CloseClientSession.
	Close()
	// IsClosing reports whether a close request has been sent successfully.
	IsClosing() bool
	Offer(*atomic.Buffer, int32, int32, term.ReservedValueSupplier) int64
}

type containerClientSession struct {
	id               int64
	responseStreamId int32
	responseChannel  string
	encodedPrincipal []byte
	agent            *ClusteredServiceAgent
	response         *aeron.Publication
	isClosing        bool
}

func newContainerClientSession(
	id int64,
	responseStreamId int32,
	responseChannel string,
	encodedPrincipal []byte,
	agent *ClusteredServiceAgent,
) (*containerClientSession, error) {
	return &containerClientSession{
		id:               id,
		responseStreamId: responseStreamId,
		responseChannel:  responseChannel,
		encodedPrincipal: encodedPrincipal,
		agent:            agent,
	}, nil
}

func (s *containerClientSession) Id() int64 {
	return s.id
}

func (s *containerClientSession) ResponseStreamId() int32 {
	return s.responseStreamId
}

func (s *containerClientSession) ResponseChannel() string {
	return s.responseChannel
}

func (s *containerClientSession) EncodedPrincipal() []byte {
	return s.encodedPrincipal
}

func (s *containerClientSession) IsClosing() bool {
	return s.isClosing
}

func (s *containerClientSession) connect(aeronClient *aeron.Aeron) error {
	if s.response != nil {
		return nil
	}
	publication, err := s.agent.addClientSessionPublication(aeronClient, s.responseChannel, s.responseStreamId)
	if err != nil {
		return err
	}
	s.response = publication
	return nil
}

func (s *containerClientSession) disconnect() {
	if s.response == nil {
		return
	}
	s.agent.closeClientSessionPublication(s.response)
	s.response = nil
}

func (s *containerClientSession) Close() {
	if _, ok := s.agent.getClientSession(s.id); ok {
		s.agent.CloseClientSession(s.id)
	}
}

func (s *containerClientSession) Offer(
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	reservedValueSupplier term.ReservedValueSupplier,
) int64 {
	return s.agent.offerToSession(
		s.id,
		s.response,
		buffer,
		offset,
		length,
		reservedValueSupplier,
	)
}

// TryClaim is an optional ClientSession extension for single-frame replies.
// A non-nil body must be filled and committed or aborted on the service thread
// before returning to the agent. Only handled=false permits fallback to Offer.
func (s *containerClientSession) TryClaim(length int32, claim *logbuffer.Claim) (body []byte, position int64, handled bool) {
	a := s.agent
	if a.role != Leader {
		return nil, ClientSessionMockedOffer, true
	}
	if s.response == nil {
		return nil, aeron.NotConnected, true
	}
	h := a.sessionMsgHdrBuffer
	n := h.Capacity()
	if claim == nil || length < 0 || length > s.response.MaxPayloadLength()-n {
		return nil, 0, false
	}
	position = s.response.TryClaim(n+length, claim)
	if position <= 0 {
		return nil, position, true
	}
	defer func() {
		if body == nil {
			claim.Abort()
		}
	}()
	h.PutInt64(SBEHeaderLength+8, s.id)
	h.PutInt64(SBEHeaderLength+16, a.clusterTime)
	buf := claim.Buffer()
	buf.PutBytes(claim.Offset(), h, 0, n)
	body = unsafe.Slice((*byte)(unsafe.Add(buf.Ptr(), claim.Offset()+n)), length)
	return body, position, true
}
