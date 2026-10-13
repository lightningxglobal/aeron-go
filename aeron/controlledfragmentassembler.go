// Copyright 2016 Stanislav Liberman
// Copyright 2022 Talos, Inc.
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

package aeron

import (
	"bytes"
	"fmt"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/aeron/util"
)

// ImageControlledFragmentAssembler reassembles bounded messages from a single Image.
// It validates that all fragments are contiguous and exposes an assembled header
// with the first fragment's metadata and the complete message position.
type ImageControlledFragmentAssembler struct {
	delegate            term.ControlledFragmentHandler
	initialBufferLength int32
	maxMessageLength    int32
	buffer              []byte
	length              int32
	nextTermOffset      int32
	firstFrameLength    int32
	active              bool
	err                 error
	headerBytes         []byte
	assembledHeader     logbuffer.Header
}

// NewImageControlledFragmentAssembler constructs a bounded assembler for one Image.
func NewImageControlledFragmentAssembler(
	delegate term.ControlledFragmentHandler,
	initialBufferLength int32,
	maxMessageLength int32,
) *ImageControlledFragmentAssembler {
	if initialBufferLength < 0 {
		initialBufferLength = 0
	}
	if initialBufferLength > maxMessageLength {
		initialBufferLength = maxMessageLength
	}
	return &ImageControlledFragmentAssembler{
		delegate: delegate, initialBufferLength: initialBufferLength, maxMessageLength: maxMessageLength,
	}
}

// Err reports the first discontinuity or capacity failure encountered.
func (f *ImageControlledFragmentAssembler) Err() error {
	return f.err
}

// OnFragment reassembles and forwards a whole message to the delegate.
func (f *ImageControlledFragmentAssembler) OnFragment(
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	header *logbuffer.Header,
) term.ControlledPollAction {
	if f.err != nil {
		return term.ControlledPollActionAbort
	}

	flags := header.Flags()
	if flags&unfragmented == unfragmented {
		if f.active {
			return f.fail("unfragmented message while fragmented message is incomplete")
		}
		if length > f.maxMessageLength {
			return f.fail("fragmented message exceeds max message length: length=%d max=%d", length, f.maxMessageLength)
		}
		return f.delegate(buffer, offset, length, header)
	}

	if flags&beginFrag == beginFrag {
		if f.active {
			return f.fail("begin fragment while fragmented message is incomplete")
		}
		if !f.ensureCapacity(length) {
			return term.ControlledPollActionAbort
		}
		f.captureHeader(header)
		copy(f.buffer, buffer.GetBytesArray(offset, length))
		f.length = length
		f.nextTermOffset = header.NextTermOffset()
		f.active = true
		return term.ControlledPollActionContinue
	}

	if !f.active {
		return f.fail("fragment without begin: termOffset=%d", header.TermOffset())
	}
	if header.TermOffset() != f.nextTermOffset {
		return f.fail("fragment term offset discontinuity: expected=%d actual=%d", f.nextTermOffset, header.TermOffset())
	}
	previousLength := f.length
	if !f.ensureCapacity(length) {
		return term.ControlledPollActionAbort
	}
	copy(f.buffer[f.length:], buffer.GetBytesArray(offset, length))
	f.length += length

	if flags&endFrag == endFrag {
		f.completeHeader(header)
		action := f.delegate(atomic.MakeBuffer(f.buffer[:f.length]), 0, f.length, &f.assembledHeader)
		if action == term.ControlledPollActionAbort {
			f.length = previousLength
		} else {
			f.reset()
		}
		return action
	}

	f.nextTermOffset = header.NextTermOffset()
	return term.ControlledPollActionContinue
}

func (f *ImageControlledFragmentAssembler) ensureCapacity(additionalLength int32) bool {
	required := int64(f.length) + int64(additionalLength)
	if additionalLength < 0 || required > int64(f.maxMessageLength) {
		f.fail("fragmented message exceeds max message length: length=%d max=%d", required, f.maxMessageLength)
		return false
	}
	if required <= int64(cap(f.buffer)) {
		f.buffer = f.buffer[:cap(f.buffer)]
		return true
	}

	capacity := int64(cap(f.buffer))
	if capacity == 0 {
		capacity = int64(f.initialBufferLength)
		if capacity < int64(DefaultFragmentAssemblyBufferLength) {
			capacity = int64(DefaultFragmentAssemblyBufferLength)
		}
		if capacity > int64(f.maxMessageLength) {
			capacity = int64(f.maxMessageLength)
		}
	}
	for capacity < required {
		capacity += capacity >> 1
		if capacity > int64(f.maxMessageLength) {
			capacity = int64(f.maxMessageLength)
		}
	}
	if capacity < required {
		f.fail("fragmented message exceeds max message length: length=%d max=%d", required, f.maxMessageLength)
		return false
	}

	resized := make([]byte, int(capacity))
	copy(resized, f.buffer[:f.length])
	f.buffer = resized
	return true
}

func (f *ImageControlledFragmentAssembler) captureHeader(header *logbuffer.Header) {
	if f.headerBytes == nil {
		f.headerBytes = make([]byte, logbuffer.DataFrameHeader.Length)
	}
	headerBuffer := atomic.MakeBuffer(f.headerBytes)
	header.CopyFrameHeader(headerBuffer, 0)
	f.assembledHeader.
		Wrap(headerBuffer.Ptr(), headerBuffer.Capacity()).
		SetOffset(0).
		SetInitialTermID(header.InitialTermId()).
		SetPositionBitsToShift(header.PositionBitsToShift()).
		SetFragmentedFrameLength(0)
	f.firstFrameLength = header.FrameLength()
}

func (f *ImageControlledFragmentAssembler) completeHeader(lastHeader *logbuffer.Header) {
	headerBuffer := atomic.MakeBuffer(f.headerBytes)
	headerBuffer.PutInt32(logbuffer.DataFrameHeader.FrameLengthFieldOffset, logbuffer.DataFrameHeader.Length+f.length)
	headerBuffer.PutUInt8(logbuffer.DataFrameHeader.FlagsFieldOffset, headerBuffer.GetUInt8(logbuffer.DataFrameHeader.FlagsFieldOffset)|lastHeader.Flags())
	maxPayloadLength := f.firstFrameLength - logbuffer.DataFrameHeader.Length
	numMaxPayloads := f.length / maxPayloadLength
	remainingPayload := f.length % maxPayloadLength
	fragmentedFrameLength := numMaxPayloads * (maxPayloadLength + logbuffer.DataFrameHeader.Length)
	if remainingPayload > 0 {
		fragmentedFrameLength += util.AlignInt32(remainingPayload+logbuffer.DataFrameHeader.Length, logbuffer.FrameAlignment)
	}
	f.assembledHeader.SetFragmentedFrameLength(fragmentedFrameLength)
}

func (f *ImageControlledFragmentAssembler) fail(format string, args ...interface{}) term.ControlledPollAction {
	f.err = fmt.Errorf(format, args...)
	f.reset()
	return term.ControlledPollActionAbort
}

func (f *ImageControlledFragmentAssembler) reset() {
	f.length = 0
	f.nextTermOffset = 0
	f.firstFrameLength = 0
	f.active = false
}

// ControlledFragmentAssembler that sits in a chain-of-responsibility pattern that reassembles fragmented messages
// so that the next handler in the chain only sees whole messages.
//
// Unfragmented messages are delegated without copy. Fragmented messages are copied to a temporary
// buffer for reassembly before delegation.
//
// The Header passed to the delegate on assembling a message will be that of the last fragment.
//
// Session based buffers will be allocated and grown as necessary based on the length of messages to be assembled.
type ControlledFragmentAssembler struct {
	delegate              term.ControlledFragmentHandler
	initialBufferLength   int32
	builderBySessionIdMap map[int32]*bytes.Buffer
}

// NewControlledFragmentAssembler constructs an adapter to reassemble message fragments and delegate on whole messages.
func NewControlledFragmentAssembler(delegate term.ControlledFragmentHandler, initialBufferLength int32) *ControlledFragmentAssembler {
	return &ControlledFragmentAssembler{
		delegate:              delegate,
		initialBufferLength:   initialBufferLength,
		builderBySessionIdMap: make(map[int32]*bytes.Buffer),
	}
}

// OnFragment reassembles and forwards whole messages to the delegate.
func (f *ControlledFragmentAssembler) OnFragment(
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	header *logbuffer.Header) (action term.ControlledPollAction) {
	flags := header.Flags()
	action = term.ControlledPollActionContinue

	if (flags & unfragmented) == unfragmented {
		action = f.delegate(buffer, offset, length, header)
	} else {
		if (flags & beginFrag) == beginFrag {
			builder, ok := f.builderBySessionIdMap[header.SessionId()]
			if !ok {
				builder = &bytes.Buffer{}
				f.builderBySessionIdMap[header.SessionId()] = builder
			}
			builder.Reset()
			buffer.WriteBytes(builder, offset, length)
		} else {
			builder, ok := f.builderBySessionIdMap[header.SessionId()]
			if ok {
				if limit := builder.Len(); limit > 0 {
					buffer.WriteBytes(builder, offset, length)
					if (flags & endFrag) == endFrag {
						msgLength := builder.Len()
						action = f.delegate(
							atomic.MakeBuffer(builder.Bytes(), msgLength),
							int32(0),
							int32(msgLength),
							header)
						if action == term.ControlledPollActionAbort {
							builder.Truncate(limit)
						} else {
							builder.Reset()
						}
					}
				}
			}
		}
	}
	return
}
