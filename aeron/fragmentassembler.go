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
	"fmt"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	"github.com/lirm/aeron-go/aeron/util"
)

const (
	DefaultFragmentAssemblyBufferLength = int32(4096)
	maxFragmentAssemblyBufferLength     = int32(1<<31 - 1 - 8)

	beginFrag    uint8 = 0x80
	endFrag      uint8 = 0x40
	unfragmented uint8 = 0x80 | 0x40
)

// FragmentAssembler that sits in a chain-of-responsibility pattern that reassembles fragmented messages
// so that the next handler in the chain only sees whole messages.
//
// Unfragmented messages are delegated without copy. Fragmented messages are copied to a temporary
// buffer for reassembly before delegation.
//
// The Header passed to the delegate on assembling a message preserves the first fragment's metadata
// and describes the complete message length and position.
//
// Session based buffers will be allocated and grown as necessary based on the length of messages to be assembled.
type FragmentAssembler struct {
	delegate              term.FragmentHandler
	initialBufferLength   int32
	builderBySessionIdMap map[int32]*fragmentAssemblyBuilder
}

// NewFragmentAssembler constructs an adapter to reassemble message fragments and delegate on whole messages.
func NewFragmentAssembler(delegate term.FragmentHandler, initialBufferLength int32) *FragmentAssembler {
	if initialBufferLength < 0 || initialBufferLength > maxFragmentAssemblyBufferLength {
		panic(fmt.Sprintf("initialBufferLength outside range 0 - %d: initialBufferLength=%d",
			maxFragmentAssemblyBufferLength, initialBufferLength))
	}
	return &FragmentAssembler{
		delegate:              delegate,
		initialBufferLength:   initialBufferLength,
		builderBySessionIdMap: make(map[int32]*fragmentAssemblyBuilder),
	}
}

// Clear removes all existing session buffers.
func (f *FragmentAssembler) Clear() {
	for k := range f.builderBySessionIdMap {
		delete(f.builderBySessionIdMap, k)
	}
}

// OnFragment reassembles and forwards whole messages to the delegate.
func (f *FragmentAssembler) OnFragment(
	buffer *atomic.Buffer,
	offset int32,
	length int32,
	header *logbuffer.Header) {
	flags := header.Flags()
	if (flags & unfragmented) == unfragmented {
		f.delegate(buffer, offset, length, header)
	} else {
		if (flags & beginFrag) == beginFrag {
			builder, ok := f.builderBySessionIdMap[header.SessionId()]
			if !ok {
				builder = newFragmentAssemblyBuilder(f.initialBufferLength)
				f.builderBySessionIdMap[header.SessionId()] = builder
			}
			builder.Reset()
			builder.append(buffer, offset, length)
			builder.captureHeader(header)
			builder.nextTermOffset = header.NextTermOffset()
		} else {
			builder, ok := f.builderBySessionIdMap[header.SessionId()]
			if !ok || builder.length == 0 {
				return
			}
			if header.TermOffset() != builder.nextTermOffset {
				builder.Reset()
				return
			}
			builder.append(buffer, offset, length)
			if (flags & endFrag) == endFrag {
				f.delegate(
					atomic.MakeBuffer(builder.buffer[:builder.length]),
					0,
					builder.length,
					builder.completeHeader(header))
				builder.Reset()
			} else {
				builder.nextTermOffset = header.NextTermOffset()
			}
		}
	}
}

type fragmentAssemblyBuilder struct {
	buffer           []byte
	length           int32
	nextTermOffset   int32
	firstFrameLength int32
	headerBytes      []byte
	assembledHeader  logbuffer.Header
}

func newFragmentAssemblyBuilder(initialCapacity int32) *fragmentAssemblyBuilder {
	builder := &fragmentAssemblyBuilder{nextTermOffset: -1}
	if initialCapacity > 0 {
		builder.buffer = make([]byte, initialCapacity)
	}
	return builder
}

func (b *fragmentAssemblyBuilder) capacity() int32 {
	return int32(len(b.buffer))
}

func (b *fragmentAssemblyBuilder) Reset() {
	b.length = 0
	b.nextTermOffset = -1
	b.firstFrameLength = 0
	b.assembledHeader.SetFragmentedFrameLength(0)
}

func (b *fragmentAssemblyBuilder) append(src *atomic.Buffer, offset int32, length int32) {
	b.ensureCapacity(length)
	src.GetBytes(offset, b.buffer[b.length:b.length+length])
	b.length += length
}

func (b *fragmentAssemblyBuilder) ensureCapacity(additionalLength int32) {
	requiredCapacity := int64(b.length) + int64(additionalLength)
	if additionalLength < 0 || requiredCapacity > int64(maxFragmentAssemblyBufferLength) {
		panic(fmt.Sprintf("insufficient capacity: maxCapacity=%d limit=%d additionalLength=%d",
			maxFragmentAssemblyBufferLength, b.length, additionalLength))
	}
	if requiredCapacity <= int64(len(b.buffer)) {
		return
	}

	newCapacity := findSuitableFragmentAssemblyCapacity(int64(len(b.buffer)), requiredCapacity)
	resized := make([]byte, int(newCapacity))
	copy(resized, b.buffer[:b.length])
	b.buffer = resized
}

func (b *fragmentAssemblyBuilder) captureHeader(header *logbuffer.Header) {
	if b.headerBytes == nil {
		b.headerBytes = make([]byte, logbuffer.DataFrameHeader.Length)
	}
	headerBuffer := atomic.MakeBuffer(b.headerBytes)
	header.CopyFrameHeader(headerBuffer, 0)
	b.assembledHeader.
		Wrap(headerBuffer.Ptr(), headerBuffer.Capacity()).
		SetOffset(0).
		SetInitialTermID(header.InitialTermId()).
		SetPositionBitsToShift(header.PositionBitsToShift()).
		SetFragmentedFrameLength(0)
	b.firstFrameLength = header.FrameLength()
}

func (b *fragmentAssemblyBuilder) completeHeader(lastHeader *logbuffer.Header) *logbuffer.Header {
	headerBuffer := atomic.MakeBuffer(b.headerBytes)
	headerBuffer.PutInt32(logbuffer.DataFrameHeader.FrameLengthFieldOffset, logbuffer.DataFrameHeader.Length+b.length)
	headerBuffer.PutUInt8(
		logbuffer.DataFrameHeader.FlagsFieldOffset,
		headerBuffer.GetUInt8(logbuffer.DataFrameHeader.FlagsFieldOffset)|lastHeader.Flags())

	maxPayloadLength := b.firstFrameLength - logbuffer.DataFrameHeader.Length
	numMaxPayloads := b.length / maxPayloadLength
	remainingPayload := b.length % maxPayloadLength
	fragmentedFrameLength := numMaxPayloads * (maxPayloadLength + logbuffer.DataFrameHeader.Length)
	if remainingPayload > 0 {
		fragmentedFrameLength += util.AlignInt32(remainingPayload+logbuffer.DataFrameHeader.Length, logbuffer.FrameAlignment)
	}
	b.assembledHeader.SetFragmentedFrameLength(fragmentedFrameLength)
	return &b.assembledHeader
}

func findSuitableFragmentAssemblyCapacity(capacity int64, requiredCapacity int64) int64 {
	newCapacity := capacity
	if newCapacity < int64(DefaultFragmentAssemblyBufferLength) {
		newCapacity = int64(DefaultFragmentAssemblyBufferLength)
	}
	for newCapacity < requiredCapacity {
		newCapacity += newCapacity >> 1
		if newCapacity > int64(maxFragmentAssemblyBufferLength) {
			return int64(maxFragmentAssemblyBufferLength)
		}
	}
	return newCapacity
}
