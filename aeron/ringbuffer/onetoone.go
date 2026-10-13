/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package rb

import (
	"errors"
	"strconv"

	"github.com/lirm/aeron-go/aeron/atomic"
)

const (
	oneToOneRecordHeaderLength int32 = 8
	oneToOneRecordAlignment    int32 = 8
	oneToOnePaddingMsgTypeID   int32 = -1
	oneToOneMinCapacity        int32 = oneToOneRecordHeaderLength * 2

	oneToOneTailPositionOffset       int32 = 128
	oneToOneHeadCachePositionOffset  int32 = 256
	oneToOneHeadPositionOffset       int32 = 384
	oneToOneCorrelationCounterOffset int32 = 512
	oneToOneConsumerHeartbeatOffset  int32 = 640
	oneToOneTrailerLength            int32 = 768

	oneToOneInsufficientCapacity int32 = -2
)

var (
	ErrNilBuffer               = errors.New("ring buffer is nil")
	ErrNilSource               = errors.New("source buffer is nil")
	ErrInvalidCapacity         = errors.New("ring buffer capacity is invalid")
	ErrUnalignedBuffer         = errors.New("ring buffer address is unaligned")
	ErrUnsupportedArchitecture = errors.New("ring buffer requires a 64-bit architecture")
	ErrInvalidMessageType      = errors.New("message type id is invalid")
	ErrInvalidMessageLength    = errors.New("message length is invalid")
	ErrMessageTooLong          = errors.New("message exceeds maximum length")
	ErrInvalidSourceRegion     = errors.New("source buffer region is invalid")
	ErrSourceOverlap           = errors.New("source overlaps ring buffer")
	ErrFull                    = errors.New("ring buffer is full")
	ErrInvalidClaim            = errors.New("claim payload index is invalid")
	ErrClaimReleased           = errors.New("claim was already committed or aborted")
)

// OneToOneTrailerLength returns the Agrona-compatible trailer size required
// after the data capacity passed to NewOneToOne.
func OneToOneTrailerLength() int32 { return oneToOneTrailerLength }

// Handler receives a borrowed view of a message in the ring. The view is only
// valid for the duration of the callback.
type Handler func(msgTypeID int32, buffer *atomic.Buffer, index, length int32)

// ControlledAction defines how ControlledRead advances after a callback.
type ControlledAction int8

const (
	ControlledAbort ControlledAction = iota
	ControlledBreak
	ControlledCommit
	ControlledContinue
)

// ControlledHandler receives a borrowed message view and controls whether the
// current read continues and when its consumer position becomes visible.
type ControlledHandler func(msgTypeID int32, buffer *atomic.Buffer, index, length int32) ControlledAction

// OneToOne exchanges variable-length messages between exactly one producer and
// one consumer. Multiple producers or multiple consumers are unsupported.
type OneToOne struct {
	buffer                    *atomic.Buffer
	capacity                  int32
	maxMsgLength              int32
	tailPositionIndex         int32
	headCachePositionIndex    int32
	headPositionIndex         int32
	correlationIDCounterIndex int32
	consumerHeartbeatIndex    int32
}

// NewOneToOne wraps a zero-initialized data ring plus an Agrona-compatible
// trailer. It validates but does not clear or scan the supplied memory.
func NewOneToOne(buffer *atomic.Buffer) (*OneToOne, error) {
	if err := validateWordSize(strconv.IntSize); err != nil {
		return nil, err
	}
	if buffer == nil || buffer.Ptr() == nil {
		return nil, ErrNilBuffer
	}
	length := buffer.Capacity()
	if length < oneToOneTrailerLength+oneToOneMinCapacity {
		return nil, ErrInvalidCapacity
	}
	capacity := length - oneToOneTrailerLength
	if capacity < oneToOneMinCapacity || capacity&(capacity-1) != 0 {
		return nil, ErrInvalidCapacity
	}
	indices := [...]int32{
		capacity + oneToOneTailPositionOffset,
		capacity + oneToOneHeadCachePositionOffset,
		capacity + oneToOneHeadPositionOffset,
		capacity + oneToOneCorrelationCounterOffset,
		capacity + oneToOneConsumerHeartbeatOffset,
	}
	for _, index := range indices {
		if err := buffer.ValidateAlignment(index, 8); err != nil {
			return nil, ErrUnalignedBuffer
		}
	}

	maxMsgLength := int32(0)
	if capacity != oneToOneMinCapacity {
		maxMsgLength = capacity / 8
		if maxMsgLength < oneToOneRecordHeaderLength {
			maxMsgLength = oneToOneRecordHeaderLength
		}
	}
	return &OneToOne{
		buffer:                    buffer,
		capacity:                  capacity,
		maxMsgLength:              maxMsgLength,
		tailPositionIndex:         indices[0],
		headCachePositionIndex:    indices[1],
		headPositionIndex:         indices[2],
		correlationIDCounterIndex: indices[3],
		consumerHeartbeatIndex:    indices[4],
	}, nil
}

func validateWordSize(bits int) error {
	if bits != 64 {
		return ErrUnsupportedArchitecture
	}
	return nil
}

// Capacity returns the size of the data region in bytes.
func (rb *OneToOne) Capacity() int32 { return rb.capacity }

// MaxMsgLength returns the greatest payload length accepted by Write.
func (rb *OneToOne) MaxMsgLength() int32 { return rb.maxMsgLength }

// Buffer returns the underlying data and trailer buffer.
func (rb *OneToOne) Buffer() *atomic.Buffer { return rb.buffer }

// TryClaim reserves a payload region for the sole producer to populate before
// calling Commit or Abort exactly once.
func (rb *OneToOne) TryClaim(msgTypeID, length int32) (int32, error) {
	if msgTypeID < 1 {
		return 0, ErrInvalidMessageType
	}
	if length < 0 {
		return 0, ErrInvalidMessageLength
	}
	if length > rb.maxMsgLength {
		return 0, ErrMessageTooLong
	}

	recordLength := length + oneToOneRecordHeaderLength
	recordIndex := rb.claimCapacity(recordLength)
	if recordIndex == oneToOneInsufficientCapacity {
		return 0, ErrFull
	}
	rb.buffer.PutInt32Ordered(recordIndex, -recordLength)
	rb.buffer.PutInt32(recordIndex+4, msgTypeID)
	return recordIndex + oneToOneRecordHeaderLength, nil
}

// Commit publishes a previously claimed payload to the consumer.
func (rb *OneToOne) Commit(payloadIndex int32) error {
	recordIndex, recordLength, err := rb.claimedRecord(payloadIndex)
	if err != nil {
		return err
	}
	rb.buffer.PutInt32Ordered(recordIndex, -recordLength)
	return nil
}

// Abort publishes a previously claimed payload as padding for the consumer to
// skip.
func (rb *OneToOne) Abort(payloadIndex int32) error {
	recordIndex, recordLength, err := rb.claimedRecord(payloadIndex)
	if err != nil {
		return err
	}
	rb.buffer.PutInt32(recordIndex+4, oneToOnePaddingMsgTypeID)
	rb.buffer.PutInt32Ordered(recordIndex, -recordLength)
	return nil
}

func (rb *OneToOne) claimedRecord(payloadIndex int32) (int32, int32, error) {
	recordIndex := payloadIndex - oneToOneRecordHeaderLength
	if payloadIndex&(oneToOneRecordAlignment-1) != 0 || recordIndex < 0 || recordIndex > rb.capacity-oneToOneRecordHeaderLength {
		return 0, 0, ErrInvalidClaim
	}
	recordLength := rb.buffer.GetInt32(recordIndex)
	if recordLength >= 0 {
		return 0, 0, ErrClaimReleased
	}
	return recordIndex, recordLength, nil
}

// ProducerPosition returns the byte position claimed by the producer.
func (rb *OneToOne) ProducerPosition() int64 {
	return rb.buffer.GetInt64Volatile(rb.tailPositionIndex)
}

// ConsumerPosition returns the byte position released by the consumer.
func (rb *OneToOne) ConsumerPosition() int64 {
	return rb.buffer.GetInt64Volatile(rb.headPositionIndex)
}

// Size returns a stable estimate of occupied bytes clamped to the ring's
// capacity.
func (rb *OneToOne) Size() int64 {
	headAfter := rb.buffer.GetInt64Volatile(rb.headPositionIndex)
	var headBefore, tail int64
	for {
		headBefore = headAfter
		tail = rb.buffer.GetInt64Volatile(rb.tailPositionIndex)
		headAfter = rb.buffer.GetInt64Volatile(rb.headPositionIndex)
		if headAfter == headBefore {
			break
		}
	}
	size := tail - headAfter
	if size < 0 {
		return 0
	}
	if size > int64(rb.capacity) {
		return int64(rb.capacity)
	}
	return size
}

// NextCorrelationID atomically reserves the next monotonically incrementing
// correlation value, with two's-complement wrap matching Agrona.
func (rb *OneToOne) NextCorrelationID() int64 {
	return rb.buffer.GetAndAddInt64(rb.correlationIDCounterIndex, 1)
}

// ConsumerHeartbeatTime returns the last consumer heartbeat value.
func (rb *OneToOne) ConsumerHeartbeatTime() int64 {
	return rb.buffer.GetInt64Volatile(rb.consumerHeartbeatIndex)
}

// SetConsumerHeartbeatTime publishes a consumer heartbeat value.
func (rb *OneToOne) SetConsumerHeartbeatTime(timeMs int64) {
	rb.buffer.PutInt64Ordered(rb.consumerHeartbeatIndex, timeMs)
}

// Unblock is deliberately unsupported for SPSC. An abandoned claim requires
// rebuilding the process-local ring.
func (rb *OneToOne) Unblock() bool { return false }

// Write attempts to append one message. A false, nil result means the ring has
// insufficient capacity. The caller must be the ring's sole producer.
func (rb *OneToOne) Write(msgTypeID int32, src *atomic.Buffer, srcIndex, length int32) (bool, error) {
	if msgTypeID < 1 {
		return false, ErrInvalidMessageType
	}
	if length < 0 {
		return false, ErrInvalidMessageLength
	}
	if length > rb.maxMsgLength {
		return false, ErrMessageTooLong
	}
	if src == nil || src.Ptr() == nil {
		return false, ErrNilSource
	}
	if err := atomic.ValidateRegion(srcIndex, length, src.Capacity()); err != nil {
		return false, ErrInvalidSourceRegion
	}
	if regionsOverlap(
		uintptr(rb.buffer.Ptr()), uintptr(rb.buffer.Ptr())+uintptr(rb.buffer.Capacity()),
		uintptr(src.Ptr())+uintptr(srcIndex), uintptr(src.Ptr())+uintptr(srcIndex)+uintptr(length),
	) {
		return false, ErrSourceOverlap
	}

	recordLength := length + oneToOneRecordHeaderLength
	recordIndex := rb.claimCapacity(recordLength)
	if recordIndex == oneToOneInsufficientCapacity {
		return false, nil
	}

	rb.buffer.PutInt32Ordered(recordIndex, -recordLength)
	rb.buffer.PutBytes(recordIndex+oneToOneRecordHeaderLength, src, srcIndex, length)
	rb.buffer.PutInt32(recordIndex+4, msgTypeID)
	rb.buffer.PutInt32Ordered(recordIndex, recordLength)
	return true, nil
}

func regionsOverlap(firstStart, firstEnd, secondStart, secondEnd uintptr) bool {
	return firstStart < secondEnd && secondStart < firstEnd
}

func (rb *OneToOne) claimCapacity(recordLength int32) int32 {
	alignedRecordLength := alignOneToOne(recordLength)
	requiredCapacity := alignedRecordLength + oneToOneRecordHeaderLength
	mask := rb.capacity - 1

	head := rb.buffer.GetInt64(rb.headCachePositionIndex)
	tail := rb.buffer.GetInt64(rb.tailPositionIndex)
	availableCapacity := rb.capacity - int32(tail-head)
	if requiredCapacity > availableCapacity {
		head = rb.buffer.GetInt64Volatile(rb.headPositionIndex)
		if requiredCapacity > rb.capacity-int32(tail-head) {
			return oneToOneInsufficientCapacity
		}
		rb.buffer.PutInt64(rb.headCachePositionIndex, head)
	}

	recordIndex := int32(tail) & mask
	toBufferEndLength := rb.capacity - recordIndex
	writeIndex := recordIndex
	nextTail := tail + int64(alignedRecordLength)
	padding := int32(0)

	if alignedRecordLength == toBufferEndLength {
		rb.buffer.PutInt64Ordered(rb.tailPositionIndex, nextTail)
		rb.buffer.PutInt64(0, 0)
		return recordIndex
	}
	if requiredCapacity > toBufferEndLength {
		writeIndex = 0
		headIndex := int32(head) & mask
		if requiredCapacity > headIndex {
			head = rb.buffer.GetInt64Volatile(rb.headPositionIndex)
			headIndex = int32(head) & mask
			if requiredCapacity > headIndex {
				writeIndex = oneToOneInsufficientCapacity
				nextTail = tail
			}
			rb.buffer.PutInt64(rb.headCachePositionIndex, head)
		}
		padding = toBufferEndLength
		nextTail += int64(padding)
	}

	rb.buffer.PutInt64Ordered(rb.tailPositionIndex, nextTail)
	if padding != 0 {
		rb.buffer.PutInt64(0, 0)
		rb.buffer.PutInt32Ordered(recordIndex, -padding)
		rb.buffer.PutInt32(recordIndex+4, oneToOnePaddingMsgTypeID)
		rb.buffer.PutInt32Ordered(recordIndex, padding)
	}
	if writeIndex != oneToOneInsufficientCapacity {
		rb.buffer.PutInt64(writeIndex+alignedRecordLength, 0)
	}
	return writeIndex
}

func alignOneToOne(value int32) int32 {
	return (value + oneToOneRecordAlignment - 1) & ^(oneToOneRecordAlignment - 1)
}

// Read delivers up to messageLimit messages from the current contiguous data
// segment. The caller must be the ring's sole consumer.
func (rb *OneToOne) Read(handler Handler, messageLimit int) (messagesRead int) {
	if messageLimit <= 0 {
		return 0
	}
	head := rb.buffer.GetInt64(rb.headPositionIndex)
	headIndex := int32(head) & (rb.capacity - 1)
	contiguousBlockLength := rb.capacity - headIndex
	bytesRead := int32(0)
	defer func() {
		if bytesRead > 0 {
			rb.buffer.PutInt64Ordered(rb.headPositionIndex, head+int64(bytesRead))
		}
	}()

	for bytesRead < contiguousBlockLength && messagesRead < messageLimit {
		recordIndex := headIndex + bytesRead
		recordLength := rb.buffer.GetInt32Volatile(recordIndex)
		if recordLength <= 0 {
			break
		}
		bytesRead += alignOneToOne(recordLength)
		msgTypeID := rb.buffer.GetInt32(recordIndex + 4)
		if msgTypeID == oneToOnePaddingMsgTypeID {
			continue
		}
		handler(msgTypeID, rb.buffer, recordIndex+oneToOneRecordHeaderLength, recordLength-oneToOneRecordHeaderLength)
		messagesRead++
	}
	return messagesRead
}

// ControlledRead delivers messages from one contiguous data segment while the
// handler controls consumption and publication of the consumer position.
func (rb *OneToOne) ControlledRead(handler ControlledHandler, messageLimit int) (messagesRead int) {
	if messageLimit <= 0 {
		return 0
	}
	head := rb.buffer.GetInt64(rb.headPositionIndex)
	headIndex := int32(head) & (rb.capacity - 1)
	contiguousBlockLength := rb.capacity - headIndex
	bytesRead := int32(0)
	defer func() {
		if bytesRead > 0 {
			rb.buffer.PutInt64Ordered(rb.headPositionIndex, head+int64(bytesRead))
		}
	}()

	for bytesRead < contiguousBlockLength && messagesRead < messageLimit {
		recordIndex := headIndex + bytesRead
		recordLength := rb.buffer.GetInt32Volatile(recordIndex)
		if recordLength <= 0 {
			break
		}
		alignedLength := alignOneToOne(recordLength)
		bytesRead += alignedLength
		msgTypeID := rb.buffer.GetInt32(recordIndex + 4)
		if msgTypeID == oneToOnePaddingMsgTypeID {
			continue
		}

		action := handler(msgTypeID, rb.buffer, recordIndex+oneToOneRecordHeaderLength, recordLength-oneToOneRecordHeaderLength)
		switch action {
		case ControlledAbort:
			bytesRead -= alignedLength
			return messagesRead
		case ControlledBreak:
			messagesRead++
			return messagesRead
		case ControlledCommit:
			messagesRead++
			rb.buffer.PutInt64Ordered(rb.headPositionIndex, head+int64(bytesRead))
			head += int64(bytesRead)
			headIndex += bytesRead
			contiguousBlockLength -= bytesRead
			bytesRead = 0
		case ControlledContinue:
			messagesRead++
		default:
			bytesRead -= alignedLength
			panic("invalid controlled action")
		}
	}
	return messagesRead
}
