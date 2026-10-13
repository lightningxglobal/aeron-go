/*
Copyright 2026 The aeron-go Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package rb

import (
	"errors"
	"math"
	"strconv"
	"testing"
	"unsafe"

	"github.com/lirm/aeron-go/aeron/atomic"
)

func newOneToOneForTest(t *testing.T, capacity int32) (*OneToOne, []byte) {
	t.Helper()
	backing := make([]byte, capacity+oneToOneTrailerLength)
	ring, err := NewOneToOne(atomic.MakeBuffer(backing))
	if err != nil {
		t.Fatalf("NewOneToOne(capacity=%d): %v", capacity, err)
	}
	return ring, backing
}

func sourceBuffer(bytes []byte) *atomic.Buffer {
	return atomic.MakeBuffer(bytes)
}

func TestOneToOneTrailerLengthMatchesConstruction(t *testing.T) {
	const dataCapacity int32 = 1024
	backing := make([]byte, dataCapacity+OneToOneTrailerLength())
	ring, err := NewOneToOne(atomic.MakeBuffer(backing))
	if err != nil {
		t.Fatalf("construct one-to-one ring: %v", err)
	}
	if got := ring.Capacity(); got != dataCapacity {
		t.Fatalf("capacity = %d, want %d", got, dataCapacity)
	}
}

func TestOneToOneConstructorRejectsInvalidBuffers(t *testing.T) {
	if _, err := NewOneToOne(nil); !errors.Is(err, ErrNilBuffer) {
		t.Fatalf("nil buffer error = %v, want %v", err, ErrNilBuffer)
	}

	nilBacking := atomic.MakeBuffer(unsafe.Pointer(nil), int32(oneToOneMinCapacity+oneToOneTrailerLength))
	if _, err := NewOneToOne(nilBacking); !errors.Is(err, ErrNilBuffer) {
		t.Fatalf("nil backing error = %v, want %v", err, ErrNilBuffer)
	}

	tests := []struct {
		name   string
		length int32
	}{
		{name: "less than trailer", length: oneToOneTrailerLength - 1},
		{name: "data below minimum", length: oneToOneTrailerLength + oneToOneMinCapacity/2},
		{name: "data capacity not power of two", length: oneToOneTrailerLength + 24},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backing := make([]byte, tt.length)
			if _, err := NewOneToOne(atomic.MakeBuffer(backing)); !errors.Is(err, ErrInvalidCapacity) {
				t.Fatalf("NewOneToOne(length=%d) error = %v, want %v", tt.length, err, ErrInvalidCapacity)
			}
		})
	}

	backing := make([]byte, oneToOneMinCapacity+oneToOneTrailerLength+1)
	misaligned := atomic.MakeBuffer(
		unsafe.Pointer(uintptr(unsafe.Pointer(&backing[0]))+1),
		int32(len(backing)-1),
	)
	if _, err := NewOneToOne(misaligned); !errors.Is(err, ErrUnalignedBuffer) {
		t.Fatalf("misaligned backing error = %v, want %v", err, ErrUnalignedBuffer)
	}
}

func TestOneToOneConstructorUsesAgronaLayout(t *testing.T) {
	tests := []struct {
		capacity int32
		maxMsg   int32
	}{
		{capacity: 16, maxMsg: 0},
		{capacity: 64, maxMsg: 8},
		{capacity: 1024, maxMsg: 128},
	}
	for _, tt := range tests {
		t.Run(strconv.Itoa(int(tt.capacity)), func(t *testing.T) {
			ring, backing := newOneToOneForTest(t, tt.capacity)
			if got := ring.Capacity(); got != tt.capacity {
				t.Fatalf("Capacity() = %d, want %d", got, tt.capacity)
			}
			if got := ring.MaxMsgLength(); got != tt.maxMsg {
				t.Fatalf("MaxMsgLength() = %d, want %d", got, tt.maxMsg)
			}
			if ring.Buffer().Ptr() != unsafe.Pointer(&backing[0]) {
				t.Fatal("Buffer() did not return the constructor buffer")
			}

			indices := []int32{
				ring.tailPositionIndex,
				ring.headCachePositionIndex,
				ring.headPositionIndex,
				ring.correlationIDCounterIndex,
				ring.consumerHeartbeatIndex,
			}
			wantOffsets := []int32{128, 256, 384, 512, 640}
			for i := range indices {
				if want := tt.capacity + wantOffsets[i]; indices[i] != want {
					t.Fatalf("trailer index %d = %d, want %d", i, indices[i], want)
				}
				if (uintptr(ring.Buffer().Ptr())+uintptr(indices[i]))&7 != 0 {
					t.Fatalf("trailer index %d is not 8-byte aligned", indices[i])
				}
			}
		})
	}
}

func TestOneToOneValidateWordSize(t *testing.T) {
	if err := validateWordSize(32); !errors.Is(err, ErrUnsupportedArchitecture) {
		t.Fatalf("validateWordSize(32) = %v, want %v", err, ErrUnsupportedArchitecture)
	}
	if err := validateWordSize(64); err != nil {
		t.Fatalf("validateWordSize(64) = %v, want nil", err)
	}
}

func TestOneToOneWriteRejectsInvalidArguments(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	srcBytes := []byte("123456789")
	src := sourceBuffer(srcBytes)
	tests := []struct {
		name      string
		msgTypeID int32
		src       *atomic.Buffer
		index     int32
		length    int32
		want      error
	}{
		{name: "zero type", msgTypeID: 0, src: src, length: 1, want: ErrInvalidMessageType},
		{name: "negative type", msgTypeID: -1, src: src, length: 1, want: ErrInvalidMessageType},
		{name: "nil source", msgTypeID: 1, length: 0, want: ErrNilSource},
		{name: "nil backing", msgTypeID: 1, src: atomic.MakeBuffer(unsafe.Pointer(nil), int32(1)), length: 1, want: ErrNilSource},
		{name: "negative index", msgTypeID: 1, src: src, index: -1, length: 1, want: ErrInvalidSourceRegion},
		{name: "negative length", msgTypeID: 1, src: src, length: -1, want: ErrInvalidMessageLength},
		{name: "source overflow", msgTypeID: 1, src: src, index: 8, length: 2, want: ErrInvalidSourceRegion},
		{name: "over max", msgTypeID: 1, src: src, length: 9, want: ErrMessageTooLong},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ok, err := ring.Write(tt.msgTypeID, tt.src, tt.index, tt.length)
			if ok || !errors.Is(err, tt.want) {
				t.Fatalf("Write() = (%v, %v), want (false, %v)", ok, err, tt.want)
			}
		})
	}
}

func TestOneToOneWriteRejectsOverlappingSource(t *testing.T) {
	ring, backing := newOneToOneForTest(t, 64)
	src := atomic.MakeBuffer(
		unsafe.Pointer(uintptr(unsafe.Pointer(&backing[0]))+uintptr(ring.Capacity()+32)),
		int32(16),
	)
	if ok, err := ring.Write(1, src, 0, 1); ok || !errors.Is(err, ErrSourceOverlap) {
		t.Fatalf("Write(overlap) = (%v, %v), want (false, %v)", ok, err, ErrSourceOverlap)
	}
}

func TestOneToOneWriteReadFIFOAndLimits(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))

	if ok, err := ring.Write(7, src, 0, 0); !ok || err != nil {
		t.Fatalf("zero-payload Write() = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := ring.Write(8, src, 0, 8); !ok || err != nil {
		t.Fatalf("Write() = (%v, %v), want (true, nil)", ok, err)
	}

	if got := ring.Read(nil, 0); got != 0 {
		t.Fatalf("Read(nil, 0) = %d, want 0", got)
	}
	var types []int32
	var payloads []string
	handler := func(msgTypeID int32, buffer *atomic.Buffer, index, length int32) {
		types = append(types, msgTypeID)
		bytes := make([]byte, length)
		buffer.GetBytes(index, bytes)
		payloads = append(payloads, string(bytes))
	}
	if got := ring.Read(handler, 1); got != 1 {
		t.Fatalf("first Read() = %d, want 1", got)
	}
	if got := ring.Read(handler, 10); got != 1 {
		t.Fatalf("second Read() = %d, want 1", got)
	}
	if len(types) != 2 || types[0] != 7 || types[1] != 8 || payloads[0] != "" || payloads[1] != "abcdefgh" {
		t.Fatalf("delivered types=%v payloads=%q", types, payloads)
	}
	if got := ring.Read(nil, 1); got != 0 {
		t.Fatalf("empty Read(nil, 1) = %d, want 0", got)
	}
}

func TestOneToOneNilHandlerPanicsOnlyForDeliverableMessage(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	if got := ring.Read(nil, 1); got != 0 {
		t.Fatalf("empty Read(nil, 1) = %d, want 0", got)
	}
	if ok, err := ring.Write(1, sourceBuffer([]byte{1}), 0, 1); !ok || err != nil {
		t.Fatalf("Write() = (%v, %v)", ok, err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("Read(nil, 1) did not panic for a deliverable message")
		}
	}()
	ring.Read(nil, 1)
}

func TestOneToOneFullPreservesUnreadRecordsAndRecoversAfterRead(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))
	for i := int32(1); i <= 3; i++ {
		if ok, err := ring.Write(i, src, 0, 8); !ok || err != nil {
			t.Fatalf("Write(%d) = (%v, %v)", i, ok, err)
		}
	}
	if ok, err := ring.Write(4, src, 0, 8); ok || err != nil {
		t.Fatalf("full Write() = (%v, %v), want (false, nil)", ok, err)
	}
	var got []int32
	if read := ring.Read(func(msgTypeID int32, _ *atomic.Buffer, _, _ int32) { got = append(got, msgTypeID) }, 2); read != 2 {
		t.Fatalf("Read() = %d, want 2", read)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("unread records changed: got %v", got)
	}
	if read := ring.Read(func(msgTypeID int32, _ *atomic.Buffer, _, _ int32) { got = append(got, msgTypeID) }, 1); read != 1 {
		t.Fatalf("final unread Read() = %d, want 1", read)
	}
	if len(got) != 3 || got[2] != 3 {
		t.Fatalf("final unread record changed: got %v", got)
	}
	if ok, err := ring.Write(4, src, 0, 8); !ok || err != nil {
		t.Fatalf("Write after consume = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestOneToOneExactEndPrezerosStartHeader(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))
	ring.Buffer().PutInt64(0, math.MaxInt64)
	ring.Buffer().PutInt64(ring.tailPositionIndex, 48)
	ring.Buffer().PutInt64(ring.headCachePositionIndex, 48)
	ring.Buffer().PutInt64(ring.headPositionIndex, 48)

	if ok, err := ring.Write(1, src, 0, 8); !ok || err != nil {
		t.Fatalf("exact-end Write() = (%v, %v)", ok, err)
	}
	if got := ring.Buffer().GetInt64(0); got != 0 {
		t.Fatalf("start header = %d, want pre-zeroed 0", got)
	}
	if got := ring.Buffer().GetInt64Volatile(ring.tailPositionIndex); got != 64 {
		t.Fatalf("tail = %d, want 64", got)
	}
}

func TestOneToOneWrapPublishesPaddingAndReadsStartNextCall(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))
	ring.Buffer().PutInt64(ring.tailPositionIndex, 56)
	ring.Buffer().PutInt64(ring.headCachePositionIndex, 56)
	ring.Buffer().PutInt64(ring.headPositionIndex, 56)

	if ok, err := ring.Write(9, src, 0, 8); !ok || err != nil {
		t.Fatalf("wrap Write() = (%v, %v)", ok, err)
	}
	if got := ring.Buffer().GetInt32Volatile(56); got != 8 {
		t.Fatalf("padding length = %d, want 8", got)
	}
	if got := ring.Buffer().GetInt32(60); got != oneToOnePaddingMsgTypeID {
		t.Fatalf("padding type = %d, want %d", got, oneToOnePaddingMsgTypeID)
	}
	called := 0
	handler := func(_ int32, _ *atomic.Buffer, _, _ int32) { called++ }
	if got := ring.Read(handler, 10); got != 0 || called != 0 {
		t.Fatalf("padding Read() = %d, called=%d, want 0,0", got, called)
	}
	if got := ring.Read(handler, 10); got != 1 || called != 1 {
		t.Fatalf("start Read() = %d, called=%d, want 1,1", got, called)
	}
}

func TestOneToOneWrapCanPublishPaddingThenReportFull(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))
	ring.Buffer().PutInt64(ring.tailPositionIndex, 56)
	ring.Buffer().PutInt64(ring.headCachePositionIndex, 64)
	ring.Buffer().PutInt64(ring.headPositionIndex, 64)

	if ok, err := ring.Write(1, src, 0, 8); ok || err != nil {
		t.Fatalf("Write() = (%v, %v), want (false, nil)", ok, err)
	}
	if got := ring.Buffer().GetInt32Volatile(56); got != 8 {
		t.Fatalf("padding length = %d, want 8", got)
	}
	if got := ring.Buffer().GetInt64Volatile(ring.tailPositionIndex); got != 64 {
		t.Fatalf("tail = %d, want padding-only 64", got)
	}
	if ok, err := ring.Write(1, src, 0, 8); !ok || err != nil {
		t.Fatalf("second Write() = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestOneToOnePrezeroPreventsGhostMessagesAcrossWraps(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))
	var want, got []int32
	for round := int32(0); round < 4; round++ {
		for {
			id := round*10 + int32(len(want)) + 1
			ok, err := ring.Write(id, src, 0, 8)
			if err != nil {
				t.Fatalf("Write() error: %v", err)
			}
			if !ok {
				break
			}
			want = append(want, id)
		}
		ring.Read(func(id int32, _ *atomic.Buffer, _, _ int32) { got = append(got, id) }, math.MaxInt)
		ring.Read(func(id int32, _ *atomic.Buffer, _, _ int32) { got = append(got, id) }, math.MaxInt)
	}
	if len(got) != len(want) {
		t.Fatalf("delivered %d messages, wrote %d (ghost or missing): got=%v want=%v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("message %d = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestOneToOneNearMaxInt64PositionsUseMaskedIndex(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	position := int64(math.MaxInt64 - 15) // low bits select index 48
	ring.Buffer().PutInt64(ring.tailPositionIndex, position)
	ring.Buffer().PutInt64(ring.headCachePositionIndex, position)
	ring.Buffer().PutInt64(ring.headPositionIndex, position)
	if ok, err := ring.Write(1, sourceBuffer([]byte("abcdefgh")), 0, 8); !ok || err != nil {
		t.Fatalf("Write near MaxInt64 = (%v, %v)", ok, err)
	}
	if got := ring.Buffer().GetInt32Volatile(48); got != 16 {
		t.Fatalf("record length at masked index = %d, want 16", got)
	}
}

func TestOneToOneWriteReadAllocateZeroAfterInitialization(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	src := sourceBuffer([]byte("abcdefgh"))
	handler := func(_ int32, _ *atomic.Buffer, _, _ int32) {}
	allocs := testing.AllocsPerRun(1000, func() {
		ok, err := ring.Write(1, src, 0, 8)
		if !ok || err != nil {
			panic("write failed")
		}
		if ring.Read(handler, 1) != 1 {
			panic("read failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("Write+Read allocations = %f, want 0", allocs)
	}
}
