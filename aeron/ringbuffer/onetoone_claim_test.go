/*
 * Copyright 2026 The aeron-go Authors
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
	"math"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
)

func TestOneToOneClaimCommitAndAbortLifecycle(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)

	committed, err := ring.TryClaim(7, 8)
	if err != nil {
		t.Fatalf("TryClaim(commit): %v", err)
	}
	ring.Buffer().PutInt64(committed, 0x0102030405060708)
	aborted, err := ring.TryClaim(8, 8)
	if err != nil {
		t.Fatalf("TryClaim(abort): %v", err)
	}
	if err := ring.Commit(committed); err != nil {
		t.Fatalf("Commit(): %v", err)
	}
	if err := ring.Abort(aborted); err != nil {
		t.Fatalf("Abort(): %v", err)
	}

	called := 0
	if got := ring.Read(func(msgTypeID int32, buffer *atomic.Buffer, index, length int32) {
		called++
		if msgTypeID != 7 || length != 8 || buffer.GetInt64(index) != 0x0102030405060708 {
			t.Fatalf("message=(type=%d length=%d payload=%x)", msgTypeID, length, buffer.GetInt64(index))
		}
	}, 10); got != 1 || called != 1 {
		t.Fatalf("Read()=%d called=%d, want 1,1", got, called)
	}
	if got := ring.ConsumerPosition(); got != 32 {
		t.Fatalf("ConsumerPosition()=%d, want 32", got)
	}
}

func TestOneToOneIncompleteAndOutOfOrderClaims(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	first, err := ring.TryClaim(1, 8)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ring.TryClaim(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	ring.Buffer().PutInt64(second, 2)
	if err := ring.Commit(second); err != nil {
		t.Fatal(err)
	}
	if got := ring.Read(func(int32, *atomic.Buffer, int32, int32) { t.Fatal("incomplete first claim delivered") }, 10); got != 0 {
		t.Fatalf("Read()=%d, want 0", got)
	}
	ring.Buffer().PutInt64(first, 1)
	if err := ring.Commit(first); err != nil {
		t.Fatal(err)
	}
	var values []int64
	if got := ring.Read(func(_ int32, buffer *atomic.Buffer, index, _ int32) {
		values = append(values, buffer.GetInt64(index))
	}, 10); got != 2 || len(values) != 2 || values[0] != 1 || values[1] != 2 {
		t.Fatalf("Read()=%d values=%v, want 2 [1 2]", got, values)
	}
}

func TestOneToOneClaimRejectsInvalidArgumentsAndRepeatedCompletion(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	if _, err := ring.TryClaim(0, 1); !errors.Is(err, ErrInvalidMessageType) {
		t.Fatalf("TryClaim(type)=%v", err)
	}
	if _, err := ring.TryClaim(1, -1); !errors.Is(err, ErrInvalidMessageLength) {
		t.Fatalf("TryClaim(length)=%v", err)
	}
	if _, err := ring.TryClaim(1, ring.MaxMsgLength()+1); !errors.Is(err, ErrMessageTooLong) {
		t.Fatalf("TryClaim(long)=%v", err)
	}

	index, err := ring.TryClaim(1, 8)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []int32{-1, 0, 9, ring.Capacity() + oneToOneRecordHeaderLength} {
		if err := ring.Commit(invalid); !errors.Is(err, ErrInvalidClaim) {
			t.Fatalf("Commit(%d)=%v, want ErrInvalidClaim", invalid, err)
		}
	}
	if err := ring.Commit(index); err != nil {
		t.Fatal(err)
	}
	if err := ring.Commit(index); !errors.Is(err, ErrClaimReleased) {
		t.Fatalf("second Commit()=%v, want ErrClaimReleased", err)
	}
	if err := ring.Abort(index); !errors.Is(err, ErrClaimReleased) {
		t.Fatalf("Abort(committed)=%v, want ErrClaimReleased", err)
	}

	index, err = ring.TryClaim(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := ring.Abort(index); err != nil {
		t.Fatal(err)
	}
	if err := ring.Abort(index); !errors.Is(err, ErrClaimReleased) {
		t.Fatalf("second Abort()=%v, want ErrClaimReleased", err)
	}
}

func TestOneToOneClaimFullAndUnblockFailClosed(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	for i := 0; i < 3; i++ {
		index, err := ring.TryClaim(1, 8)
		if err != nil {
			t.Fatalf("TryClaim(%d): %v", i, err)
		}
		if err := ring.Commit(index); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ring.TryClaim(1, 8); !errors.Is(err, ErrFull) {
		t.Fatalf("full TryClaim()=%v, want ErrFull", err)
	}
	if ring.Unblock() {
		t.Fatal("Unblock()=true, want false")
	}
}

func TestOneToOnePositionsSizeCorrelationAndHeartbeat(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	if ring.ProducerPosition() != 0 || ring.ConsumerPosition() != 0 || ring.Size() != 0 {
		t.Fatalf("initial positions producer=%d consumer=%d size=%d", ring.ProducerPosition(), ring.ConsumerPosition(), ring.Size())
	}
	index, err := ring.TryClaim(1, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := ring.Commit(index); err != nil {
		t.Fatal(err)
	}
	if ring.ProducerPosition() != 16 || ring.ConsumerPosition() != 0 || ring.Size() != 16 {
		t.Fatalf("claimed positions producer=%d consumer=%d size=%d", ring.ProducerPosition(), ring.ConsumerPosition(), ring.Size())
	}
	ring.Read(func(int32, *atomic.Buffer, int32, int32) {}, 1)
	if ring.ConsumerPosition() != 16 || ring.Size() != 0 {
		t.Fatalf("consumed consumer=%d size=%d", ring.ConsumerPosition(), ring.Size())
	}

	ring.Buffer().PutInt64(ring.correlationIDCounterIndex, math.MaxInt64)
	if got := ring.NextCorrelationID(); got != math.MaxInt64 {
		t.Fatalf("NextCorrelationID()=%d, want MaxInt64", got)
	}
	if got := ring.NextCorrelationID(); got != math.MinInt64 {
		t.Fatalf("overflow NextCorrelationID()=%d, want MinInt64", got)
	}
	ring.SetConsumerHeartbeatTime(123456789)
	if got := ring.ConsumerHeartbeatTime(); got != 123456789 {
		t.Fatalf("ConsumerHeartbeatTime()=%d", got)
	}

	ring.Buffer().PutInt64(ring.headPositionIndex, 100)
	ring.Buffer().PutInt64(ring.tailPositionIndex, 99)
	if got := ring.Size(); got != 0 {
		t.Fatalf("negative Size()=%d, want 0", got)
	}
	ring.Buffer().PutInt64(ring.headPositionIndex, math.MaxInt64-32)
	ring.Buffer().PutInt64(ring.tailPositionIndex, math.MinInt64+31)
	if got := ring.Size(); got != 64 {
		t.Fatalf("overflow Size()=%d, want 64", got)
	}
}

func writeClaimTestMessages(t *testing.T, ring *OneToOne, count int) {
	t.Helper()
	src := sourceBuffer([]byte("abcdefgh"))
	for i := 0; i < count; i++ {
		if ok, err := ring.Write(int32(i+1), src, 0, 8); !ok || err != nil {
			t.Fatalf("Write(%d)=(%v,%v)", i, ok, err)
		}
	}
}

func TestOneToOneControlledReadActions(t *testing.T) {
	t.Run("zero value aborts current message", func(t *testing.T) {
		ring, _ := newOneToOneForTest(t, 64)
		writeClaimTestMessages(t, ring, 2)
		if got := ring.ControlledRead(func(int32, *atomic.Buffer, int32, int32) ControlledAction {
			return ControlledAction(0)
		}, 10); got != 0 || ring.ConsumerPosition() != 0 {
			t.Fatalf("ControlledRead()=%d consumer=%d", got, ring.ConsumerPosition())
		}
	})

	t.Run("break consumes current and stops", func(t *testing.T) {
		ring, _ := newOneToOneForTest(t, 64)
		writeClaimTestMessages(t, ring, 2)
		if got := ring.ControlledRead(func(int32, *atomic.Buffer, int32, int32) ControlledAction {
			return ControlledBreak
		}, 10); got != 1 || ring.ConsumerPosition() != 16 {
			t.Fatalf("ControlledRead()=%d consumer=%d", got, ring.ConsumerPosition())
		}
	})

	t.Run("commit publishes head immediately then continues", func(t *testing.T) {
		ring, _ := newOneToOneForTest(t, 64)
		writeClaimTestMessages(t, ring, 2)
		calls := 0
		if got := ring.ControlledRead(func(_ int32, _ *atomic.Buffer, _, _ int32) ControlledAction {
			calls++
			if calls == 1 {
				return ControlledCommit
			}
			if position := ring.ConsumerPosition(); position != 16 {
				t.Fatalf("head before second callback=%d, want 16", position)
			}
			return ControlledContinue
		}, 10); got != 2 || ring.ConsumerPosition() != 32 {
			t.Fatalf("ControlledRead()=%d consumer=%d", got, ring.ConsumerPosition())
		}
	})

	t.Run("continue batches head update", func(t *testing.T) {
		ring, _ := newOneToOneForTest(t, 64)
		writeClaimTestMessages(t, ring, 2)
		calls := 0
		if got := ring.ControlledRead(func(_ int32, _ *atomic.Buffer, _, _ int32) ControlledAction {
			calls++
			if position := ring.ConsumerPosition(); position != 0 {
				t.Fatalf("head during callback %d=%d, want 0", calls, position)
			}
			return ControlledContinue
		}, 10); got != 2 || ring.ConsumerPosition() != 32 {
			t.Fatalf("ControlledRead()=%d consumer=%d", got, ring.ConsumerPosition())
		}
	})
}

func TestOneToOneControlledReadLimitAndPadding(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	writeClaimTestMessages(t, ring, 1)
	if got := ring.ControlledRead(nil, 0); got != 0 || ring.ConsumerPosition() != 0 {
		t.Fatalf("ControlledRead(nil,0)=%d consumer=%d", got, ring.ConsumerPosition())
	}
	if got := ring.ControlledRead(func(int32, *atomic.Buffer, int32, int32) ControlledAction {
		return ControlledContinue
	}, 1); got != 1 {
		t.Fatalf("ControlledRead(limit=1)=%d", got)
	}

	index, err := ring.TryClaim(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := ring.Abort(index); err != nil {
		t.Fatal(err)
	}
	if got := ring.ControlledRead(func(int32, *atomic.Buffer, int32, int32) ControlledAction {
		t.Fatal("padding delivered")
		return ControlledContinue
	}, 1); got != 0 || ring.ConsumerPosition() != 32 {
		t.Fatalf("padding ControlledRead()=%d consumer=%d", got, ring.ConsumerPosition())
	}
}

func TestOneToOneControlledReadInvalidActionPreservesCurrent(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	writeClaimTestMessages(t, ring, 3)
	calls := 0
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("invalid action did not panic")
			}
		}()
		ring.ControlledRead(func(int32, *atomic.Buffer, int32, int32) ControlledAction {
			calls++
			if calls == 1 {
				return ControlledContinue
			}
			return ControlledAction(99)
		}, 10)
	}()
	if got := ring.ConsumerPosition(); got != 16 {
		t.Fatalf("consumer after invalid action=%d, want 16", got)
	}
	var types []int32
	if got := ring.Read(func(msgTypeID int32, _ *atomic.Buffer, _, _ int32) {
		types = append(types, msgTypeID)
	}, 10); got != 2 || len(types) != 2 || types[0] != 2 || types[1] != 3 {
		t.Fatalf("Read()=%d types=%v", got, types)
	}
}

func TestOneToOneControlledHandlerPanicConsumesScannedCurrent(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	writeClaimTestMessages(t, ring, 2)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("handler panic was swallowed")
			}
		}()
		ring.ControlledRead(func(int32, *atomic.Buffer, int32, int32) ControlledAction {
			panic("handler")
		}, 10)
	}()
	if got := ring.ConsumerPosition(); got != 16 {
		t.Fatalf("consumer after handler panic=%d, want 16", got)
	}
}

func TestOneToOneReadHandlerPanicConsumesScannedCurrent(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 64)
	writeClaimTestMessages(t, ring, 2)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("handler panic was swallowed")
			}
		}()
		ring.Read(func(int32, *atomic.Buffer, int32, int32) {
			panic("handler")
		}, 10)
	}()
	if got := ring.ConsumerPosition(); got != 16 {
		t.Fatalf("consumer after handler panic=%d, want 16", got)
	}
}

func TestOneToOneClaimCommitHasNoSteadyStateAllocations(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 1<<16)
	handler := func(int32, *atomic.Buffer, int32, int32) {}
	var operationErr error
	allocs := testing.AllocsPerRun(1000, func() {
		index, err := ring.TryClaim(1, 8)
		if err != nil {
			operationErr = err
			return
		}
		ring.Buffer().PutInt64(index, 1)
		if err = ring.Commit(index); err != nil {
			operationErr = err
			return
		}
		if ring.Read(handler, 1) != 1 {
			operationErr = errors.New("claim was not readable")
		}
	})
	if operationErr != nil {
		t.Fatal(operationErr)
	}
	if allocs != 0 {
		t.Fatalf("TryClaim/Commit/Read allocations=%f, want 0", allocs)
	}
}
