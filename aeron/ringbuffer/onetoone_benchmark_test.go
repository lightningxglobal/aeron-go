/*
 * Copyright 2026 The aeron-go Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package rb

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	aeronatomic "github.com/lirm/aeron-go/aeron/atomic"
)

const (
	oneToOneBenchmarkTypicalCapacity int32 = 1 << 20
	oneToOneBenchmarkUpperCase       int32 = 16 << 20
)

func benchmarkNoopHandler(int32, *aeronatomic.Buffer, int32, int32) {}

func TestOneToOneSteadyStateOperationsAllocateNothing(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 1024)
	source := sourceBuffer(make([]byte, 64))

	writeReadAllocs := testing.AllocsPerRun(10_000, func() {
		ok, err := ring.Write(1, source, 0, 64)
		if !ok || err != nil {
			panic(fmt.Sprintf("Write() = (%v, %v)", ok, err))
		}
		readOneBenchmarkMessage(ring)
	})
	if writeReadAllocs != 0 {
		t.Fatalf("initialized Write/Read allocations = %f, want 0", writeReadAllocs)
	}

	claimAllocs := testing.AllocsPerRun(10_000, func() {
		index, err := ring.TryClaim(1, 64)
		if err != nil {
			panic(err)
		}
		if err := ring.Commit(index); err != nil {
			panic(err)
		}
		readOneBenchmarkMessage(ring)
	})
	if claimAllocs != 0 {
		t.Fatalf("initialized TryClaim/Commit/Read allocations = %f, want 0", claimAllocs)
	}
}

func BenchmarkOneToOne(b *testing.B) {
	for _, payload := range []int32{8, 64, oneToOneBenchmarkTypicalCapacity / 8} {
		payload := payload
		b.Run(fmt.Sprintf("ProducerOnly/payload_%d", payload), func(b *testing.B) {
			benchmarkOneToOneProducerOnly(b, oneToOneBenchmarkTypicalCapacity, payload)
		})
		b.Run(fmt.Sprintf("ConsumerOnly/payload_%d", payload), func(b *testing.B) {
			benchmarkOneToOneConsumerOnly(b, oneToOneBenchmarkTypicalCapacity, payload)
		})
		b.Run(fmt.Sprintf("SteadyState/payload_%d", payload), func(b *testing.B) {
			benchmarkOneToOneSteadyState(b, oneToOneBenchmarkTypicalCapacity, payload, false)
		})
		b.Run(fmt.Sprintf("ClaimCommit/payload_%d", payload), func(b *testing.B) {
			benchmarkOneToOneSteadyState(b, oneToOneBenchmarkTypicalCapacity, payload, true)
		})
	}

	for _, tc := range []struct {
		name     string
		capacity int32
		payload  int32
	}{
		{name: "minimum", capacity: oneToOneMinCapacity, payload: 0},
		{name: "typical", capacity: oneToOneBenchmarkTypicalCapacity, payload: 64},
		{name: "upper_case", capacity: oneToOneBenchmarkUpperCase, payload: 64},
	} {
		tc := tc
		b.Run("Capacity/"+tc.name, func(b *testing.B) {
			benchmarkOneToOneProducerOnly(b, tc.capacity, tc.payload)
		})
	}

	b.Run("FullRecovery", benchmarkOneToOneFullRecovery)
}

func benchmarkOneToOneProducerOnly(b *testing.B, capacity, payload int32) {
	ring := newOneToOneForBenchmark(b, capacity)
	source := oneToOneBenchmarkSource(payload)
	b.ReportAllocs()
	b.SetBytes(int64(payload))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ok, err := ring.Write(1, source, 0, payload)
		if !ok || err != nil {
			b.Fatalf("Write() = (%v, %v)", ok, err)
		}
		// Simulate an immediately caught-up consumer without timing its handler.
		ring.buffer.PutInt64Ordered(ring.headPositionIndex, ring.ProducerPosition())
	}
}

func benchmarkOneToOneConsumerOnly(b *testing.B, capacity, payload int32) {
	ring := newOneToOneForBenchmark(b, capacity)
	source := oneToOneBenchmarkSource(payload)
	ok, err := ring.Write(1, source, 0, payload)
	if !ok || err != nil {
		b.Fatalf("fixture Write() = (%v, %v)", ok, err)
	}
	recordLength := payload + oneToOneRecordHeaderLength
	b.ReportAllocs()
	b.SetBytes(int64(payload))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if ring.Read(benchmarkNoopHandler, 1) != 1 {
			b.Fatal("fixture message was not consumed")
		}
		// Re-arm the same immutable fixture. This reset is included in ns/op so
		// the benchmark stays bounded even when one maximum-sized record fits.
		ring.buffer.PutInt32(4, 1)
		ring.buffer.PutInt32Ordered(0, recordLength)
		ring.buffer.PutInt64Ordered(ring.headPositionIndex, 0)
	}
}

func oneToOneBenchmarkSource(payload int32) *aeronatomic.Buffer {
	length := payload
	if length == 0 {
		length = 1
	}
	return sourceBuffer(make([]byte, length))
}

func benchmarkOneToOneSteadyState(b *testing.B, capacity, payload int32, claim bool) {
	ring := newOneToOneForBenchmark(b, capacity)
	source := sourceBuffer(make([]byte, payload))
	var consumed atomic.Int64
	done := make(chan struct{})
	go func() {
		for consumed.Load() < int64(b.N) {
			if n := ring.Read(benchmarkNoopHandler, 64); n != 0 {
				consumed.Add(int64(n))
			} else {
				runtime.Gosched()
			}
		}
		close(done)
	}()
	b.ReportAllocs()
	b.SetBytes(int64(payload))
	b.ResetTimer()
	for sent := 0; sent < b.N; {
		if claim {
			index, err := ring.TryClaim(1, payload)
			if err == ErrFull {
				continue
			}
			if err != nil {
				b.Fatal(err)
			}
			if err := ring.Commit(index); err != nil {
				b.Fatal(err)
			}
			sent++
			continue
		}
		ok, err := ring.Write(1, source, 0, payload)
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			sent++
		}
	}
	<-done
}

func benchmarkOneToOneFullRecovery(b *testing.B) {
	ring := newOneToOneForBenchmark(b, 1024)
	source := sourceBuffer(make([]byte, 64))
	for {
		ok, err := ring.Write(1, source, 0, 64)
		if err != nil {
			b.Fatal(err)
		}
		if !ok {
			break
		}
	}
	b.ReportAllocs()
	b.SetBytes(64)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for {
			readOneBenchmarkMessage(ring)
			ok, err := ring.Write(1, source, 0, 64)
			if err != nil {
				b.Fatal(err)
			}
			if ok {
				break
			}
		}
	}
}

func readOneBenchmarkMessage(ring *OneToOne) {
	for ring.Read(benchmarkNoopHandler, 1) == 0 {
	}
}

func newOneToOneForBenchmark(b *testing.B, capacity int32) *OneToOne {
	b.Helper()
	backing := make([]byte, capacity+oneToOneTrailerLength)
	ring, err := NewOneToOne(aeronatomic.MakeBuffer(backing))
	if err != nil {
		b.Fatalf("NewOneToOne(capacity=%d): %v", capacity, err)
	}
	return ring
}
