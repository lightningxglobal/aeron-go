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
	"fmt"
	"runtime"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
)

const oneToOneConcurrentMessages int64 = 3_000_000

type oneToOneConcurrentResult struct {
	role string
	err  error
}

func concurrentPayloadLength(sequence int64) int32 {
	return 16 + int32(sequence&7)*8
}

func concurrentPayloadWord(sequence int64, word int32) int64 {
	return sequence ^ (int64(word) * 0x1f123bb5)
}

func fillConcurrentPayload(buffer *atomic.Buffer, index, length int32, sequence int64) {
	buffer.PutInt64(index, sequence)
	buffer.PutInt64(index+8, sequence^int64(length)^0x5a5a5a5a)
	for offset := int32(16); offset < length; offset += 8 {
		buffer.PutInt64(index+offset, concurrentPayloadWord(sequence, offset/8))
	}
}

func verifyConcurrentPayload(buffer *atomic.Buffer, index, length int32, sequence int64) error {
	if want := concurrentPayloadLength(sequence); length != want {
		return fmt.Errorf("sequence %d length=%d want=%d", sequence, length, want)
	}
	if got := buffer.GetInt64(index); got != sequence {
		return fmt.Errorf("sequence field=%d want=%d", got, sequence)
	}
	if got, want := buffer.GetInt64(index+8), sequence^int64(length)^0x5a5a5a5a; got != want {
		return fmt.Errorf("sequence %d checksum=%x want=%x", sequence, got, want)
	}
	for offset := int32(16); offset < length; offset += 8 {
		if got, want := buffer.GetInt64(index+offset), concurrentPayloadWord(sequence, offset/8); got != want {
			return fmt.Errorf("sequence %d word %d=%x want=%x", sequence, offset/8, got, want)
		}
	}
	return nil
}

func awaitConcurrentResults(t *testing.T, results <-chan oneToOneConcurrentResult) {
	t.Helper()
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err != nil {
			t.Errorf("%s: %v", result.role, result.err)
		}
	}
}

func TestOneToOneConcurrentWriteRead(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 1<<16)
	sourceBytes := make([]byte, 72)
	source := sourceBuffer(sourceBytes)
	prefilled := int64(0)
	for ; prefilled < oneToOneConcurrentMessages; prefilled++ {
		length := concurrentPayloadLength(prefilled)
		fillConcurrentPayload(source, 0, length, prefilled)
		ok, err := ring.Write(1, source, 0, length)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
	}
	if prefilled == 0 || prefilled == oneToOneConcurrentMessages {
		t.Fatalf("deterministic prefill=%d did not reach full", prefilled)
	}
	start := make(chan struct{})
	results := make(chan oneToOneConcurrentResult, 2)

	go func() {
		<-start
		for sequence := prefilled; sequence < oneToOneConcurrentMessages; sequence++ {
			length := concurrentPayloadLength(sequence)
			fillConcurrentPayload(source, 0, length, sequence)
			for {
				ok, err := ring.Write(1, source, 0, length)
				if err != nil {
					results <- oneToOneConcurrentResult{role: "producer", err: err}
					return
				}
				if ok {
					break
				}
				runtime.Gosched()
			}
		}
		results <- oneToOneConcurrentResult{role: "producer"}
	}()

	go func() {
		<-start
		expected := int64(0)
		var verifyErr error
		handler := func(_ int32, buffer *atomic.Buffer, index, length int32) {
			if verifyErr == nil {
				verifyErr = verifyConcurrentPayload(buffer, index, length, expected)
			}
			expected++
		}
		for expected < oneToOneConcurrentMessages && verifyErr == nil {
			if ring.Read(handler, 64) == 0 {
				runtime.Gosched()
			}
		}
		if verifyErr == nil && expected != oneToOneConcurrentMessages {
			verifyErr = fmt.Errorf("received=%d want=%d", expected, oneToOneConcurrentMessages)
		}
		results <- oneToOneConcurrentResult{role: "consumer", err: verifyErr}
	}()

	close(start)
	awaitConcurrentResults(t, results)
}

func TestOneToOneConcurrentClaimCommitRead(t *testing.T) {
	ring, _ := newOneToOneForTest(t, 1<<16)
	prefilled := int64(0)
	for ; prefilled < oneToOneConcurrentMessages; prefilled++ {
		length := concurrentPayloadLength(prefilled)
		payloadIndex, err := ring.TryClaim(1, length)
		if err == ErrFull {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		fillConcurrentPayload(ring.Buffer(), payloadIndex, length, prefilled)
		if prefilled%17 == 0 {
			err = ring.Abort(payloadIndex)
		} else {
			err = ring.Commit(payloadIndex)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if prefilled == 0 || prefilled == oneToOneConcurrentMessages {
		t.Fatalf("deterministic prefill=%d did not reach full", prefilled)
	}
	start := make(chan struct{})
	results := make(chan oneToOneConcurrentResult, 2)

	go func() {
		<-start
		for sequence := prefilled; sequence < oneToOneConcurrentMessages; sequence++ {
			length := concurrentPayloadLength(sequence)
			var payloadIndex int32
			for {
				var err error
				payloadIndex, err = ring.TryClaim(1, length)
				if err == nil {
					break
				}
				if err != ErrFull {
					results <- oneToOneConcurrentResult{role: "producer", err: err}
					return
				}
				runtime.Gosched()
			}
			fillConcurrentPayload(ring.Buffer(), payloadIndex, length, sequence)
			var err error
			if sequence%17 == 0 {
				err = ring.Abort(payloadIndex)
			} else {
				err = ring.Commit(payloadIndex)
			}
			if err != nil {
				results <- oneToOneConcurrentResult{role: "producer", err: err}
				return
			}
		}
		results <- oneToOneConcurrentResult{role: "producer"}
	}()

	go func() {
		<-start
		expected := int64(0)
		lastExpected := oneToOneConcurrentMessages
		for lastExpected > 0 && (lastExpected-1)%17 == 0 {
			lastExpected--
		}
		var verifyErr error
		handler := func(_ int32, buffer *atomic.Buffer, index, length int32) {
			for expected%17 == 0 {
				expected++
			}
			if verifyErr == nil {
				verifyErr = verifyConcurrentPayload(buffer, index, length, expected)
			}
			expected++
		}
		for expected < lastExpected && verifyErr == nil {
			if ring.Read(handler, 64) == 0 {
				runtime.Gosched()
			}
		}
		if verifyErr == nil && expected != lastExpected {
			verifyErr = fmt.Errorf("next sequence=%d want=%d", expected, lastExpected)
		}
		results <- oneToOneConcurrentResult{role: "consumer", err: verifyErr}
	}()

	close(start)
	awaitConcurrentResults(t, results)
}
