/*
Copyright 2016 Stanislav Liberman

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

package atomic

import (
	"runtime"
	"testing"
)

func TestBufferAtomicLengthPublishesPlainPayload(t *testing.T) {
	const iterations = int32(10_000)
	const payloadOffset = int32(0)
	const lengthOffset = int32(8)

	buf := MakeBuffer(make([]byte, 16))
	start := make(chan struct{})

	go func() {
		<-start
		for sequence := int32(1); sequence <= iterations; sequence++ {
			for buf.GetInt32Volatile(lengthOffset) != 0 {
				runtime.Gosched()
			}
			buf.PutInt32(payloadOffset, sequence)
			buf.PutInt32Ordered(lengthOffset, 4)
		}
	}()

	close(start)
	var mismatchGot, mismatchWant int32
	for want := int32(1); want <= iterations; want++ {
		for buf.GetInt32Volatile(lengthOffset) != 4 {
			runtime.Gosched()
		}
		if got := buf.GetInt32(payloadOffset); got != want && mismatchWant == 0 {
			mismatchGot, mismatchWant = got, want
		}
		buf.PutInt32Ordered(lengthOffset, 0)
	}
	if mismatchWant != 0 {
		t.Fatalf("payload = %d, want %d", mismatchGot, mismatchWant)
	}
}
