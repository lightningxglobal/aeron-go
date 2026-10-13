//go:build aeron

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

package rb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/edsrzf/mmap-go"
	"github.com/lirm/aeron-go/aeron/atomic"
)

const (
	javaInteropCapacity    = int32(64 * 1024)
	javaInteropRingLength  = javaInteropCapacity + oneToOneTrailerLength
	javaInteropControlSize = int32(4096)
	javaInteropCount       = int64(3_100_000)

	controlMagicOffset           = int32(0)
	controlDirectionOffset       = int32(8)
	controlRingLengthOffset      = int32(16)
	controlCountOffset           = int32(24)
	controlJavaAttachedOffset    = int32(32)
	controlGoAttachedOffset      = int32(40)
	controlFullObservedOffset    = int32(48)
	controlConsumerReleaseOffset = int32(56)
	controlProducerDoneOffset    = int32(64)
	controlConsumerDoneOffset    = int32(72)
	controlFeaturesOffset        = int32(80)

	interopMagic        = int64(0x534e474c52494e47)
	interopJavaIdentity = int64(0x4a41564132312)
	interopGoIdentity   = int64(0x474f3231)
	interopHeartbeat    = int64(0x11223344556677)

	directionJavaProduces = int64(1)
	directionGoProduces   = int64(2)

	featureWrite       = int64(1 << 0)
	featureExactEnd    = int64(1 << 1)
	featureWrap        = int64(1 << 2)
	featureClaimCommit = int64(1 << 3)
	featureClaimAbort  = int64(1 << 4)
	featureFull        = int64(1 << 5)
	requiredFeatures   = featureWrite | featureExactEnd | featureWrap | featureClaimCommit | featureClaimAbort | featureFull
)

type javaInteropMapping struct {
	file          *os.File
	mapping       mmap.MMap
	ring          *OneToOne
	control       *atomic.Buffer
	controlOffset int32
}

func TestOneToOneJavaDescriptor(t *testing.T) {
	jar := requireJavaInteropInputs(t)
	classDir := compileJavaInteropFixture(t, jar)
	shared := newJavaInteropMapping(t, 0, 0)

	runJavaInterop(t, classDir, jar, "descriptor", shared)
	if got := shared.ring.Capacity(); got != javaInteropCapacity {
		t.Fatalf("capacity: got %d, want %d", got, javaInteropCapacity)
	}
	if got := shared.ring.MaxMsgLength(); got != javaInteropCapacity/8 {
		t.Fatalf("max message length: got %d, want %d", got, javaInteropCapacity/8)
	}
	if got := shared.ring.NextCorrelationID(); got != 1 {
		t.Fatalf("Java correlation update: got %d, want 1", got)
	}
	if got := shared.ring.ConsumerHeartbeatTime(); got != interopHeartbeat {
		t.Fatalf("Java heartbeat update: got %d, want %d", got, interopHeartbeat)
	}
}

func TestOneToOneJavaProducerGoConsumer(t *testing.T) {
	jar := requireJavaInteropInputs(t)
	classDir := compileJavaInteropFixture(t, jar)
	shared := newJavaInteropMapping(t, directionJavaProduces, javaInteropCount)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cmd, output := startJavaInterop(t, ctx, classDir, jar, "produce", shared)
	attachGo(t, ctx, shared.control, directionJavaProduces, javaInteropCount)
	waitControl(t, ctx, shared.control, controlFullObservedOffset, 1)
	shared.control.PutInt64Ordered(controlConsumerReleaseOffset, 1)
	consumeGo(t, ctx, shared.ring, javaInteropCount)
	shared.control.PutInt64Ordered(controlConsumerDoneOffset, 1)
	waitJavaInterop(t, cmd, output)
	assertInteropFinalState(t, shared)
}

func TestOneToOneGoProducerJavaConsumer(t *testing.T) {
	jar := requireJavaInteropInputs(t)
	classDir := compileJavaInteropFixture(t, jar)
	shared := newJavaInteropMapping(t, directionGoProduces, javaInteropCount)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cmd, output := startJavaInterop(t, ctx, classDir, jar, "consume", shared)
	attachGo(t, ctx, shared.control, directionGoProduces, javaInteropCount)
	produceGo(t, ctx, shared.ring, shared.control, javaInteropCount)
	waitJavaInterop(t, cmd, output)
	assertInteropFinalState(t, shared)
}

func requireJavaInteropInputs(t *testing.T) string {
	t.Helper()
	jar := os.Getenv("AGRONA_JAR")
	if jar == "" {
		t.Skip("AGRONA_JAR is required for the optional Java interoperability tests")
	}
	if _, err := os.Stat(jar); err != nil {
		t.Skipf("AGRONA_JAR is unavailable: %v", err)
	}
	for _, tool := range []string{"java", "javac"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s is required for the optional Java interoperability tests", tool)
		}
	}
	version, err := exec.Command("java", "-version").CombinedOutput()
	if err != nil || !bytes.Contains(version, []byte("version \"21")) {
		t.Skipf("Java 21 is required, got %q", bytes.TrimSpace(version))
	}
	return jar
}

func compileJavaInteropFixture(t *testing.T, jar string) string {
	t.Helper()
	classDir := t.TempDir()
	source := filepath.Join("testdata", "OneToOneRingBufferInterop.java")
	cmd := exec.Command("javac", "-cp", jar, "-d", classDir, source)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("compile Java interoperability fixture: %v\n%s", err, output)
	}
	return classDir
}

func newJavaInteropMapping(t *testing.T, direction, count int64) *javaInteropMapping {
	t.Helper()
	controlOffset := alignInteropPage(javaInteropRingLength)
	length := int64(controlOffset + javaInteropControlSize)
	file, err := os.CreateTemp(t.TempDir(), "one-to-one-interop-*.mmap")
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(length); err != nil {
		file.Close()
		t.Fatal(err)
	}
	mapping, err := mmap.Map(file, mmap.RDWR, 0)
	if err != nil {
		file.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = mapping.Unmap()
		_ = file.Close()
	})

	ringBuffer := atomic.MakeBuffer([]byte(mapping[:javaInteropRingLength]))
	ring, err := NewOneToOne(ringBuffer)
	if err != nil {
		t.Fatal(err)
	}
	control := atomic.MakeBuffer([]byte(mapping[controlOffset : controlOffset+javaInteropControlSize]))
	control.PutInt64(controlMagicOffset, interopMagic)
	control.PutInt64(controlDirectionOffset, direction)
	control.PutInt64(controlRingLengthOffset, int64(javaInteropRingLength))
	control.PutInt64(controlCountOffset, count)

	return &javaInteropMapping{file: file, mapping: mapping, ring: ring, control: control, controlOffset: controlOffset}
}

func alignInteropPage(value int32) int32 { return (value + 4095) &^ 4095 }

func javaClasspath(classDir, jar string) string {
	return classDir + string(os.PathListSeparator) + jar
}

func javaInteropArgs(mode string, shared *javaInteropMapping) []string {
	return []string{
		"--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
		"-cp", "", "OneToOneRingBufferInterop", mode, shared.file.Name(),
		strconv.FormatInt(int64(javaInteropRingLength), 10),
		strconv.FormatInt(int64(shared.controlOffset), 10),
	}
}

func runJavaInterop(t *testing.T, classDir, jar, mode string, shared *javaInteropMapping) {
	t.Helper()
	args := javaInteropArgs(mode, shared)
	args[2] = javaClasspath(classDir, jar)
	cmd := exec.Command("java", args...)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Java interoperability %s: %v\n%s", mode, err, output)
	}
}

func startJavaInterop(t *testing.T, ctx context.Context, classDir, jar, mode string, shared *javaInteropMapping) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	args := javaInteropArgs(mode, shared)
	args[2] = javaClasspath(classDir, jar)
	cmd := exec.CommandContext(ctx, "java", args...)
	output := &bytes.Buffer{}
	cmd.Stdout = output
	cmd.Stderr = output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start Java interoperability %s: %v", mode, err)
	}
	return cmd, output
}

func waitJavaInterop(t *testing.T, cmd *exec.Cmd, output *bytes.Buffer) {
	t.Helper()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("Java interoperability process: %v\n%s", err, output.String())
	}
}

func attachGo(t *testing.T, ctx context.Context, control *atomic.Buffer, direction, count int64) {
	t.Helper()
	if control.GetInt64(controlMagicOffset) != interopMagic ||
		control.GetInt64(controlDirectionOffset) != direction ||
		control.GetInt64(controlRingLengthOffset) != int64(javaInteropRingLength) ||
		control.GetInt64(controlCountOffset) != count {
		t.Fatal("shared mapping identity mismatch before Go attach")
	}
	control.PutInt64Ordered(controlGoAttachedOffset, interopGoIdentity)
	waitControl(t, ctx, control, controlJavaAttachedOffset, interopJavaIdentity)
}

func waitControl(t *testing.T, ctx context.Context, control *atomic.Buffer, offset int32, expected int64) {
	t.Helper()
	for control.GetInt64Volatile(offset) != expected {
		if err := ctx.Err(); err != nil {
			t.Fatalf("interoperability timeout waiting for control offset %d: %v", offset, err)
		}
		runtime.Gosched()
	}
}

func payloadLength(sequence int64) int32 { return 16 + int32((sequence*8)&0x70) }

func payloadChecksum(sequence int64, length int32) int64 {
	return sequence ^ int64(length)<<32 ^ int64(0x5a17c0de)
}

func fillPayload(payload []byte, sequence int64, length int32) {
	binary.LittleEndian.PutUint64(payload[0:8], uint64(sequence))
	binary.LittleEndian.PutUint64(payload[8:16], uint64(payloadChecksum(sequence, length)))
	for index := int32(16); index < length; index++ {
		payload[index] = byte(sequence + int64(index)*31)
	}
}

func produceGo(t *testing.T, ctx context.Context, ring *OneToOne, control *atomic.Buffer, count int64) {
	t.Helper()
	if got := ring.NextCorrelationID(); got != 0 {
		t.Fatalf("initial correlation id: got %d, want 0", got)
	}
	payload := make([]byte, 128)
	source := atomic.MakeBuffer(payload)
	features := int64(0)
	released := false

	for sequence := int64(0); sequence < count; {
		length := payloadLength(sequence)
		fillPayload(payload, sequence, length)
		before := ring.ProducerPosition()
		accepted := false
		var err error
		if sequence%101 == 0 {
			var index int32
			index, err = ring.TryClaim(7, length)
			if err == nil {
				ring.Buffer().PutBytesArray(index, &payload, 0, length)
				err = ring.Abort(index)
				accepted = err == nil
				features |= featureClaimAbort
			}
		} else if sequence%17 == 0 {
			var index int32
			index, err = ring.TryClaim(7, length)
			if err == nil {
				ring.Buffer().PutBytesArray(index, &payload, 0, length)
				err = ring.Commit(index)
				accepted = err == nil
				features |= featureClaimCommit
			}
		} else {
			accepted, err = ring.Write(7, source, 0, length)
			if accepted {
				features |= featureWrite
			}
		}
		if err != nil && !errors.Is(err, ErrFull) {
			t.Fatalf("produce sequence %d: %v", sequence, err)
		}
		after := ring.ProducerPosition()
		features |= positionFeatures(before, after, length, ring.Capacity(), accepted)
		if !accepted {
			features |= featureFull
			control.PutInt64Ordered(controlFullObservedOffset, 1)
			if !released {
				waitControl(t, ctx, control, controlConsumerReleaseOffset, 1)
				released = true
			}
			continue
		}
		sequence++
	}
	if !released {
		t.Fatal("producer completed without observing full")
	}
	if got := ring.NextCorrelationID(); got != 1 {
		t.Fatalf("final correlation id: got %d, want 1", got)
	}
	control.PutInt64Ordered(controlFeaturesOffset, features)
	control.PutInt64Ordered(controlProducerDoneOffset, 1)
	waitControl(t, ctx, control, controlConsumerDoneOffset, 1)
	if ring.ProducerPosition() != ring.ConsumerPosition() {
		t.Fatalf("positions differ: producer=%d consumer=%d", ring.ProducerPosition(), ring.ConsumerPosition())
	}
	if ring.ConsumerHeartbeatTime() != interopHeartbeat {
		t.Fatalf("heartbeat: got %d, want %d", ring.ConsumerHeartbeatTime(), interopHeartbeat)
	}
}

func positionFeatures(before, after int64, length, capacity int32, accepted bool) int64 {
	aligned := int64(alignOneToOne(length + oneToOneRecordHeaderLength))
	index := before & int64(capacity-1)
	features := int64(0)
	if accepted && after-before == aligned && index+aligned == int64(capacity) {
		features |= featureExactEnd
	}
	if after-before > aligned {
		features |= featureWrap
	}
	return features
}

func consumeGo(t *testing.T, ctx context.Context, ring *OneToOne, count int64) {
	t.Helper()
	deliveredTarget := count - abortedCount(count)
	expected := int64(0)
	delivered := int64(0)
	var validationErr error
	ring.SetConsumerHeartbeatTime(interopHeartbeat)

	for delivered < deliveredTarget {
		read := ring.Read(func(msgTypeID int32, buffer *atomic.Buffer, index, length int32) {
			if validationErr != nil {
				return
			}
			for expected < count && expected%101 == 0 {
				expected++
			}
			if msgTypeID != 7 {
				validationErr = fmt.Errorf("message type: got %d, want 7", msgTypeID)
				return
			}
			sequence := buffer.GetInt64(index)
			if sequence != expected {
				validationErr = fmt.Errorf("sequence: got %d, want %d", sequence, expected)
				return
			}
			if length != payloadLength(sequence) {
				validationErr = fmt.Errorf("length for %d: got %d, want %d", sequence, length, payloadLength(sequence))
				return
			}
			if checksum := buffer.GetInt64(index + 8); checksum != payloadChecksum(sequence, length) {
				validationErr = fmt.Errorf("checksum for %d: got %d", sequence, checksum)
				return
			}
			for payloadIndex := int32(16); payloadIndex < length; payloadIndex++ {
				want := byte(sequence + int64(payloadIndex)*31)
				if got := buffer.GetUInt8(index + payloadIndex); got != want {
					validationErr = fmt.Errorf("payload for %d at %d: got %d, want %d", sequence, payloadIndex, got, want)
					return
				}
			}
			expected++
			delivered++
		}, 256)
		if validationErr != nil {
			t.Fatal(validationErr)
		}
		if read == 0 {
			if err := ctx.Err(); err != nil {
				t.Fatalf("consumer timeout after %d messages: %v", delivered, err)
			}
			runtime.Gosched()
		}
	}
	if expected < count && expected%101 == 0 {
		expected++
	}
	if expected != count {
		t.Fatalf("consumer finished at sequence %d, want %d", expected, count)
	}
}

func abortedCount(count int64) int64 {
	if count <= 0 {
		return 0
	}
	return (count-1)/101 + 1
}

func assertInteropFinalState(t *testing.T, shared *javaInteropMapping) {
	t.Helper()
	if got := shared.control.GetInt64Volatile(controlFeaturesOffset); got&requiredFeatures != requiredFeatures {
		t.Fatalf("producer coverage flags: got %#x, require %#x", got, requiredFeatures)
	}
	if producer, consumer := shared.ring.ProducerPosition(), shared.ring.ConsumerPosition(); producer != consumer || producer == 0 {
		t.Fatalf("final positions: producer=%d consumer=%d", producer, consumer)
	}
	if got := shared.ring.buffer.GetInt64Volatile(shared.ring.correlationIDCounterIndex); got != 2 {
		t.Fatalf("final correlation counter: got %d, want 2", got)
	}
	if got := shared.ring.ConsumerHeartbeatTime(); got != interopHeartbeat {
		t.Fatalf("final heartbeat: got %d, want %d", got, interopHeartbeat)
	}
}
