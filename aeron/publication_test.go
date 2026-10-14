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

package aeron

import (
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/driver"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/aeron/ringbuffer"
	"github.com/lirm/aeron-go/aeron/util"
	"github.com/lirm/aeron-go/aeron/util/memmap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func prepareCnc(t *testing.T) (string, *counters.MetaDataFlyweight) {
	counterFileName := "cnc.dat"
	mmap, err := memmap.NewFile(counterFileName, 0, 256*1024)
	require.NoError(t, err)

	cncBuffer := atomic.MakeBuffer(mmap.GetMemoryPtr(), mmap.GetMemorySize())
	meta := counters.InitAndWrapMetaData(cncBuffer, 0, 1024, 1024, 0, 0, 0)

	t.Logf("meta data: %v", meta)

	return counterFileName, meta
}

func TestNumberOfZeros(t *testing.T) {
	assert.EqualValues(t, util.NumberOfTrailingZeroes(65536), 16)
	assert.EqualValues(t, util.NumberOfTrailingZeroes(131072), 17)
	assert.EqualValues(t, util.NumberOfTrailingZeroes(4194304), 22)
}

func TestNewPublication(t *testing.T) {
	cncName, meta := prepareCnc(t)
	defer require.NoError(t, os.Remove(cncName))

	var proxy driver.Proxy
	var rb rb.ManyToOne
	buf := meta.ToDriverBuf.Get()
	require.NotNil(t, buf)

	t.Logf("RingBuffer backing atomic.Buffer: %v", buf)
	rb.Init(buf)
	proxy.Init(&rb)

	var cc ClientConductor
	cc.Init(&proxy, nil, time.Millisecond*100, time.Millisecond*100, time.Millisecond*100, time.Millisecond*100, meta)
	defer require.NoError(t, cc.Close())

	lb, err := logbuffer.NewTestingLogbuffer()
	defer require.NoError(t, logbuffer.RemoveTestingLogbufferFile())
	require.NoError(t, err)

	lb.Meta().MTULen.Set(8192)

	pub := NewPublication(lb)

	pub.conductor = &cc
	pub.channel = "aeron:ipc"
	pub.regID = 1
	pub.streamID = 10
	pub.sessionID = 100
	metaBuffer := lb.Buffer(logbuffer.PartitionCount)
	if nil == metaBuffer {
		t.Logf("meta: %v", metaBuffer)
	}

	counter := atomic.MakeBuffer(make([]byte, 256))
	pub.pubLimit = NewPosition(counter, 0)
	t.Logf("pub: %v", pub.pubLimit)
	require.EqualValues(t, pub.pubLimit.get(), 0)

	srcBuffer := atomic.MakeBuffer(make([]byte, 256))

	milliEpoch := (time.Nanosecond * time.Duration(time.Now().UnixNano())) / time.Millisecond
	pos := pub.Offer(srcBuffer, 0, srcBuffer.Capacity(), nil)
	t.Logf("new pos: %d", pos)
	assert.Equalf(t, pos, NotConnected, "Expected publication to not be connected at %d: %d", milliEpoch, pos)

	//pub.metaData.TimeOfLastStatusMsg.Set(milliEpoch.Nanoseconds())
	//pos = pub.Offer(srcBuffer, 0, srcBuffer.Capacity(), nil)
	//t.Logf("new pos: %d", pos)
	//if pos != BackPressured {
	//	t.Errorf("Expected publication to be back pressured: %d", pos)
	//}
	//
	pub.pubLimit.set(1024)
	pos = pub.Offer(srcBuffer, 0, srcBuffer.Capacity(), nil)
	t.Logf("new pos: %d", pos)
	assert.EqualValuesf(t, pos, srcBuffer.Capacity()+logbuffer.DataFrameHeader.Length,
		"Expected publication to advance to position %d", srcBuffer.Capacity()+logbuffer.DataFrameHeader.Length)
}

func TestPublicationPositionLimit(t *testing.T) {
	pub, _ := newClaimTestPublication(t)
	pub.pubLimit.set(4096)

	require.EqualValues(t, 4096, pub.PositionLimit())
	pub.isClosed.Set(true)
	require.EqualValues(t, PublicationClosed, pub.PositionLimit())
}

func TestPublication_Offer(t *testing.T) {
	cncName, meta := prepareCnc(t)
	defer require.NoError(t, os.Remove(cncName))

	var proxy driver.Proxy
	var rb rb.ManyToOne
	buf := meta.ToDriverBuf.Get()
	require.NotNil(t, buf)
	t.Logf("RingBuffer backing atomic.Buffer: %v", buf)
	rb.Init(buf)
	proxy.Init(&rb)

	var cc ClientConductor
	cc.Init(&proxy, nil, time.Millisecond*100, time.Millisecond*100, time.Millisecond*100, time.Millisecond*100, meta)
	defer require.NoError(t, cc.Close())

	lb, err := logbuffer.NewTestingLogbuffer()
	defer require.NoError(t, logbuffer.RemoveTestingLogbufferFile())
	require.NoError(t, err)

	lb.Meta().MTULen.Set(8192)

	pub := NewPublication(lb)

	pub.conductor = &cc
	pub.channel = "aeron:ipc"
	pub.regID = 1
	pub.streamID = 10
	pub.sessionID = 100
	metaBuffer := lb.Buffer(logbuffer.PartitionCount)
	if nil == metaBuffer {
		t.Logf("meta: %v", metaBuffer)
	}

	counter := atomic.MakeBuffer(make([]byte, 256))
	pub.pubLimit = NewPosition(counter, 0)
	t.Logf("pub: %v", pub.pubLimit)
	require.EqualValues(t, pub.pubLimit.get(), 0)

	srcBuffer := atomic.MakeBuffer(make([]byte, 256))
	//milliEpoch := (time.Nanosecond * time.Duration(time.Now().UnixNano())) / time.Millisecond
	//pub.metaData.TimeOfLastStatusMsg.Set(milliEpoch.Nanoseconds())

	termBufLen := lb.Buffer(0).Capacity()
	t.Logf("Term buffer length: %d", termBufLen)

	frameLen := int64(srcBuffer.Capacity() + logbuffer.DataFrameHeader.Length)
	pub.pubLimit.set(int64(termBufLen))
	for i := int64(1); i <= int64(termBufLen)/frameLen; i++ {
		pos := pub.Offer(srcBuffer, 0, srcBuffer.Capacity(), nil)
		//t.Logf("new pos: %d", pos)

		assert.Equalf(t, pos, frameLen*i,
			"Expected publication to advance to position %d (have %d)", frameLen*i, pos)
	}

	pos := pub.Offer(srcBuffer, 0, srcBuffer.Capacity(), nil)
	t.Logf("new pos: %d", pos)
	assert.Equalf(t, pos, AdminAction,
		"Expected publication to trigger AdminAction (%d)", pos)
}

func newClaimTestPublication(t *testing.T) (*Publication, *logbuffer.LogBuffers) {
	t.Helper()
	fileName := filepath.Join(t.TempDir(), "logbuffers.bin")
	f, err := os.Create(fileName)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(int64(logbuffer.TermMinLength*logbuffer.PartitionCount+logbuffer.LogMetaDataLength)))
	require.NoError(t, f.Close())
	lb := logbuffer.Wrap(fileName)
	t.Cleanup(func() { require.NoError(t, lb.Close()) })
	meta := lb.Meta()
	meta.InitTermID.Set(17)
	meta.MTULen.Set(1024)
	meta.TermLen.Set(logbuffer.TermMinLength)
	meta.TailCounter[0].Set(int64(17) << 32)
	meta.TailCounter[1].Set(int64(15) << 32)
	meta.TailCounter[2].Set(int64(16) << 32)
	pub := NewPublication(lb)
	pub.pubLimit = NewPosition(atomic.MakeBuffer(make([]byte, 256)), 0)
	pub.pubLimit.set(1 << 40)
	return pub, lb
}

func TestPublication_TryClaimRejectsInconsistentTerm(t *testing.T) {
	for _, tc := range []struct {
		name      string
		termCount int32
		tailTerm  int32
	}{
		{"active count ahead", 1, 17},
		{"tail term ahead", 0, 18},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub, lb := newClaimTestPublication(t)
			pub.metaData.ActiveTermCountOff.Set(tc.termCount)
			pub.appenders[tc.termCount%logbuffer.PartitionCount].SetRawTail(int64(tc.tailTerm)<<32 | 128)
			var tails [logbuffer.PartitionCount]int64
			var frames [logbuffer.PartitionCount][]byte
			for i := range tails {
				tails[i] = pub.appenders[i].RawTail()
				frames[i] = lb.Buffer(i).GetBytesArray(0, lb.Buffer(i).Capacity())
			}
			staleBuffer := atomic.MakeBuffer(make([]byte, 96))
			staleBuffer.PutInt64(32, 123456)
			var claim logbuffer.Claim
			claim.Wrap(staleBuffer, 0, 96)
			previousWrapper := *claim.Buffer()
			previousBytes := claim.Buffer().GetBytesArray(0, 96)

			assert.Equal(t, AdminAction, pub.TryClaim(64, &claim))

			for i := range tails {
				assert.Equal(t, tails[i], pub.appenders[i].RawTail(), "tail %d changed", i)
				assert.True(t, assert.ObjectsAreEqual(frames[i], lb.Buffer(i).GetBytesArray(0, lb.Buffer(i).Capacity())), "term %d changed", i)
			}
			assert.Equal(t, previousWrapper, *claim.Buffer(), "claim wrapper changed")
			assert.Equal(t, previousBytes, staleBuffer.GetBytesArray(0, 96), "prior claim bytes changed")
		})
	}
}

func TestPublication_MaxPayloadLength(t *testing.T) {
	pub, lb := newClaimTestPublication(t)
	require.Equal(t, int32(992), pub.MaxPayloadLength())
	lb.Meta().MTULen.Set(2048)
	require.Equal(t, int32(992), pub.MaxPayloadLength(), "capacity is cached at construction")
	var claim logbuffer.Claim
	require.Equal(t, int64(1024), pub.TryClaim(pub.MaxPayloadLength(), &claim))
	require.Equal(t, int32(992), claim.Length())
	claim.Commit()
	require.Equal(t, int32(1024), lb.Buffer(0).GetInt32(0))
	require.Panics(t, func() { pub.TryClaim(pub.MaxPayloadLength()+1, &claim) })
	require.Equal(t, int64(17)<<32|1024, pub.appenders[0].RawTail())
	require.NoError(t, lb.Close())
	pub.isClosed.Set(true)
	require.Equal(t, int32(992), pub.MaxPayloadLength(), "cached capacity remains available after unmapping")
}

func TestPublication_MaxMessageLength(t *testing.T) {
	pub, lb := newClaimTestPublication(t)
	require.Equal(t, logbuffer.ComputeMaxMessageLength(lb.Buffer(0).Capacity()), pub.MaxMessageLength())
	oversize := atomic.MakeBuffer(make([]byte, pub.MaxMessageLength()+1))
	require.Panics(t, func() { pub.Offer(oversize, 0, oversize.Capacity(), nil) })

	const termLengthAboveCap = int32(256 * 1024 * 1024)
	pub.maxMessageLength = logbuffer.ComputeMaxMessageLength(termLengthAboveCap)
	require.Equal(t, int32(16*1024*1024), pub.MaxMessageLength())

	require.NoError(t, lb.Close())
	pub.isClosed.Set(true)
	require.Equal(t, int32(16*1024*1024), pub.MaxMessageLength(), "cached limit remains available after unmapping")
}

func TestPublication_TryClaimCommitAcrossRotations(t *testing.T) {
	pub, lb := newClaimTestPublication(t)
	var claim logbuffer.Claim
	payload := make([]byte, 992)
	for termCount := int32(0); termCount < 36; termCount++ {
		termBuffer := lb.Buffer(int(termCount % logbuffer.PartitionCount))
		for frame := int32(0); frame < 64; frame++ {
			sequence := termCount*64 + frame + 1
			for i := range payload {
				payload[i] = byte(int(sequence) + i)
			}
			require.Equal(t, int64(sequence)*1024, pub.TryClaim(992, &claim))
			require.Equal(t, int32(992), claim.Length())
			require.Equal(t, int32(-1024), termBuffer.GetInt32(frame*1024), "claim must be unpublished before commit")
			claim.Buffer().PutBytesArray(claim.Offset(), &payload, 0, 992)
			claim.Commit()
			require.Equal(t, int32(1024), termBuffer.GetInt32(frame*1024))
			require.Equal(t, int32(17)+termCount, termBuffer.GetInt32(frame*1024+logbuffer.DataFrameHeader.TermIDFieldOffset))
			require.Equal(t, payload, termBuffer.GetBytesArray(frame*1024+32, 992), "payload at sequence %d", sequence)
		}
		previousWrapper := *claim.Buffer()
		require.Equal(t, AdminAction, pub.TryClaim(992, &claim))
		require.Equal(t, previousWrapper, *claim.Buffer(), "rotation must not acquire a claim")
		require.Equal(t, termCount+1, pub.metaData.ActiveTermCountOff.Get())
	}
	t.Log("committed and checked 2304 messages through 36 rotations of 64 KiB terms")
}

func TestPublication_TryClaimNegativeStatuses(t *testing.T) {
	for _, tc := range []struct {
		name      string
		connected int32
		closed    bool
		maxPos    int64
		want      int64
	}{
		{"not connected", 0, false, 1 << 40, NotConnected},
		{"back pressured", 1, false, 1 << 40, BackPressured},
		{"closed", 1, true, 1 << 40, PublicationClosed},
		{"maximum position", 1, false, 64, MaxPositionExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub, lb := newClaimTestPublication(t)
			pub.pubLimit.set(0)
			pub.metaData.IsConnected.Set(tc.connected)
			pub.isClosed.Set(tc.closed)
			pub.maxPossiblePosition = tc.maxPos
			var claim logbuffer.Claim
			require.Equal(t, tc.want, pub.TryClaim(64, &claim))
			require.Equal(t, int64(17)<<32, pub.appenders[0].RawTail())
			require.Equal(t, int32(0), lb.Buffer(0).GetInt32(0))
			require.Nil(t, claim.Buffer().Ptr())
		})
	}
}
