package aeron

import (
	"runtime"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
)

// Closed readers must observe the complete snapshot using only IsClosed as
// their synchronization; waiting for Close to return would hide the race.
func TestImageClosePublishesFinalSnapshot(t *testing.T) {
	for _, endPosition := range []int64{64, 128} {
		for iteration := 0; iteration < 64; iteration++ {
			img := newImageCloseTestFixture(endPosition)
			ready := make(chan struct{})
			observed := make(chan struct {
				position int64
				isEos    bool
			})
			go func() {
				close(ready)
				for !img.IsClosed() {
					runtime.Gosched()
				}
				observed <- struct {
					position int64
					isEos    bool
				}{img.Position(), img.IsEndOfStream()}
			}()
			<-ready
			if err := img.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			got := <-observed
			if got.position != 64 || got.isEos != (endPosition == 64) {
				t.Fatalf("closed snapshot: got %+v for end position %d", got, endPosition)
			}
			// The counter may be reused after close; the snapshot must remain stable.
			img.subscriberPosition.set(256)
			if err := img.Close(); err != nil {
				t.Fatalf("repeat Close: %v", err)
			}
			if img.Position() != 64 || img.IsEndOfStream() != (endPosition == 64) {
				t.Fatal("repeat Close changed the final snapshot")
			}
		}
	}
}

func TestImageConcurrentClosePreservesFinalSnapshot(t *testing.T) {
	for iteration := 0; iteration < 64; iteration++ {
		img := newImageCloseTestFixture(64)
		start := make(chan struct{})
		results := make(chan error, 2)
		for closer := 0; closer < 2; closer++ {
			go func() {
				<-start
				results <- img.Close()
			}()
		}
		close(start)
		for closer := 0; closer < 2; closer++ {
			if err := <-results; err != nil {
				t.Fatalf("concurrent Close: %v", err)
			}
		}
		if !img.IsClosed() || img.Position() != 64 || !img.IsEndOfStream() {
			t.Fatal("concurrent Close did not retain the final snapshot")
		}
	}
}

func newImageCloseTestFixture(endPosition int64) *image {
	buffers := new(logbuffer.LogBuffers)
	buffers.Meta().Wrap(atomic.MakeBuffer(make([]byte, logbuffer.LogMetaDataLength)), 0)
	buffers.Meta().EndOfStreamPosOff.Set(endPosition)
	position := NewPosition(atomic.MakeBuffer(make([]byte, 128)), 0)
	position.set(64)
	return &image{logBuffers: buffers, subscriberPosition: position}
}
