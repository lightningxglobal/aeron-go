package aeron

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
)

func TestDefaultImageFactoryCapturesStableJoinPosition(t *testing.T) {
	fileName := filepath.Join(t.TempDir(), "logbuffers.bin")
	file, err := os.Create(fileName)
	if err != nil {
		t.Fatal(err)
	}
	if err = file.Truncate(int64(logbuffer.TermMinLength*logbuffer.PartitionCount + logbuffer.LogMetaDataLength)); err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	buffer := atomic.MakeBuffer(make([]byte, 128))
	position := NewPosition(buffer, 0)
	position.set(64)
	image := DefaultImageFactory(7, 8, fileName, 9, "test", buffer, 0)
	joined, ok := image.(interface{ JoinPosition() int64 })
	if !ok {
		t.Fatal("default image does not expose its join position")
	}
	defer image.Close()
	position.set(192)
	if got := joined.JoinPosition(); got != 64 {
		t.Fatalf("join position = %d, want 64", got)
	}
	if got := image.Position(); got != 192 {
		t.Fatalf("consumed position = %d, want 192", got)
	}
}
