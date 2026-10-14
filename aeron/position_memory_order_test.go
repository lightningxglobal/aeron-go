package aeron

import (
	"bytes"
	"os"
	"testing"
)

func TestPositionUsesCrossProcessMemoryOrdering(t *testing.T) {
	source, err := os.ReadFile("position.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(source, []byte("pos.buffer.GetInt64Volatile(pos.offset)")) {
		t.Fatal("Position.get must use a volatile load for cross-process counters")
	}
	if !bytes.Contains(source, []byte("pos.buffer.PutInt64Ordered(pos.offset, value)")) {
		t.Fatal("Position.set must use a release store for cross-process counters")
	}
}
