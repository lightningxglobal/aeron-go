//go:build linux

package memmap

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestNewFileWriteFailureKeepsNonRegularTargets(t *testing.T) {
	link := filepath.Join(t.TempDir(), "full.dat")
	if err := os.Symlink("/dev/full", link); err != nil {
		t.Fatal(err)
	}
	mmap, err := NewFile(link, 0, 4096)
	if err == nil {
		_ = mmap.Close()
		t.Fatal("NewFile over /dev/full succeeded")
	}
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("NewFile error = %v, want ENOSPC from the Write branch", err)
	}
	info, statErr := os.Stat("/dev/full")
	if statErr != nil || info.Mode()&os.ModeCharDevice == 0 {
		t.Fatalf("/dev/full disturbed: info=%v err=%v", info, statErr)
	}
}
