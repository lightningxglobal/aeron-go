package memmap

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNewFileExtendFailureReturnsAnErrorAndRemovesTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mark.dat")
	mmap, err := NewFile(path, 0, 0) // Seek(-1) always fails.
	if err == nil {
		_ = mmap.Close()
		t.Fatal("NewFile with zero length succeeded")
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("NewFile error %q does not name %s", err, path)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("half-created file left behind: stat = %v", statErr)
	}
}
