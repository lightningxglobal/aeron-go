package memmap

import (
	"errors"
	mapper "github.com/edsrzf/mmap-go"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
)

func mappingCount() int {
	count := 0
	memories.Range(func(_, _ any) bool { count++; return true })
	return count
}

func TestCloseRemovesMappingOwnership(t *testing.T) {
	before := mappingCount()
	mapped, err := NewFile(filepath.Join(t.TempDir(), "owned.dat"), 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			if err := mapped.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if got := mappingCount(); got != before+1 {
		t.Fatalf("mapping count=%d, want %d", got, before+1)
	}
	if err := mapped.Close(); err != nil {
		t.Fatal(err)
	}
	released = true
	if got := mappingCount(); got != before {
		t.Fatalf("released mapping retained in registry: count=%d, want %d", got, before)
	}
	if err := mapped.Close(); err != nil {
		t.Fatalf("repeat Close: %v", err)
	}
}

func TestConcurrentCloseReleasesOneMapping(t *testing.T) {
	before := mappingCount()
	mapped, err := NewFile(filepath.Join(t.TempDir(), "concurrent.dat"), 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mapped.Close(); err != nil {
			t.Error(err)
		}
	})
	const calls = 16
	results := make(chan error, calls)
	var workers sync.WaitGroup
	workers.Add(calls)
	for i := 0; i < calls; i++ {
		go func() { defer workers.Done(); results <- mapped.Close() }()
	}
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Errorf("concurrent Close: %v", err)
		}
	}
	if got := mappingCount(); got != before {
		t.Errorf("mapping count=%d, want %d", got, before)
	}
}

func TestClosedFileCannotReleaseReusedAddress(t *testing.T) {
	old, err := NewFile(filepath.Join(t.TempDir(), "old.dat"), 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	oldReleased := false
	t.Cleanup(func() {
		if !oldReleased {
			if err := old.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	oldReleased = true
	successor, err := NewFile(filepath.Join(t.TempDir(), "successor.dat"), 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			if err := successor.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	// Model the OS reusing the old virtual address without requiring MAP_FIXED.
	// The old owner has already released its mapping and cannot own this one.
	old.mmap = successor.mmap
	if err := old.Close(); err != nil {
		t.Errorf("old owner repeat Close: %v", err)
	}
	if _, owned := memories.Load(successor); !owned {
		t.Fatal("stale owner removed successor mapping ownership")
	}
	if err := successor.Close(); err != nil {
		t.Fatalf("old owner released the successor mapping: %v", err)
	}
	released = true
}

func TestCloseFailureRetainsExactMappingForRetry(t *testing.T) {
	mapped, err := NewFile(filepath.Join(t.TempDir(), "retry.dat"), 0, 4096)
	if err != nil {
		t.Fatal(err)
	}
	var original any
	released := false
	t.Cleanup(func() {
		if released {
			return
		}
		if original != nil {
			memories.Store(mapped, original)
		}
		if err := mapped.Close(); err != nil {
			t.Error(err)
		}
	})
	var ok bool
	original, ok = memories.Load(mapped)
	if !ok {
		t.Fatal("new mapping has no exact owner")
	}
	// A nil mmap is rejected by the real mapper/syscall without releasing memory.
	// Restore the exact real mapping after observing the retained failure entry.
	memories.Store(mapped, mapper.MMap(nil))
	if err := mapped.Close(); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("Close=%v, want EINVAL", err)
	}
	if _, ok := memories.Load(mapped); !ok {
		t.Fatal("failed Unmap discarded mapping ownership")
	}
	memories.Store(mapped, original)
	if err := mapped.Close(); err != nil {
		t.Fatal(err)
	}
	released = true
}

func TestZeroFileCloseIsIdempotent(t *testing.T) {
	var file File
	if err := file.Close(); err != nil {
		t.Error(err)
	}
	if err := file.Close(); err != nil {
		t.Error(err)
	}
}
