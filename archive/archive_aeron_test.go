package archive

import (
	"errors"
	"testing"

	"github.com/lirm/aeron-go/aeron"
)

func TestArchiveOwningConstructorClosesAeronClient(t *testing.T) {
	calls := 0
	arch := &Archive{
		ownsAeronClient: true,
		closeAeronClient: func() error {
			calls++
			return nil
		},
	}
	if err := arch.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := arch.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if calls != 1 {
		t.Fatalf("Aeron close calls = %d, want 1", calls)
	}
}

func TestArchiveClosePreservesFirstOwnedClientError(t *testing.T) {
	want := errors.New("close Aeron client")
	calls := 0
	arch := &Archive{
		ownsAeronClient: true,
		closeAeronClient: func() error {
			calls++
			return want
		},
	}
	first := arch.Close()
	second := arch.Close()
	if !errors.Is(first, want) || first != second {
		t.Fatalf("Close errors = (%v, %v), want cached error containing %v", first, second, want)
	}
	if calls != 1 {
		t.Fatalf("Aeron close calls = %d, want 1", calls)
	}
}

func TestArchiveSharedConstructorDoesNotCloseAeronClient(t *testing.T) {
	calls := 0
	arch := &Archive{
		ownsAeronClient: false,
		closeAeronClient: func() error {
			calls++
			return nil
		},
	}
	if err := arch.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if calls != 0 {
		t.Fatalf("shared Aeron close calls = %d, want 0", calls)
	}
}

func TestArchiveSharedConstructorFailureCleansOnlyArchiveResources(t *testing.T) {
	client := &aeron.Aeron{}
	if _, err := NewArchiveWithSharedAeron(DefaultOptions(), nil, client); err == nil {
		t.Fatal("nil context accepted")
	}
	if _, err := NewArchiveWithSharedAeron(DefaultOptions(), aeron.NewContext(), nil); err == nil {
		t.Fatal("nil Aeron client accepted")
	}

	want := errors.New("archive close failed")
	calls := 0
	arch := &Archive{
		ownsAeronClient: false,
		closeAeronClient: func() error {
			calls++
			return want
		},
	}
	if err := arch.Close(); err != nil {
		t.Fatalf("shared Close = %v, want nil because client is borrowed", err)
	}
	if calls != 0 {
		t.Fatalf("borrowed client close calls = %d, want 0", calls)
	}
}
