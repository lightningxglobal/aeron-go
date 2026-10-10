package cleanupcheck

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/archive"
)

func context(t *testing.T) *aeron.Context {
	t.Helper()
	dir := os.Getenv("ARCHIVE_CLEANUP_AERON_DIR")
	if dir == "" {
		t.Skip("requires an isolated loopback Archive fixture")
	}
	return aeron.NewContext().AeronDir(dir).ErrorHandler(func(err error) { t.Errorf("unexpected conductor error: %v", err) })
}

// Dropping the close-session error or returning early before response cleanup breaks this witness.
func TestClosePreservesRequestFailureAndReleasesRemainingResources(t *testing.T) {
	a, err := archive.NewArchive(archive.DefaultOptions(), context(t))
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Proxy.Publication.Close(); err != nil {
		t.Fatal(err)
	}
	err = a.Close()
	if err == nil || !strings.Contains(err.Error(), "close archive session") || !strings.Contains(err.Error(), "Offer failed: -4") {
		t.Fatalf("closed request publication failure must be returned with context, got %v", err)
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok || len(joined.Unwrap()) != 1 {
		t.Fatalf("request error must be retrievable: %T", err)
	}
	cause := errors.Unwrap(joined.Unwrap()[0])
	if cause == nil || cause.Error() != "Offer failed: -4" || !errors.Is(err, cause) {
		t.Fatal("original session error was not preserved")
	}
	if !a.Control.Subscription.IsClosed() || !a.Aeron().IsClosed() {
		t.Fatal("close failure prevented remaining owned resource releases")
	}
	if again := a.Close(); again != err {
		t.Fatalf("repeat close must retain outcome without releasing resources again: %v", again)
	}
}

// Discarding deferred cleanup errors breaks this witness: both real offers fail while disconnected.
func TestConstructorPreservesPrimaryAndCleanupFailures(t *testing.T) {
	opts := archive.DefaultOptions()
	opts.RequestChannel = "aeron:udp?endpoint=127.0.0.1:8011"
	opts.Timeout = 20 * time.Millisecond
	a, err := archive.NewArchive(opts, context(t))
	if a != nil {
		t.Fatal("constructor failure returned an Archive")
	}
	if err == nil || strings.Count(err.Error(), "Offer failed: -1") != 2 || !strings.Contains(err.Error(), "close archive session") {
		t.Fatalf("constructor must return primary request failure and deferred cleanup failure, got %v", err)
	}
	multi, ok := err.(interface{ Unwrap() []error })
	if !ok || len(multi.Unwrap()) != 2 {
		t.Fatalf("both original errors must remain retrievable, got %T: %v", err, err)
	}
}
