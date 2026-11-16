package aeron

import (
	"errors"
	"path/filepath"
	"sync"
	syncatomic "sync/atomic"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/util/memmap"
)

func newAeronCloseFixture(t *testing.T) (*Aeron, *MockDriverProxy) {
	t.Helper()
	mapped, err := memmap.NewFile(filepath.Join(t.TempDir(), "cnc.dat"), 0, 256*1024)
	if err != nil {
		t.Fatal(err)
	}
	client := &Aeron{context: NewContext().ErrorHandler(func(error) {}), cncFile: mapped}
	t.Cleanup(func() {
		if err := mapped.Close(); err != nil {
			t.Error(err)
		}
	})
	meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()), 0, 0, 0, 24*1024, 24*1024, 0)
	proxy := new(MockDriverProxy)
	proxy.On("ClientClose").Return(nil).Once()
	client.conductor.Init(proxy, nil, time.Hour, time.Hour, time.Hour, time.Hour, meta)
	client.conductor.errorHandler = func(error) {}
	return client, proxy
}

func TestAeronCloseTimeoutRetainsCncUntilExplicitRetry(t *testing.T) {
	client, proxy := newAeronCloseFixture(t)
	var closes syncatomic.Int32
	client.closeCncFile = func() error { closes.Add(1); return client.cncFile.Close() }
	if err := client.conductor.reserveOwner(); err != nil {
		t.Fatal(err)
	}
	release, done := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		<-done
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	go func() { defer close(done); <-release; client.conductor.finalize(nil, false) }()
	// This is the exact production five-second stop deadline, not a delayed test timeout.
	if err := client.Close(); err == nil || err.Error() != "failed to stop conductor after 5s" {
		t.Fatalf("Close=%v, want exact conductor stop timeout", err)
	}
	if got := closes.Load(); got != 0 {
		t.Fatalf("CnC unmapped while conductor cleanup pending: closes=%d", got)
	}
	buf := atomic.MakeBuffer(client.cncFile.GetMemoryPtr(), client.cncFile.GetMemorySize())
	buf.PutInt64(128, 42)
	if got := buf.GetInt64(128); got != 42 {
		t.Fatalf("retained mapping value=%d", got)
	}
	releaseOnce.Do(func() { close(release) })
	<-done
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if got := closes.Load(); got != 1 {
		t.Errorf("CnC closes=%d, want 1", got)
	}
	proxy.AssertExpectations(t)
}

func TestAeronConcurrentCloseUnmapsOnce(t *testing.T) {
	client, proxy := newAeronCloseFixture(t)
	var closes syncatomic.Int32
	client.closeCncFile = func() error { closes.Add(1); return client.cncFile.Close() }
	const calls = 16
	var workers sync.WaitGroup
	workers.Add(calls)
	results := make(chan error, calls)
	for i := 0; i < calls; i++ {
		go func() { defer workers.Done(); results <- client.Close() }()
	}
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Error(err)
		}
	}
	if got := closes.Load(); got != 1 {
		t.Errorf("CnC closes=%d, want 1", got)
	}
	proxy.AssertExpectations(t)
}

func TestAeronCloseRetriesFailedCncUnmap(t *testing.T) {
	client, proxy := newAeronCloseFixture(t)
	want := errors.New("injected unmap refusal")
	calls := 0
	client.closeCncFile = func() error {
		calls++
		if calls == 1 {
			return want
		}
		return client.cncFile.Close()
	}
	if err := client.Close(); !errors.Is(err, want) {
		t.Fatalf("first Close=%v, want %v", err, want)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("unmap attempts=%d, want 2", calls)
	}
	proxy.AssertExpectations(t)
}

func TestAeronCloseFailedCleanupRetainsCncAndBoundsHandlerReentry(t *testing.T) {
	client, proxy := newAeronCloseFixture(t)
	want := errors.New("child release panic")
	func() {
		defer func() {
			if recover() != want {
				t.Error("lost child panic")
			}
		}()
		_ = client.conductor.closeResource(&closeTestImage{onClose: func() { panic(want) }})
	}()
	conductorErr := client.conductor.finalizationError()
	closes, notifications := 0, 0
	client.closeCncFile = func() error { closes++; return client.cncFile.Close() }
	client.context.ErrorHandler(func(error) {
		notifications++
		if notifications > 1 {
			t.Error("recursive Close error notification")
			return
		}
		if err := client.Close(); !errors.Is(err, conductorErr) {
			t.Errorf("nested Close=%v, lost cleanup failure %v", err, conductorErr)
		}
	})
	if err := client.Close(); !errors.Is(err, conductorErr) {
		t.Errorf("Close=%v, lost cleanup failure %v", err, conductorErr)
	}
	if closes != 0 {
		t.Fatalf("unconfirmed child release unmapped CnC: closes=%d", closes)
	}
	if notifications != 1 {
		t.Errorf("notifications=%d, want 1", notifications)
	}
	buf := atomic.MakeBuffer(client.cncFile.GetMemoryPtr(), client.cncFile.GetMemorySize())
	buf.PutInt64(128, 99)
	if got := buf.GetInt64(128); got != 99 {
		t.Errorf("retained CnC value=%d", got)
	}
	proxy.AssertExpectations(t)
}

func TestAeronCloseHandlerPanicDoesNotSuppressLaterNotification(t *testing.T) {
	client, proxy := newAeronCloseFixture(t)
	want, panicValue := errors.New("unmap refused"), errors.New("handler panic")
	client.closeCncFile = func() error { return want }
	notifications := 0
	client.context.ErrorHandler(func(error) { notifications++; panic(panicValue) })
	func() {
		defer func() {
			if recover() != panicValue {
				t.Error("lost handler panic")
			}
		}()
		_ = client.Close()
	}()
	client.context.ErrorHandler(func(error) { notifications++ })
	if err := client.Close(); !errors.Is(err, want) {
		t.Errorf("Close=%v, want %v", err, want)
	}
	if notifications != 2 {
		t.Errorf("notifications=%d, want 2", notifications)
	}
	client.closeCncFile = nil
	if err := client.Close(); err != nil {
		t.Error(err)
	}
	proxy.AssertExpectations(t)
}

func TestAeronConcurrentCloseWaitsForConductorConcurrently(t *testing.T) {
	client, proxy := newAeronCloseFixture(t)
	if err := client.conductor.reserveOwner(); err != nil {
		t.Fatal(err)
	}
	release, ownerDone, begin := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	var workers sync.WaitGroup
	workers.Add(2)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		<-ownerDone
		workers.Wait()
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	go func() { defer close(ownerDone); <-release; client.conductor.finalize(nil, false) }()
	type result struct {
		err     error
		elapsed time.Duration
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			defer workers.Done()
			<-begin
			started := time.Now()
			err := client.Close()
			results <- result{err, time.Since(started)}
		}()
	}
	close(begin)
	workers.Wait()
	close(results)
	for result := range results {
		if result.err == nil || result.err.Error() != "failed to stop conductor after 5s" {
			t.Errorf("Close=%v, want stop timeout", result.err)
		}
		t.Logf("concurrent caller elapsed=%s", result.elapsed)
		// One second is scheduling allowance around the unchanged five-second wait.
		if result.elapsed > 6*time.Second {
			t.Errorf("concurrent Close serialized conductor waits: %s", result.elapsed)
		}
	}
	proxy.AssertExpectations(t)
}
