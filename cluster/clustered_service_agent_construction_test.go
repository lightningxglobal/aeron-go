package cluster

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/util/memmap"
)

func serviceConstructionFixture(t *testing.T) (serviceConstructionSteps, *aeron.Context, *Options, **aeron.Aeron) {
	t.Helper()
	dir := t.TempDir()
	mapped, err := memmap.NewFile(filepath.Join(dir, counters.CncFile), 0, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mapped.Close(); err != nil {
			t.Error(err)
		}
	})
	meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()), 0, 1024+12*64, 1024+2*64, 1024, 1024, 0)
	meta.ClientLivenessTo.Set(time.Hour.Nanoseconds())
	ctx := aeron.NewContext().AeronDir(dir).ErrorHandler(func(error) {}).MediaDriverTimeout(time.Hour).InterServiceTimeout(time.Hour)
	opts := NewOptions()
	opts.ClusterDir = dir
	var client *aeron.Aeron
	t.Cleanup(func() {
		if client != nil {
			if err := client.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	steps := realServiceConstructionSteps
	steps.connect = func(ctx *aeron.Context) (*aeron.Aeron, error) {
		var err error
		client, err = aeron.Connect(ctx)
		return client, err
	}
	// These unit tests stop at resource acquisition boundaries, without a driver.
	// The real connected client, conductor and CnC mapping remain in use.
	steps.addPublication = func(*aeron.Aeron, string, int32) (*aeron.Publication, error) { return nil, nil }
	steps.addSubscription = func(*aeron.Aeron, string, int32) (*aeron.Subscription, error) { return nil, nil }
	return steps, ctx, opts, &client
}

func TestServiceConstructorFailureReleasesConnectedClient(t *testing.T) {
	for _, stage := range []string{"publication", "subscription", "mark"} {
		t.Run(stage, func(t *testing.T) {
			steps, ctx, opts, client := serviceConstructionFixture(t)
			want := errors.New(stage + " rejected")
			switch stage {
			case "publication":
				steps.addPublication = func(*aeron.Aeron, string, int32) (*aeron.Publication, error) { return nil, want }
			case "subscription":
				steps.addSubscription = func(*aeron.Aeron, string, int32) (*aeron.Subscription, error) { return nil, want }
			case "mark":
				steps.newMarkFile = func(string) (*ClusterMarkFile, error) { return nil, want }
			}
			agent, err := newClusteredServiceAgent(steps, ctx, opts, nil)
			if agent != nil || err != want {
				t.Fatalf("constructor=(%v,%v), want original %v", agent, err, want)
			}
			if *client == nil || !(*client).IsClosed() {
				t.Fatal("failed constructor left its connected client open")
			}
		})
	}
}

func TestServiceConstructorBorrowsClientCounterReader(t *testing.T) {
	steps, ctx, opts, client := serviceConstructionFixture(t)
	agent, err := newClusteredServiceAgent(steps, ctx, opts, nil)
	if agent != nil {
		t.Cleanup(func() {
			if err := agent.markFile.file.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	if (*client).IsClosed() {
		t.Fatal("successful constructor closed transferred client")
	}
	if agent.counters != (*client).CounterReader() {
		t.Fatal("constructor acquired an independent counter mapping instead of borrowing client reader")
	}
}

func TestServiceConstructorPanicReleasesMarkAndClient(t *testing.T) {
	steps, ctx, opts, client := serviceConstructionFixture(t)
	want := errors.New("ready panic")
	var mark *ClusterMarkFile
	steps.newMarkFile = func(name string) (*ClusterMarkFile, error) {
		var err error
		mark, err = NewClusterMarkFile(name)
		return mark, err
	}
	t.Cleanup(func() {
		if mark != nil {
			if err := mark.file.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	steps.signalReady = func(*ClusterMarkFile) { panic(want) }
	markCloses := 0
	steps.closeMarkFile = func(mark *ClusterMarkFile) error { markCloses++; return mark.file.Close() }
	func() {
		defer func() {
			if recover() != want {
				t.Error("constructor lost original panic")
			}
		}()
		_, _ = newClusteredServiceAgent(steps, ctx, opts, nil)
	}()
	if markCloses != 1 {
		t.Errorf("mark closes=%d, want 1", markCloses)
	}
	if *client == nil || !(*client).IsClosed() {
		t.Error("panic left connected client open")
	}
}

func TestServiceConstructorCleanupFailureReturnsRetryOwner(t *testing.T) {
	steps, ctx, opts, client := serviceConstructionFixture(t)
	operationErr, cleanupErr := errors.New("subscription rejected"), errors.New("client cleanup not complete")
	steps.addSubscription = func(*aeron.Aeron, string, int32) (*aeron.Subscription, error) { return nil, operationErr }
	steps.closeAeron = func(*aeron.Aeron) error { return cleanupErr }
	agent, err := newClusteredServiceAgent(steps, ctx, opts, nil)
	if agent != nil || !errors.Is(err, operationErr) || !errors.Is(err, cleanupErr) {
		t.Fatalf("constructor=(%v,%v), want both causes", agent, err)
	}
	var owner interface {
		error
		Close() error
	}
	if !errors.As(err, &owner) {
		t.Fatalf("cleanup failure has no retryable resource owner: %v", err)
	}
	if (*client).IsClosed() {
		t.Fatal("refused cleanup unexpectedly closed retained client")
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if !(*client).IsClosed() {
		t.Fatal("retry owner did not close actual retained client")
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(err, operationErr) || !errors.Is(err, cleanupErr) {
		t.Fatal("retry changed original error identities")
	}
}

func TestServiceConstructorRejectsInvalidOptionsBeforeConnect(t *testing.T) {
	for _, invalid := range []string{"archive request", "archive response", "service ID"} {
		t.Run(invalid, func(t *testing.T) {
			opts := NewOptions()
			switch invalid {
			case "archive request":
				opts.ArchiveOptions.RequestChannel = "aeron:udp"
			case "archive response":
				opts.ArchiveOptions.ResponseChannel = "aeron:udp"
			case "service ID":
				opts.ServiceId = 128
			}
			steps := realServiceConstructionSteps
			steps.connect = func(*aeron.Context) (*aeron.Aeron, error) {
				t.Error("invalid options reached Connect")
				return nil, errors.New("unexpected Connect")
			}
			if agent, err := newClusteredServiceAgent(steps, aeron.NewContext(), opts, nil); agent != nil || err == nil {
				t.Fatalf("constructor=(%v,%v)", agent, err)
			}
		})
	}
}

func TestServiceConstructorConnectFailureAcquiresNoClient(t *testing.T) {
	want := errors.New("connect rejected")
	steps := realServiceConstructionSteps
	steps.connect = func(*aeron.Context) (*aeron.Aeron, error) { return nil, want }
	steps.closeAeron = func(*aeron.Aeron) error { t.Error("Connect failure attempted client cleanup"); return nil }
	if agent, err := newClusteredServiceAgent(steps, aeron.NewContext(), NewOptions(), nil); agent != nil || err != want {
		t.Fatalf("constructor=(%v,%v)", agent, err)
	}
}

func TestServiceConstructorCleanupPanicReturnsCauseAndRetryOwner(t *testing.T) {
	steps, ctx, opts, client := serviceConstructionFixture(t)
	operationErr, cleanupErr := errors.New("subscription rejected"), errors.New("cleanup panic")
	steps.addSubscription = func(*aeron.Aeron, string, int32) (*aeron.Subscription, error) { return nil, operationErr }
	steps.closeAeron = func(*aeron.Aeron) error { panic(cleanupErr) }
	_, err := newClusteredServiceAgent(steps, ctx, opts, nil)
	var owner *ServiceConstructionCleanupError
	if !errors.Is(err, operationErr) || !errors.Is(err, cleanupErr) || !errors.As(err, &owner) {
		t.Fatalf("constructor error=%v, want causes and retained owner", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if !(*client).IsClosed() {
		t.Error("panic recovery owner left actual client open")
	}
}

func TestServiceConstructorPanicContinuesAfterMarkCleanupPanic(t *testing.T) {
	steps, ctx, opts, client := serviceConstructionFixture(t)
	original, cleanup := errors.New("original panic"), errors.New("mark cleanup panic")
	var mark *ClusterMarkFile
	t.Cleanup(func() {
		if mark != nil {
			if err := mark.file.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	steps.newMarkFile = func(name string) (*ClusterMarkFile, error) {
		var err error
		mark, err = NewClusterMarkFile(name)
		return mark, err
	}
	steps.signalReady = func(*ClusterMarkFile) { panic(original) }
	steps.closeMarkFile = func(mark *ClusterMarkFile) error {
		if err := mark.file.Close(); err != nil {
			t.Error(err)
		}
		panic(cleanup)
	}
	func() {
		defer func() {
			if recover() != original {
				t.Error("cleanup replaced original panic")
			}
		}()
		_, _ = newClusteredServiceAgent(steps, ctx, opts, nil)
	}()
	if *client == nil || !(*client).IsClosed() {
		t.Error("mark cleanup panic prevented actual client cleanup")
	}
}
