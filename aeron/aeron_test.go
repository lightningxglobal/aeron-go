package aeron

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/util/memmap"
)

func TestConnectReturnsThreadStartHookErrorAndReleasesCnc(t *testing.T) {
	dir := t.TempDir()
	cncName := filepath.Join(dir, counters.CncFile)
	mapped, err := memmap.NewFile(cncName, 0, 64*1024)
	if err != nil {
		t.Fatalf("create CnC: %v", err)
	}
	metadata := counters.InitAndWrapMetaData(
		atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()),
		0, 1024+12*64, 1024+2*64, 1024, 1024, 0,
	)
	metadata.ClientLivenessTo.Set(time.Second.Nanoseconds())
	if err := mapped.Close(); err != nil {
		t.Fatalf("close CnC setup map: %v", err)
	}

	want := errors.New("cannot bind conductor")
	client, err := Connect(NewContext().AeronDir(dir).ConductorThreadStartHook(func() error { return want }))
	if client != nil || err != want {
		t.Fatalf("Connect = (%v, %v), want (nil, original hook error)", client, err)
	}
	if err := os.Remove(cncName); err != nil {
		t.Fatalf("remove released CnC file: %v", err)
	}
}

func TestConnectUsesContextInterServiceTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		context func(string) *Context
		want    time.Duration
	}{
		{name: "default", context: func(dir string) *Context { return NewContext().AeronDir(dir) }, want: 10 * time.Second},
		{name: "scoped", context: func(dir string) *Context { return NewContext().AeronDir(dir).InterServiceTimeout(30 * time.Second) }, want: 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cncName := filepath.Join(dir, counters.CncFile)
			mapped, err := memmap.NewFile(cncName, 0, 64*1024)
			if err != nil {
				t.Fatalf("create CnC: %v", err)
			}
			metadata := counters.InitAndWrapMetaData(
				atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()),
				0, 1024+12*64, 1024+2*64, 1024, 1024, 0,
			)
			metadata.ClientLivenessTo.Set(time.Second.Nanoseconds())
			if err := mapped.Close(); err != nil {
				t.Fatalf("close CnC setup map: %v", err)
			}

			client, err := Connect(tc.context(dir))
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			defer client.Close()
			if got := time.Duration(client.conductor.interServiceTimeoutNs); got != tc.want {
				t.Fatalf("conductor inter-service timeout = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestConnectThreadStartHookPanicReturnsWithoutBlocking(t *testing.T) {
	dir := t.TempDir()
	cncName := filepath.Join(dir, counters.CncFile)
	mapped, err := memmap.NewFile(cncName, 0, 64*1024)
	if err != nil {
		t.Fatalf("create CnC: %v", err)
	}
	metadata := counters.InitAndWrapMetaData(
		atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()),
		0, 1024+12*64, 1024+2*64, 1024, 1024, 0,
	)
	metadata.ClientLivenessTo.Set(time.Second.Nanoseconds())
	if err := mapped.Close(); err != nil {
		t.Fatalf("close CnC setup map: %v", err)
	}

	type result struct {
		client *Aeron
		err    error
	}
	done := make(chan result, 1)
	go func() {
		client, err := Connect(NewContext().AeronDir(dir).ConductorThreadStartHook(func() error {
			panic("pin failed")
		}))
		done <- result{client: client, err: err}
	}()
	select {
	case got := <-done:
		if got.client != nil || got.err == nil || !strings.Contains(got.err.Error(), "thread start hook panic: pin failed") {
			t.Fatalf("Connect = (%v, %v), want bounded panic error", got.client, got.err)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("Connect blocked after conductor thread-start hook panic")
	}
}

func TestCloseReportsEligibleResourceErrors(t *testing.T) {
	conductorErr := errors.New("conductor release unconfirmed")
	cncErr := errors.New("cnc unmap failed")
	for _, tc := range []struct {
		name         string
		conductorErr error
		cncErr       error
	}{
		{name: "both fail", conductorErr: conductorErr, cncErr: cncErr},
		{name: "only conductor fails", conductorErr: conductorErr},
		{name: "only cnc fails", cncErr: cncErr},
		{name: "neither fails"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var handled []error
			client := new(Aeron)
			client.context = NewContext().ErrorHandler(func(err error) { handled = append(handled, err) })
			meta := counters.InitAndWrapMetaData(atomic.MakeBuffer(make([]byte, 256*1024)), 0, 0, 0, 24*1024, 24*1024, 0)
			proxy := new(MockDriverProxy)
			proxy.On("ClientClose").Return(nil).Once()
			client.conductor.Init(proxy, nil, time.Hour, time.Hour, time.Hour, time.Hour, meta)
			client.conductor.errorHandler = func(error) {}
			if tc.conductorErr != nil {
				// A release that panicked earlier is how the conductor reports a failed close.
				failing := tc.conductorErr
				client.conductor.lingeringResources = []lingerResourse{{0, &closeTestImage{onClose: func() { panic(failing) }}}}
				client.conductor.resourceLingerTimeoutNs = 0
				func() {
					defer func() { _ = recover() }()
					client.conductor.onCheckManagedResources(1)
				}()
			}
			cncCloses := 0
			client.closeCncFile = func() error { cncCloses++; return tc.cncErr }

			err := client.Close()
			wantCncCloses := 1
			if tc.conductorErr != nil {
				wantCncCloses = 0
			}
			if cncCloses != wantCncCloses {
				t.Fatalf("CnC closes = %d, want %d", cncCloses, wantCncCloses)
			}
			// The conductor formats the panic value into its own error, so match it by text.
			if tc.conductorErr != nil && (err == nil || !strings.Contains(err.Error(), tc.conductorErr.Error())) {
				t.Errorf("Close() = %v, want it to report %v", err, tc.conductorErr)
			}
			if tc.conductorErr == nil && tc.cncErr != nil && !errors.Is(err, tc.cncErr) {
				t.Errorf("Close() = %v, want it to report %v", err, tc.cncErr)
			}
			if tc.conductorErr == nil && tc.cncErr == nil && err != nil {
				t.Errorf("Close() = %v, want nil", err)
			}
			wantHandled := 0
			eligibleCncErr := tc.cncErr
			if tc.conductorErr != nil {
				eligibleCncErr = nil
			}
			for _, want := range []error{tc.conductorErr, eligibleCncErr} {
				if want != nil {
					wantHandled++
				}
			}
			if len(handled) != wantHandled {
				t.Errorf("error handler saw %v, want %d errors", handled, wantHandled)
			}
		})
	}
}

// This pins only the error identity. That the mapping is released is measured in
// cluster/client's TestRealDriverFailedConstructionReleasesResources (tag aeron):
// a mapping cannot be counted cheaply from inside the process.
func TestConnectReturnsBroadcastReceiverErrorUnwrapped(t *testing.T) {
	dir := t.TempDir()
	cncName := filepath.Join(dir, counters.CncFile)
	mapped, err := memmap.NewFile(cncName, 0, 64*1024)
	if err != nil {
		t.Fatalf("create CnC: %v", err)
	}
	// A to-clients buffer whose capacity is not a power of two is refused by the receiver.
	counters.InitAndWrapMetaData(
		atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()),
		0, 1024+12*64, 1000+2*64, 1024, 1024, 0,
	)
	if err := mapped.Close(); err != nil {
		t.Fatalf("close CnC setup map: %v", err)
	}

	client, err := Connect(NewContext().AeronDir(dir))
	if client != nil || err == nil {
		t.Fatalf("Connect = (%v, %v), want (nil, receiver capacity error)", client, err)
	}
	if _, joined := err.(interface{ Unwrap() []error }); joined {
		t.Fatalf("Connect error %v is joined although releasing the CnC mapping succeeded", err)
	}
}
