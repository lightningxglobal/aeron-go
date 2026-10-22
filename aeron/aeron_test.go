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
