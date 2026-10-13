package counters_test

import (
	"sync"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
)

func TestReadableCounterConcurrentCloseAndIsClosed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		writers int
		readers int
	}{
		{"single", 1, 1},
		{"multiple", 4, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := atomic.MakeBuffer(make([]byte, 2*counters.CounterLength))
			metadata := atomic.MakeBuffer(make([]byte, 2*counters.MetadataLength))
			metadata.PutInt32Ordered(0, counters.RecordAllocated)
			rc, err := counters.NewReadableRegisteredCounter(counters.NewReader(values, metadata), 17, 0)
			if err != nil {
				t.Fatal(err)
			}
			if rc.IsClosed() {
				t.Fatal("new counter is closed")
			}

			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(tc.writers + tc.readers)
			for i := 0; i < tc.writers; i++ {
				go func() {
					defer wg.Done()
					<-start
					for j := 0; j < 10000; j++ {
						rc.Close()
					}
				}()
			}
			for i := 0; i < tc.readers; i++ {
				go func() {
					defer wg.Done()
					<-start
					for j := 0; j < 10000; j++ {
						_ = rc.IsClosed()
					}
				}()
			}
			close(start)
			wg.Wait()
			if !rc.IsClosed() {
				t.Fatal("counter did not close")
			}
		})
	}
}

func TestReadableCounterClosePreservesView(t *testing.T) {
	for _, tc := range []struct {
		name           string
		registrationID int64
		newCounter     func(*counters.Reader, int32) (*counters.ReadableCounter, error)
	}{
		{"registered", 17, func(reader *counters.Reader, id int32) (*counters.ReadableCounter, error) {
			return counters.NewReadableRegisteredCounter(reader, 17, id)
		}},
		{"unregistered", -1, counters.NewReadableCounter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := atomic.MakeBuffer(make([]byte, 3*counters.CounterLength))
			metadata := atomic.MakeBuffer(make([]byte, 3*counters.MetadataLength))
			metadata.PutInt32Ordered(counters.MetadataLength, counters.RecordAllocated)
			values.PutInt64Ordered(counters.CounterLength, 42)
			reader := counters.NewReader(values, metadata)
			rc, err := tc.newCounter(reader, 1)
			if err != nil {
				t.Fatal(err)
			}
			if rc.IsClosed() {
				t.Fatal("new counter is closed")
			}
			for i := 0; i < 2; i++ {
				rc.Close()
				if !rc.IsClosed() {
					t.Fatal("counter did not remain closed")
				}
				if rc.Reader != reader || rc.RegistrationId != tc.registrationID || rc.CounterId != 1 {
					t.Fatal("close changed view identity")
				}
				if rc.State() != counters.RecordAllocated || rc.Get() != 42 || rc.GetWeak() != 42 {
					t.Fatal("close changed record state or value")
				}
			}
		})
	}
}
