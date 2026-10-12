package client

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/cluster"
	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestAeronClusterCodecsAreIsolatedPerClient(t *testing.T) {
	const iterations = 1000

	clients := []*AeronCluster{
		newAeronClusterState(NewOptions(), nil),
		newAeronClusterState(NewOptions(), nil),
	}
	events := []*atomic.Buffer{
		encodeSessionEvent(t, 101),
		encodeSessionEvent(t, 202),
	}

	start := make(chan struct{})
	errs := make(chan error, len(clients))
	var wg sync.WaitGroup
	for i, ac := range clients {
		wg.Add(1)
		go func(ac *AeronCluster, event *atomic.Buffer, responseChannel string) {
			defer wg.Done()
			<-start
			for iteration := 0; iteration < iterations; iteration++ {
				encoded, err := ac.encodeConnectRequest(int64(iteration+1), responseChannel)
				if err != nil {
					errs <- fmt.Errorf("encode connect request: %w", err)
					return
				}
				if encoded.Capacity() <= cluster.SBEHeaderLength {
					errs <- fmt.Errorf("encoded connect request is too short: %d", encoded.Capacity())
					return
				}
				ac.onFragment(event, 0, event.Capacity(), nil)
			}
		}(ac, events[i], fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", 9000+i))
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func encodeSessionEvent(t *testing.T, correlationID int64) *atomic.Buffer {
	t.Helper()

	event := codecs.SessionEvent{
		ClusterSessionId: 1,
		CorrelationId:    correlationID,
		LeadershipTermId: 2,
		LeaderMemberId:   0,
		Code:             codecs.EventCode.ERROR,
		Version:          int32(protocolSemanticVersion),
		Detail:           []byte("ignored test event"),
	}
	header := codecs.MessageHeader{
		BlockLength: event.SbeBlockLength(),
		TemplateId:  event.SbeTemplateId(),
		SchemaId:    event.SbeSchemaId(),
		Version:     event.SbeSchemaVersion(),
	}
	marshaller := codecs.NewSbeGoMarshaller()
	writer := new(bytes.Buffer)
	if err := header.Encode(marshaller, writer); err != nil {
		t.Fatalf("encode session event header: %v", err)
	}
	if err := event.Encode(marshaller, writer, true); err != nil {
		t.Fatalf("encode session event: %v", err)
	}
	return atomic.MakeBuffer(writer.Bytes())
}
