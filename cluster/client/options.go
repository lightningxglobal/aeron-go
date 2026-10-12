package client

import (
	"time"

	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"go.uber.org/zap/zapcore"
)

type Options struct {
	RangeChecking      bool
	Loglevel           zapcore.Level // [runtime] via logging.SetLevel()
	IngressEndpoints   string
	IngressChannel     string
	IngressStreamId    int32
	EgressChannel      string
	EgressStreamId     int32
	IdleStrategy       idlestrategy.Idler
	IsIngressExclusive bool
	// After the leader is lost, how long to keep the session waiting for NewLeaderEvent. Java defaults to 2x the leader heartbeat timeout
	// (2x10s); schema v8's SessionEvent doesn't carry the heartbeat timeout, so this defaults to 20s directly.
	NewLeaderTimeout time.Duration

	// CredentialsSupplier defaults to empty credentials when nil.
	CredentialsSupplier CredentialsSupplier
}

func NewOptions() *Options {
	return &Options{
		RangeChecking:    true,
		Loglevel:         zapcore.WarnLevel,
		IngressStreamId:  101,
		EgressChannel:    "aeron:udp?alias=cluster-egress|endpoint=localhost:0",
		EgressStreamId:   102,
		IdleStrategy:     idlestrategy.NewDefaultBackoffIdleStrategy(),
		NewLeaderTimeout: 20 * time.Second,

		CredentialsSupplier: NullCredentialsSupplier{},
	}
}
