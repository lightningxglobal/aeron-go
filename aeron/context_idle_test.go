package aeron

import (
	"testing"

	"github.com/lirm/aeron-go/aeron/idlestrategy"
)

func TestContextSeparatesConductorAndAwaitingIdleStrategies(t *testing.T) {
	conductor := idlestrategy.NewDefaultBackoffIdleStrategy()
	awaiting := idlestrategy.NewDefaultBackoffIdleStrategy()
	ctx := NewContext().IdleStrategy(conductor).AwaitingIdleStrategy(awaiting)

	if ctx.idleStrategy != conductor {
		t.Fatal("conductor idle strategy was replaced")
	}
	if ctx.awaitingIdleStrategy != awaiting {
		t.Fatal("awaiting idle strategy was not retained")
	}
	if ctx.idleStrategy == ctx.awaitingIdleStrategy {
		t.Fatal("conductor and awaiting idle strategies must be independent instances")
	}
}

func TestContextDefaultsUseIndependentIdleStrategies(t *testing.T) {
	ctx := NewContext()
	if ctx.idleStrategy == nil || ctx.awaitingIdleStrategy == nil {
		t.Fatal("default idle strategies are required")
	}
	if ctx.idleStrategy == ctx.awaitingIdleStrategy {
		t.Fatal("default conductor and awaiting idle strategies must not share mutable state")
	}
}
