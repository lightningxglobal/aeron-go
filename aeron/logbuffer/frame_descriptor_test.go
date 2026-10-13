package logbuffer

import "testing"

func TestComputeMaxMessageLengthCapsAtOfficialMaximum(t *testing.T) {
	const officialMaxMessageLength = int32(16 * 1024 * 1024)
	if got := ComputeMaxMessageLength(1024 * 1024 * 1024); got != officialMaxMessageLength {
		t.Fatalf("max message length = %d, want %d", got, officialMaxMessageLength)
	}
}
