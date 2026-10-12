// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package replaymerge

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/logbuffer/term"
	archivepkg "github.com/lirm/aeron-go/archive"
	"github.com/lirm/aeron-go/archive/codecs"
)

type replayMergeTestImage struct {
	closed         bool
	position       int64
	transportCount int32
}

func TestStopReplayUsesTransportProofObservedBeforeResponse(t *testing.T) {
	image := &replayMergeTestImage{position: 4096, transportCount: 2}
	rm := &ReplayMerge{
		state:                 StateAttemptLiveJoin,
		image:                 image,
		isLiveAdded:           true,
		isReplayActive:        true,
		nextTargetPosition:    4096,
		isReplayStopRequested: true,
		activeCorrelationId:   73,
		pollControlResponseFn: func() (int, archivepkg.ControlResults, int64) {
			return 1, responseResults(7, 73, codecs.ControlResponseCode.OK, ""), 7
		},
	}

	if !rm.shouldStopAndRemoveReplay(image.Position()) {
		t.Fatal("two transports at the merge boundary should allow replay removal")
	}
	rm.setState(StateStopReplay)
	rm.activeCorrelationId = 73
	image.transportCount = 1

	if _, err := rm.stopReplay(100); err != nil {
		t.Fatalf("confirm StopReplay: %v", err)
	}
	if rm.state != StateStopReplay || !rm.isReplayStopConfirmed {
		t.Fatalf("after response: state=%s confirmed=%t", rm.state, rm.isReplayStopConfirmed)
	}
	if _, err := rm.stopReplay(101); err != nil {
		t.Fatalf("complete merge: %v", err)
	}
	if rm.state != StateMerged {
		t.Fatalf("state = %s, want Merged after pre-response 2 to post-response 1 transition", rm.state)
	}
}

func TestStopReplayMergesOnlyAfterConfirmedTwoToOneTransportTransition(t *testing.T) {
	image := &replayMergeTestImage{transportCount: 2}
	rm := &ReplayMerge{
		state:                 StateStopReplay,
		image:                 image,
		isReplayStopConfirmed: true,
		nextTargetPosition:    8192,
	}

	workCount, err := rm.stopReplay(10)
	if err != nil {
		t.Fatalf("observe live transport: %v", err)
	}
	if workCount != 1 || rm.state != StateStopReplay || !rm.liveTransportObserved {
		t.Fatalf("after two transports: work=%d state=%s liveObserved=%t", workCount, rm.state, rm.liveTransportObserved)
	}
	if got := rm.MergePosition(); got != 8192 {
		t.Fatalf("MergePosition changed while waiting: got %d, want 8192", got)
	}

	image.transportCount = 1
	workCount, err = rm.stopReplay(11)
	if err != nil {
		t.Fatalf("observe replay transport removal: %v", err)
	}
	if workCount != 1 || rm.state != StateMerged {
		t.Fatalf("after replay removal: work=%d state=%s, want work=1 state=Merged", workCount, rm.state)
	}
	if got := rm.MergePosition(); got != 8192 {
		t.Fatalf("final MergePosition = %d, want 8192", got)
	}
}

func TestStopReplayDoesNotMergeWhenLiveTransportDisappears(t *testing.T) {
	image := &replayMergeTestImage{transportCount: 2}
	rm := &ReplayMerge{state: StateStopReplay, image: image, isReplayStopConfirmed: true}

	if _, err := rm.stopReplay(10); err != nil {
		t.Fatal(err)
	}
	image.transportCount = 0
	workCount, err := rm.stopReplay(11)
	if err != nil {
		t.Fatal(err)
	}
	if workCount != 0 || rm.state == StateMerged {
		t.Fatalf("lost live transport merged: work=%d state=%s", workCount, rm.state)
	}
}

func TestStopReplayRequestRetriesBackPressureAndRecordsAcceptedRequest(t *testing.T) {
	requestErr := errors.New("Offer failed: -2")
	requestCount := 0
	rm := &ReplayMerge{
		state:               StateStopReplay,
		replaySessionId:     41,
		nextCorrelationIDFn: func() int64 { return 73 },
		stopReplayRequestFn: func(correlationID, replaySessionID int64) error {
			requestCount++
			if correlationID != 73 || replaySessionID != 41 {
				t.Fatalf("request identity = (%d,%d), want (73,41)", correlationID, replaySessionID)
			}
			return requestErr
		},
	}

	workCount, err := rm.stopReplay(100)
	if err != nil {
		t.Fatal(err)
	}
	if workCount != 0 || rm.isReplayStopRequested || rm.activeCorrelationId != 0 {
		t.Fatalf("back pressure mutated state: work=%d requested=%t correlation=%d", workCount, rm.isReplayStopRequested, rm.activeCorrelationId)
	}

	requestErr = nil
	workCount, err = rm.stopReplay(101)
	if err != nil {
		t.Fatal(err)
	}
	if requestCount != 2 || workCount != 1 || !rm.isReplayStopRequested || rm.activeCorrelationId != 73 || rm.timeOfLastProgressMs != 101 {
		t.Fatalf("accepted request state: requests=%d work=%d requested=%t correlation=%d progress=%d", requestCount, workCount, rm.isReplayStopRequested, rm.activeCorrelationId, rm.timeOfLastProgressMs)
	}
}

func TestStopReplayResponseSuccessErrorAndMismatch(t *testing.T) {
	tests := []struct {
		name         string
		response     bool
		responseCode codecs.ControlResponseCodeEnum
		errorMessage string
		wantErr      bool
		wantConfirm  bool
		wantWork     int
	}{
		{name: "success", response: true, responseCode: codecs.ControlResponseCode.OK, wantConfirm: true, wantWork: 1},
		{name: "mismatched response", responseCode: codecs.ControlResponseCode.OK},
		{name: "archive error", response: true, responseCode: codecs.ControlResponseCode.ERROR, errorMessage: "archive rejected stop", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rm := &ReplayMerge{
				state:                 StateStopReplay,
				isReplayActive:        true,
				isReplayStopRequested: true,
				activeCorrelationId:   73,
				pollControlResponseFn: func() (int, archivepkg.ControlResults, int64) {
					correlationID := int64(74)
					if tt.response {
						correlationID = 73
					}
					return 1, responseResults(7, correlationID, tt.responseCode, tt.errorMessage), 7
				},
			}

			workCount, err := rm.stopReplay(200)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %t", err, tt.wantErr)
			}
			if workCount != tt.wantWork || rm.isReplayStopConfirmed != tt.wantConfirm {
				t.Fatalf("work=%d confirmed=%t, want work=%d confirmed=%t", workCount, rm.isReplayStopConfirmed, tt.wantWork, tt.wantConfirm)
			}
			if tt.wantConfirm {
				if rm.isReplayActive || rm.activeCorrelationId != aeron.NullValue || rm.timeOfLastProgressMs != 200 {
					t.Fatalf("confirmed response did not finalize request state: active=%t correlation=%d progress=%d", rm.isReplayActive, rm.activeCorrelationId, rm.timeOfLastProgressMs)
				}
			} else if rm.activeCorrelationId != 73 {
				t.Fatalf("unmatched/error response changed correlation: got %d, want 73", rm.activeCorrelationId)
			}
		})
	}
}

func TestStopReplayTimesOutWhileWaitingForTransportRemoval(t *testing.T) {
	rm := &ReplayMerge{
		state:                  StateStopReplay,
		image:                  &replayMergeTestImage{transportCount: 2},
		isReplayStopConfirmed:  true,
		liveTransportObserved:  true,
		mergeProgressTimeoutMs: 1,
		timeOfLastProgressMs:   time.Now().Add(-time.Second).UnixMilli(),
	}

	workCount, err := rm.DoWork()
	if err == nil || workCount != 0 || rm.state != StateFailed {
		t.Fatalf("DoWork = (work=%d err=%v state=%s), want timeout and Failed", workCount, err, rm.state)
	}
}

func TestCloseRunsCleanupOnceAndClosesState(t *testing.T) {
	cleanupCalls := 0
	rm := &ReplayMerge{
		state: StateStopReplay,
		closeResourcesFn: func(state State) {
			cleanupCalls++
			if state != StateStopReplay {
				t.Fatalf("cleanup state = %s, want StopReplay", state)
			}
		},
	}

	rm.Close()
	rm.Close()
	if cleanupCalls != 1 || rm.state != StateClosed || rm.activeCorrelationId != aeron.NullValue {
		t.Fatalf("Close cleanupCalls=%d state=%s correlation=%d", cleanupCalls, rm.state, rm.activeCorrelationId)
	}
}

func TestMergePositionStartsNullAndRemainsStableAtFinalBoundary(t *testing.T) {
	rm := &ReplayMerge{nextTargetPosition: aeron.NullValue}
	if got := rm.MergePosition(); got != aeron.NullValue {
		t.Fatalf("initial MergePosition = %d, want NullValue", got)
	}

	rm.nextTargetPosition = 16384
	rm.state = StateStopReplay
	rm.isReplayStopConfirmed = true
	rm.image = &replayMergeTestImage{transportCount: 2, position: 16384}
	if _, err := rm.stopReplay(10); err != nil {
		t.Fatal(err)
	}
	rm.image.(*replayMergeTestImage).transportCount = 1
	if _, err := rm.stopReplay(11); err != nil {
		t.Fatal(err)
	}
	if got := rm.MergePosition(); got != 16384 {
		t.Fatalf("final MergePosition = %d, want 16384", got)
	}
}

func TestPollForResponseRequiresMatchingSessionAndCorrelationBeforeSuccessOrError(t *testing.T) {
	tests := []struct {
		name        string
		results     archivepkg.ControlResults
		wantSuccess bool
		wantErr     bool
		wantMessage string
	}{
		{
			name:        "matching response",
			results:     responseResults(7, 11, codecs.ControlResponseCode.OK, ""),
			wantSuccess: true,
		},
		{
			name:    "mismatched correlation",
			results: responseResults(7, 12, codecs.ControlResponseCode.OK, ""),
		},
		{
			name:    "mismatched session",
			results: responseResults(8, 11, codecs.ControlResponseCode.OK, ""),
		},
		{
			name:        "matching archive error code",
			results:     responseResults(7, 11, codecs.ControlResponseCode.ERROR, "stop rejected"),
			wantErr:     true,
			wantMessage: "stop rejected",
		},
		{
			name:    "error for another correlation is ignored",
			results: responseResults(7, 12, codecs.ControlResponseCode.ERROR, "other request rejected"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rm := &ReplayMerge{
				activeCorrelationId: 11,
				pollControlResponseFn: func() (int, archivepkg.ControlResults, int64) {
					return 1, tt.results, 7
				},
			}

			success, err := rm.pollForResponse()
			if success != tt.wantSuccess || (err != nil) != tt.wantErr {
				t.Fatalf("pollForResponse = (success=%t err=%v), want success=%t wantErr=%t", success, err, tt.wantSuccess, tt.wantErr)
			}
			if tt.wantMessage != "" && !strings.Contains(err.Error(), tt.wantMessage) {
				t.Fatalf("error %q does not contain archive message %q", err, tt.wantMessage)
			}
		})
	}
}

func responseResults(sessionID, correlationID int64, code codecs.ControlResponseCodeEnum, errorMessage string) archivepkg.ControlResults {
	return archivepkg.ControlResults{
		CorrelationId: correlationID,
		ControlResponse: &codecs.ControlResponse{
			ControlSessionId: sessionID,
			CorrelationId:    correlationID,
			Code:             code,
			ErrorMessage:     []byte(errorMessage),
		},
		IsPollComplete: true,
	}
}

func (i *replayMergeTestImage) IsClosed() bool                                       { return i.closed }
func (*replayMergeTestImage) Poll(term.FragmentHandler, int) int                     { return 0 }
func (*replayMergeTestImage) BoundedPoll(term.FragmentHandler, int64, int) int       { return 0 }
func (*replayMergeTestImage) ControlledPoll(term.ControlledFragmentHandler, int) int { return 0 }
func (i *replayMergeTestImage) Position() int64                                      { return i.position }
func (*replayMergeTestImage) IsEndOfStream() bool                                    { return false }
func (*replayMergeTestImage) SessionID() int32                                       { return 0 }
func (*replayMergeTestImage) CorrelationID() int64                                   { return 0 }
func (*replayMergeTestImage) SubscriptionRegistrationID() int64                      { return 0 }
func (*replayMergeTestImage) TermBufferLength() int32                                { return 64 * 1024 }
func (i *replayMergeTestImage) ActiveTransportCount() int32                          { return i.transportCount }
func (*replayMergeTestImage) Close() error                                           { return nil }

var _ aeron.Image = (*replayMergeTestImage)(nil)

func TestStopReplayDoesNotMergeWithoutAUsableLiveTransport(t *testing.T) {
	tests := []struct {
		name  string
		image aeron.Image
	}{
		{name: "image missing"},
		{name: "image closed", image: &replayMergeTestImage{closed: true, transportCount: 1}},
		{name: "no transport", image: &replayMergeTestImage{transportCount: 0}},
		{name: "only replay transport remains", image: &replayMergeTestImage{transportCount: 1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rm := &ReplayMerge{
				state:                 StateStopReplay,
				image:                 tt.image,
				isReplayStopConfirmed: true,
			}

			workCount, err := rm.stopReplay(10)
			if err != nil {
				t.Fatalf("stopReplay returned error: %v", err)
			}
			if workCount != 0 {
				t.Fatalf("workCount = %d, want 0", workCount)
			}
			if rm.state == StateMerged {
				t.Fatal("StopReplay entered StateMerged without proof of a live transport")
			}
		})
	}
}
