//go:build aeron

package cluster

import (
	"bytes"
	"fmt"
	"math"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/cluster/codecs"
)

func TestClusteredServiceAgentRealDriverStartupLeaderKeepsRestoredSessionsDisconnected(t *testing.T) {
	java, jar := task3QualifiedJavaRuntime(t)
	dir := filepath.Join(t.TempDir(), "aeron")
	var driverLog bytes.Buffer
	driver := exec.Command(java,
		"--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
		"-Daeron.dir="+dir, "-Daeron.threading.mode=SHARED",
		"-Daeron.ipc.term.buffer.length=64k", "-cp", jar, "io.aeron.driver.MediaDriver")
	driver.Stdout, driver.Stderr = &driverLog, &driverLog
	if err := driver.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { task3StopDriver(t, driver) })
	task3WaitForCnc(t, filepath.Join(dir, counters.CncFile), &driverLog)
	client, err := aeron.Connect(aeron.NewContext().AeronDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, startup := range []bool{true, false} {
		t.Run(fmt.Sprintf("startup=%v", startup), func(t *testing.T) {
			logPub, err := client.AddPublication("aeron:ipc", 9911)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = logPub.Close() })
			ackSub, err := client.AddSubscription("aeron:ipc", 9912)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ackSub.Close() })
			ackPub, err := client.AddPublication("aeron:ipc", 9912)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ackPub.Close() })
			responseSub, err := client.AddSubscription("aeron:ipc", 104)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = responseSub.Close() })
			opts := NewOptions()
			opts.IdleStrategy = idlestrategy.NewDefaultBackoffIdleStrategy()
			markHeader := &MarkFileHeaderFlyweight{}
			markHeader.Wrap(atomic.MakeBuffer(make([]byte, HeaderLength)), 0)
			service := &closeLogJoinService{}
			agent := &ClusteredServiceAgent{
				aeronClient: client, opts: opts, service: service, role: Follower,
				sessions: make(map[int64]ClientSession), logAdapter: &boundedLogAdapter{},
				proxy: newConsensusModuleProxy(opts, ackPub), markFile: &ClusterMarkFile{flyweight: markHeader},
				sessionMsgHdrBuffer: codecs.MakeClusterMessageBuffer(SessionMessageHeaderTemplateId, SessionMessageHdrBlockLength),
			}
			t.Cleanup(func() { agent.onClose(terminationFailure) })
			session := &containerClientSession{id: 41, responseChannel: "aeron:ipc", responseStreamId: 104, agent: agent, isClosing: true}
			agent.addSessionFromSnapshot(session)
			closingAtCallback, connectedAtCallback := true, false
			service.onRoleChange = func(Role) {
				closingAtCallback, connectedAtCallback = session.IsClosing(), session.response != nil
			}
			event := &activeLogEvent{
				role: Leader, isStartup: startup, memberId: 2, logChannel: "aeron:ipc",
				logStreamId: 9911, logSessionId: logPub.SessionID(), maxLogPosition: math.MaxInt64,
			}
			if err := agent.joinActiveLog(event); err != nil {
				t.Fatalf("join active log: %v", err)
			}
			logSub, err := client.GetSubscription(agent.logAdapter.image.SubscriptionRegistrationID())
			if err != nil || logSub == nil {
				t.Fatalf("joined log subscription: %v", err)
			}
			t.Cleanup(func() { _ = logSub.Close() })
			if !agent.activeLogJoined || agent.role != Leader || session.IsClosing() || closingAtCallback {
				t.Fatal("leader join did not reset closing before its role callback")
			}
			if startup {
				if session.response != nil || connectedAtCallback {
					t.Fatal("startup leader connected a restored response publication")
				}
				if result := session.Offer(atomic.MakeBuffer([]byte{1}), 0, 1, nil); result != aeron.NotConnected {
					t.Fatalf("startup restored session offer = %d", result)
				}
			} else {
				if session.response == nil || !connectedAtCallback {
					t.Fatal("ordinary leader failover did not connect the restored session")
				}
				deadline := time.Now().Add(5 * time.Second)
				for !session.response.IsConnected() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if result := session.Offer(atomic.MakeBuffer([]byte{1}), 0, 1, nil); result <= 0 {
					t.Fatalf("ordinary failover response offer = %d", result)
				}
			}
		})
	}
}
