//go:build aeron

package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/cluster/codecs"
)

const task3QualifiedAeronJarSHA256 = "1d1b9714edbbb72fa59b4c129a664d05c0024198ba634d5795381259ce66720b"

func TestClusteredServiceAgentLargePrincipalRealArchiveSnapshotRestart(t *testing.T) {
	java, jar := task3QualifiedJavaRuntime(t)
	root := t.TempDir()
	aeronDir := filepath.Join(root, "aeron")
	archiveDir := filepath.Join(root, "archive")
	controlChannel := fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", task3ReserveUDPPort(t))
	requestChannel := "aeron:ipc?alias=cluster-service-archive-ctrl-req|term-length=128k"
	var driverLog bytes.Buffer
	driver := exec.Command(java,
		"--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
		"-Daeron.dir="+aeronDir,
		"-Daeron.archive.dir="+archiveDir,
		"-Daeron.archive.control.channel="+controlChannel,
		"-Daeron.archive.local.control.channel="+requestChannel,
		"-Daeron.archive.replication.channel=aeron:udp?endpoint=127.0.0.1:0",
		"-Daeron.threading.mode=SHARED",
		"-Daeron.archive.threading.mode=SHARED",
		"-Daeron.term.buffer.length=64k",
		"-Daeron.ipc.term.buffer.length=64k",
		"-Daeron.archive.segment.file.length=1m",
		"-cp", jar,
		"io.aeron.archive.ArchivingMediaDriver",
	)
	driver.Stdout, driver.Stderr = &driverLog, &driverLog
	if err := driver.Start(); err != nil {
		t.Fatalf("start ArchivingMediaDriver: %v", err)
	}
	t.Cleanup(func() { task3StopDriver(t, driver) })
	task3WaitForCnc(t, filepath.Join(aeronDir, counters.CncFile), &driverLog)

	aeronCtx := aeron.NewContext().
		AeronDir(aeronDir).
		IdleStrategy(idlestrategy.NewDefaultBackoffIdleStrategy()).
		AwaitingIdleStrategy(idlestrategy.NewDefaultBackoffIdleStrategy())
	client, err := aeron.Connect(aeronCtx)
	if err != nil {
		t.Fatalf("connect Aeron client: %v\n%s", err, driverLog.String())
	}
	t.Cleanup(func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("close Aeron client: %v", closeErr)
		}
	})
	metadata, cncMap, err := counters.MapFile(aeronCtx.CncFileName())
	if err != nil {
		t.Fatalf("map CnC counters: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := cncMap.Close(); closeErr != nil {
			t.Errorf("close CnC mapping: %v", closeErr)
		}
	})
	reader := counters.NewReader(metadata.ValuesBuf.Get(), metadata.MetaDataBuf.Get())

	opts := NewOptions()
	opts.ArchiveOptions.RequestChannel = requestChannel
	opts.SnapshotChannel = "aeron:ipc?alias=task3-snapshot|term-length=64k|mtu=1408"
	opts.ReplayChannel = "aeron:ipc?alias=task3-replay|term-length=64k|mtu=1408"
	opts.Timeout = 10 * time.Second
	responseChannel := "aeron:udp?endpoint=127.0.0.1:7777|alias=" + strings.Repeat("r", 1700)
	principal := bytes.Repeat([]byte{0x6d}, 4096)
	source := &ClusteredServiceAgent{
		aeronClient: client, aeronCtx: aeronCtx, counters: reader, opts: opts,
		service: &snapshotSessionService{}, sessions: make(map[int64]ClientSession),
		timeUnit: codecs.ClusterTimeUnit.MILLIS, markFileUpdateDeadlineMs: math.MaxInt64,
	}
	source.addSessionFromSnapshot(&containerClientSession{
		id: 41, responseStreamId: 104, responseChannel: responseChannel, encodedPrincipal: principal,
	})
	recordingID, err := source.takeSnapshot(101, 202)
	if err != nil {
		t.Fatalf("record service snapshot: %v\n%s", err, driverLog.String())
	}

	service := &snapshotSessionService{}
	restarted := &ClusteredServiceAgent{
		aeronClient: client, aeronCtx: aeronCtx, counters: reader, opts: opts,
		service: service, sessions: make(map[int64]ClientSession),
	}
	if err := restarted.loadSnapshot(recordingID); err != nil {
		t.Fatalf("restart from Archive snapshot: %v\n%s", err, driverLog.String())
	}
	restored, ok := restarted.sessions[41].(*containerClientSession)
	if !ok || restored.responseChannel != responseChannel || !bytes.Equal(restored.encodedPrincipal, principal) {
		t.Fatalf("restored Archive session = %#v", restored)
	}
	if !service.sessionsAtStart[41] {
		t.Fatalf("restored session was not visible during OnStart: %v", service.sessionsAtStart)
	}
}

func task3ReserveUDPPort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve Archive control port: %v", err)
	}
	port := conn.LocalAddr().(*net.UDPAddr).Port
	if err := conn.Close(); err != nil {
		t.Fatalf("release Archive control port: %v", err)
	}
	return port
}

func task3QualifiedJavaRuntime(t *testing.T) (string, string) {
	t.Helper()
	javaHome, jar := os.Getenv("JAVA_HOME"), os.Getenv("AERON_JAR")
	if javaHome == "" {
		t.Fatal("JAVA_HOME is required")
	}
	if jar == "" {
		t.Fatal("AERON_JAR is required")
	}
	java := filepath.Join(javaHome, "bin", "java")
	version, err := exec.Command(java, "-version").CombinedOutput()
	if err != nil || !strings.Contains(string(version), `version "21`) {
		t.Fatalf("Java 21 required: %v\n%s", err, version)
	}
	jarBytes, err := os.ReadFile(jar)
	if err != nil {
		t.Fatalf("read AERON_JAR: %v", err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(jarBytes)); got != task3QualifiedAeronJarSHA256 {
		t.Fatalf("AERON_JAR SHA-256 = %s, want %s", got, task3QualifiedAeronJarSHA256)
	}
	return java, jar
}

func task3WaitForCnc(t *testing.T, filename string, driverLog *bytes.Buffer) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(filename)
		if err == nil && len(data) >= 4 && int32(binary.LittleEndian.Uint32(data[:4])) == counters.CurrentCncVersion {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for CnC %s\n%s", filename, driverLog.String())
}

func task3StopDriver(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
}
