//go:build aeron

package archive

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/counters"
)

const qualifiedAeronJarSHA256 = "1d1b9714edbbb72fa59b4c129a664d05c0024198ba634d5795381259ce66720b"

func TestArchiveSharedAeronRealDriver(t *testing.T) {
	java, jar := qualifiedJavaRuntime(t)
	dir := t.TempDir()
	port := reserveUDPPort(t)
	requestChannel := fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", port)
	cmd := exec.Command(java,
		"--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
		"-Daeron.dir="+filepath.Join(dir, "aeron"),
		"-Daeron.archive.dir="+filepath.Join(dir, "archive"),
		"-Daeron.archive.control.channel="+requestChannel,
		"-Daeron.archive.replication.channel=aeron:udp?endpoint=127.0.0.1:0",
		"-Daeron.threading.mode=SHARED",
		"-Daeron.archive.threading.mode=SHARED",
		"-Daeron.term.buffer.length=1m",
		"-Daeron.ipc.term.buffer.length=1m",
		"-Daeron.archive.segment.file.length=1m",
		"-cp", jar,
		"io.aeron.archive.ArchivingMediaDriver",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start Archive driver: %v", err)
	}
	t.Cleanup(func() { stopDriver(t, cmd) })
	waitForCnc(t, filepath.Join(dir, "aeron", counters.CncFile))
	opts := DefaultOptions()
	opts.RequestChannel = requestChannel

	var owningConductorStarts atomic.Int32
	owningCtx := aeron.NewContext().
		AeronDir(filepath.Join(dir, "aeron")).
		ConductorThreadStartHook(func() error {
			owningConductorStarts.Add(1)
			return nil
		})
	owning, err := NewArchive(opts, owningCtx)
	if err != nil {
		t.Fatalf("open owning Archive: %v", err)
	}
	ownedClient := owning.Aeron()
	if err := owning.Close(); err != nil {
		t.Fatalf("close owning Archive: %v", err)
	}
	if !ownedClient.IsClosed() || owningConductorStarts.Load() != 1 {
		t.Fatalf("owning close: clientClosed=%v conductorStarts=%d, want true and 1", ownedClient.IsClosed(), owningConductorStarts.Load())
	}

	var conductorStarts atomic.Int32
	ctx := aeron.NewContext().
		AeronDir(filepath.Join(dir, "aeron")).
		ConductorThreadStartHook(func() error {
			conductorStarts.Add(1)
			return nil
		})
	client, err := aeron.Connect(ctx)
	if err != nil {
		t.Fatalf("connect shared Aeron client: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close shared Aeron client: %v", err)
		}
	}()

	for i := 0; i < 2; i++ {
		arch, err := NewArchiveWithSharedAeron(opts, ctx, client)
		if err != nil {
			t.Fatalf("open shared Archive session %d: %v", i, err)
		}
		if err := arch.Close(); err != nil {
			t.Fatalf("close shared Archive session %d: %v", i, err)
		}
		if client.IsClosed() {
			t.Fatalf("shared Aeron client closed with Archive session %d", i)
		}
	}
	bad := *opts
	bad.RequestChannel = "invalid-channel"
	if arch, err := NewArchiveWithSharedAeron(&bad, ctx, client); err == nil || arch != nil {
		t.Fatalf("invalid shared Archive construction = (%v, %v), want failure", arch, err)
	}
	if client.IsClosed() {
		t.Fatal("failed shared Archive construction closed service Aeron client")
	}
	subscription, err := client.AddSubscription("aeron:ipc", 17001)
	if err != nil {
		t.Fatalf("service Aeron unusable after Archive sessions: %v", err)
	}
	if err := subscription.Close(); err != nil {
		t.Fatalf("close service-client proof subscription: %v", err)
	}
	if conductorStarts.Load() != 1 {
		t.Fatalf("conductor starts = %d, want 1 after repeated Archive sessions", conductorStarts.Load())
	}
}

func qualifiedJavaRuntime(t *testing.T) (string, string) {
	t.Helper()
	javaHome := os.Getenv("JAVA_HOME")
	jar := os.Getenv("AERON_JAR")
	if javaHome == "" || jar == "" {
		t.Fatal("JAVA_HOME and AERON_JAR are required")
	}
	java := filepath.Join(javaHome, "bin", "java")
	version, err := exec.Command(java, "-version").CombinedOutput()
	if err != nil || !strings.Contains(string(version), `version "21`) {
		t.Fatalf("Java 21 required: %v\n%s", err, version)
	}
	bytes, err := os.ReadFile(jar)
	if err != nil {
		t.Fatalf("read AERON_JAR: %v", err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(bytes)); got != qualifiedAeronJarSHA256 {
		t.Fatalf("AERON_JAR SHA-256 = %s, want %s", got, qualifiedAeronJarSHA256)
	}
	return java, jar
}

func reserveUDPPort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve UDP port: %v", err)
	}
	port := conn.LocalAddr().(*net.UDPAddr).Port
	if err := conn.Close(); err != nil {
		t.Fatalf("release UDP port: %v", err)
	}
	return port
}

func stopDriver(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if cmd.Process == nil {
		return
	}
	_ = cmd.Process.Signal(os.Interrupt)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-done
	}
}

func waitForCnc(t *testing.T, filename string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if bytes, err := os.ReadFile(filename); err == nil && len(bytes) >= 4 && int32(binary.LittleEndian.Uint32(bytes[:4])) == counters.CurrentCncVersion {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for CnC %s", filename)
}
