//go:build aeron

package aeron

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
	"github.com/lirm/aeron-go/aeron/logbuffer"
)

func TestRealUDPPublicationSubscriptionPingPongAndPublicationRestart(t *testing.T) {
	javaHome, jar := os.Getenv("JAVA_HOME"), os.Getenv("AERON_JAR")
	if javaHome == "" || jar == "" {
		t.Fatal("JAVA_HOME and AERON_JAR are required")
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
	if got := fmt.Sprintf("%x", sha256.Sum256(jarBytes)); got != awaitingIdleQualifiedJarSHA256 {
		t.Fatalf("AERON_JAR SHA-256 = %s, want %s", got, awaitingIdleQualifiedJarSHA256)
	}

	dir := filepath.Join(t.TempDir(), "aeron")
	var driverLog bytes.Buffer
	driver := exec.Command(java,
		"--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
		"-Daeron.dir="+dir,
		"-Daeron.dir.delete.on.start=true",
		"-Daeron.dir.delete.on.shutdown=true",
		"-Daeron.threading.mode=SHARED",
		"-Daeron.term.buffer.length=64k",
		"-cp", jar,
		"io.aeron.driver.MediaDriver",
	)
	driver.Stdout, driver.Stderr = &driverLog, &driverLog
	if err = driver.Start(); err != nil {
		t.Fatalf("start MediaDriver: %v", err)
	}
	t.Cleanup(func() {
		if driver.Process == nil {
			return
		}
		_ = driver.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = driver.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = driver.Process.Kill()
			<-done
		}
	})

	deadline := time.Now().Add(10 * time.Second)
	for {
		data, readErr := os.ReadFile(filepath.Join(dir, counters.CncFile))
		if readErr == nil && len(data) >= 4 && int32(binary.LittleEndian.Uint32(data[:4])) == counters.CurrentCncVersion {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("MediaDriver CnC unavailable: %v\n%s", readErr, driverLog.String())
		}
		time.Sleep(time.Millisecond)
	}

	client, err := Connect(NewContext().AeronDir(dir).
		IdleStrategy(idlestrategy.NewDefaultBackoffIdleStrategy()).
		AwaitingIdleStrategy(idlestrategy.NewDefaultBackoffIdleStrategy()))
	if err != nil {
		t.Fatalf("connect Aeron client: %v\n%s", err, driverLog.String())
	}
	t.Cleanup(func() { _ = client.Close() })

	pingChannel := fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d|term-length=64k", freeUDPPort(t))
	pongChannel := fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d|term-length=64k", freeUDPPort(t))
	pingSub, err := client.AddSubscription(pingChannel, 31001)
	if err != nil {
		t.Fatal(err)
	}
	defer pingSub.Close()
	pongSub, err := client.AddSubscription(pongChannel, 31002)
	if err != nil {
		t.Fatal(err)
	}
	defer pongSub.Close()
	pingPub, err := client.AddExclusivePublication(pingChannel, 31001)
	if err != nil {
		t.Fatal(err)
	}
	pongPub, err := client.AddExclusivePublication(pongChannel, 31002)
	if err != nil {
		t.Fatal(err)
	}
	defer pongPub.Close()

	waitPublicationWritable(t, pingPub, driverLog.String)
	waitPublicationWritable(t, pongPub, driverLog.String)
	offerOnce(t, pingPub, []byte("ping-1"))
	receiveOne(t, pingSub, "ping-1")
	offerOnce(t, pongPub, []byte("pong-1"))
	receiveOne(t, pongSub, "pong-1")

	if err = pingPub.Close(); err != nil {
		t.Fatal(err)
	}
	pingPub, err = client.AddExclusivePublication(pingChannel, 31001)
	if err != nil {
		t.Fatal(err)
	}
	defer pingPub.Close()
	waitPublicationWritable(t, pingPub, driverLog.String)
	offerOnce(t, pingPub, []byte("ping-2"))
	receiveOne(t, pingSub, "ping-2")
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	port := listener.LocalAddr().(*net.UDPAddr).Port
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

func waitPublicationWritable(t *testing.T, publication *Publication, log func() string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !publication.IsConnected() || publication.Position() >= publication.PositionLimit() {
		if time.Now().After(deadline) {
			t.Fatalf("publication not writable: connected=%v position=%d limit=%d\n%s", publication.IsConnected(), publication.Position(), publication.PositionLimit(), log())
		}
		time.Sleep(time.Millisecond)
	}
}

func offerOnce(t *testing.T, publication *Publication, raw []byte) {
	t.Helper()
	buffer := atomic.MakeBuffer(raw)
	if position := publication.Offer(buffer, 0, int32(len(raw)), nil); position <= 0 {
		t.Fatalf("offer=%d connected=%v position=%d limit=%d", position, publication.IsConnected(), publication.Position(), publication.PositionLimit())
	}
}

func receiveOne(t *testing.T, subscription *Subscription, want string) {
	t.Helper()
	var got string
	handler := func(buffer *atomic.Buffer, offset, length int32, _ *logbuffer.Header) {
		got = string(buffer.GetBytesArray(offset, length))
	}
	deadline := time.Now().Add(10 * time.Second)
	for got == "" {
		subscription.Poll(handler, 1)
		if time.Now().After(deadline) {
			t.Fatalf("receive timeout: want=%q", want)
		}
		time.Sleep(time.Millisecond)
	}
	if got != want {
		t.Fatalf("received=%q want=%q", got, want)
	}
}
