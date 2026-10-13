//go:build aeron

package aeron

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/idlestrategy"
)

const awaitingIdleQualifiedJarSHA256 = "1d1b9714edbbb72fa59b4c129a664d05c0024198ba634d5795381259ce66720b"

func TestRealMediaDriverConcurrentBackoffPublicationAndSubscription(t *testing.T) {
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
		"-Daeron.term.buffer.length=1m",
		"-Daeron.ipc.term.buffer.length=1m",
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

	cnc := filepath.Join(dir, counters.CncFile)
	deadline := time.Now().Add(10 * time.Second)
	for {
		data, readErr := os.ReadFile(cnc)
		if readErr == nil && len(data) >= 4 && int32(binary.LittleEndian.Uint32(data[:4])) == counters.CurrentCncVersion {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("MediaDriver CnC unavailable: %v\n%s", readErr, driverLog.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	client, err := Connect(NewContext().
		AeronDir(dir).
		IdleStrategy(idlestrategy.NewDefaultBackoffIdleStrategy()).
		AwaitingIdleStrategy(idlestrategy.NewDefaultBackoffIdleStrategy()))
	if err != nil {
		t.Fatalf("connect Aeron client: %v\n%s", err, driverLog.String())
	}
	t.Cleanup(func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("close Aeron client: %v", closeErr)
		}
	})

	errs := make(chan error, 2)
	go func() {
		publication, addErr := client.AddPublication("aeron:ipc?alias=awaiting-real", 24001)
		if addErr == nil {
			addErr = publication.Close()
		}
		errs <- addErr
	}()
	go func() {
		subscription, addErr := client.AddSubscription("aeron:ipc?alias=awaiting-real", 24001)
		if addErr == nil {
			addErr = subscription.Close()
		}
		errs <- addErr
	}()

	for completed := 0; completed < 2; completed++ {
		select {
		case addErr := <-errs:
			if addErr != nil {
				t.Fatalf("concurrent Backoff Add failed: %v\n%s", addErr, driverLog.String())
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("concurrent Backoff Add exceeded 10s\n%s", driverLog.String())
		}
	}
}
